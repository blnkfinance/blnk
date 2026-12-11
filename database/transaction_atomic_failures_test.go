package database

import (
	"context"
	"errors"
	"math/big"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

func atomicFailureFixture() (*model.Transaction, []*model.Balance, *model.LineageOutbox) {
	txn := &model.Transaction{TransactionID: "txn_atomic", Reference: "ref_atomic", Source: "source", Destination: "destination", AmountString: "10", PreciseAmount: big.NewInt(1000), Precision: 100, Currency: "USD", Status: "APPLIED"}
	balances := []*model.Balance{{BalanceID: "source", Currency: "USD", Balance: big.NewInt(9000), CreditBalance: big.NewInt(10000), DebitBalance: big.NewInt(1000)}, {BalanceID: "destination", Currency: "USD", Balance: big.NewInt(1000), CreditBalance: big.NewInt(1000)}}
	for _, balance := range balances {
		balance.InitializeBalanceFields()
	}
	outbox := &model.LineageOutbox{TransactionID: txn.TransactionID, SourceBalanceID: txn.Source, DestinationBalanceID: txn.Destination, LineageType: model.LineageTypeBoth, Payload: []byte(`{}`), MaxAttempts: 5}
	return txn, balances, outbox
}

// Every failure after BEGIN must roll back the balances, ledger row and outbox
// together. An unexpected COMMIT or subsequent write fails the mock contract.
func TestAtomicSinglePersistenceFailuresRollBack(t *testing.T) {
	for _, stage := range []string{"begin", "source", "destination", "transaction", "outbox", "commit"} {
		t.Run(stage, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			txn, balances, outbox := atomicFailureFixture()
			fault := errors.New("injected " + stage + " failure")
			begin := mock.ExpectBegin()
			if stage == "begin" {
				begin.WillReturnError(fault)
			} else {
				steps := []string{"source", "destination", "transaction", "outbox", "commit"}
				for _, step := range steps {
					switch step {
					case "source":
						// Both balances are written by one UPDATE, so a source
						// or destination failure is a failure of that statement.
						expect := mock.ExpectQuery("UPDATE blnk.balances AS b")
						if stage == "source" || stage == "destination" {
							expect.WillReturnError(fault)
						} else {
							expect.WillReturnRows(sqlmock.NewRows([]string{"balance_id"}).AddRow(balances[0].BalanceID).AddRow(balances[1].BalanceID))
						}
						if stage == "destination" {
							step = stage
						}
					case "destination":
					case "transaction":
						expect := mock.ExpectExec("INSERT INTO blnk.transactions")
						if stage == step {
							expect.WillReturnError(fault)
						} else {
							expect.WillReturnResult(sqlmock.NewResult(0, 1))
						}
					case "outbox":
						expect := mock.ExpectQuery("INSERT INTO blnk.lineage_outbox")
						if stage == step {
							expect.WillReturnError(fault)
						} else {
							expect.WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(1))
						}
					case "commit":
						mock.ExpectCommit().WillReturnError(fault)
					}
					if step == stage {
						break
					}
				}
				if stage != "commit" {
					mock.ExpectRollback()
				}
			}
			result, err := (Datasource{Conn: db}).RecordTransactionWithBalancesAndOutbox(context.Background(), txn, balances[0], balances[1], outbox)
			require.Error(t, err)
			require.Nil(t, result, "a failed atomic write must not return an applied transaction")
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestAtomicBatchPersistenceFailuresRollBack(t *testing.T) {
	for _, stage := range []string{"begin", "balances", "copy prepare", "copy row", "copy flush", "outbox query", "outbox scan", "missing outbox receipt", "commit"} {
		t.Run(stage, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			txn, balances, outbox := atomicFailureFixture()
			fault := errors.New("injected " + stage + " failure")
			begin := mock.ExpectBegin()
			if stage == "begin" {
				begin.WillReturnError(fault)
			} else {
				update := mock.ExpectQuery("UPDATE blnk.balances AS b")
				if stage == "balances" {
					update.WillReturnError(fault)
				} else {
					update.WillReturnRows(sqlmock.NewRows([]string{"balance_id"}).AddRow("source").AddRow("destination"))
					copy := mock.ExpectPrepare("COPY .*transactions")
					if stage == "copy prepare" {
						copy.WillReturnError(fault)
					} else {
						copy.WillBeClosed()
						row := copy.ExpectExec()
						if stage == "copy row" {
							row.WillReturnError(fault)
						} else {
							row.WillReturnResult(sqlmock.NewResult(0, 1))
							flush := copy.ExpectExec().WithArgs()
							if stage == "copy flush" {
								flush.WillReturnError(fault)
							} else {
								flush.WillReturnResult(sqlmock.NewResult(0, 1))
								insert := mock.ExpectQuery("INSERT INTO blnk.lineage_outbox")
								switch stage {
								case "outbox query":
									insert.WillReturnError(fault)
								case "outbox scan":
									insert.WillReturnRows(sqlmock.NewRows([]string{"id", "transaction_id"}).AddRow("invalid id", txn.TransactionID))
								case "missing outbox receipt":
									insert.WillReturnRows(sqlmock.NewRows([]string{"id", "transaction_id"}))
								case "commit":
									insert.WillReturnRows(sqlmock.NewRows([]string{"id", "transaction_id"}).AddRow(1, txn.TransactionID))
									mock.ExpectCommit().WillReturnError(fault)
								}
							}
						}
					}
				}
				if stage != "commit" {
					mock.ExpectRollback()
				}
			}
			result, err := (Datasource{Conn: db}).RecordTransactionsWithBalanceSetAndOutboxes(context.Background(), []*model.Transaction{txn}, balances, []*model.LineageOutbox{outbox})
			require.Error(t, err)
			require.Nil(t, result, "a failed batch must never acknowledge any payment")
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
