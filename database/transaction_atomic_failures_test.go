package database

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/blnkfinance/blnk/internal/apierror"
	"github.com/blnkfinance/blnk/model"
	"github.com/lib/pq"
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
							expect.WillReturnRows(sqlmock.NewRows([]string{"id", "transaction_id"}).AddRow(1, txn.TransactionID))
						}
					case "commit":
						mock.ExpectCommit().WillReturnError(fault)
						expectNotRecorded(mock, txn.TransactionID)
					}
					if step == stage {
						break
					}
				}
				if stage != "commit" {
					mock.ExpectRollback()
				}
			}
			err = (Datasource{Conn: db}).RecordPosting(context.Background(), []*model.Transaction{txn}, nil, balances, []*model.LineageOutbox{outbox})
			require.Error(t, err)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

// TestRecordPosting_SingleInsertErrors tests the error codes returned for single-row insert failures.
// It triggers the [recordTransactionInTx] path and asserts the returned error for particular scenarios:
// A single-row insert refused by the unique reference index is returned as a duplicate reference error
// (just as it is for a batch insert). Any other failure is returned as an internal server error.
func TestRecordPosting_SingleInsertErrors(t *testing.T) {
	for _, tc := range []struct {
		name      string
		insertErr error
		want      apierror.ErrorCode
	}{
		{"reference already used", &pq.Error{Code: "23505", Constraint: "idx_transactions_reference_unique"}, apierror.ErrTxnDuplicateReference},
		{"other unique constraint", &pq.Error{Code: "23505", Constraint: "transactions_pkey"}, apierror.ErrInternalServer},
		{"connection failure", errors.New("connection reset by peer"), apierror.ErrInternalServer},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			txn, balances, _ := atomicFailureFixture()

			mock.ExpectBegin()
			mock.ExpectQuery("UPDATE blnk.balances AS b").
				WillReturnRows(sqlmock.NewRows([]string{"balance_id"}).AddRow(balances[0].BalanceID).AddRow(balances[1].BalanceID))
			mock.ExpectExec("INSERT INTO blnk.transactions").WillReturnError(tc.insertErr)
			mock.ExpectRollback()

			err = (Datasource{Conn: db}).RecordPosting(context.Background(), []*model.Transaction{txn}, nil, balances, nil)
			var apiErr apierror.APIError
			require.ErrorAs(t, err, &apiErr)
			require.Equal(t, tc.want, apiErr.Code)
			// This check is necessary because [isConstraintViolation] reads the database error from the details.
			require.Equal(t, tc.insertErr, apiErr.Details)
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
							copy.ExpectExec().WillReturnResult(sqlmock.NewResult(0, 1))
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
									expectNotRecorded(mock, txn.TransactionID)
								}
							}
						}
					}
				}
				if stage != "commit" {
					mock.ExpectRollback()
				}
			}
			sibling := *txn
			sibling.TransactionID, sibling.Reference = "txn_sibling", "ref_sibling"
			err = (Datasource{Conn: db}).RecordPosting(context.Background(), []*model.Transaction{txn, &sibling}, nil, balances, []*model.LineageOutbox{outbox})
			require.Error(t, err)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

// One lineage row takes ten parameters and one statement at most 65,535, so a
// large atomic batch writes its lineage work in chunks of one transaction.
func TestRecordPostingChunksLineageOutboxes(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	outboxes := make([]*model.LineageOutbox, maxLineageOutboxesPerInsert+1)
	first := sqlmock.NewRows([]string{"id", "transaction_id"})
	for i := range outboxes {
		outboxes[i] = &model.LineageOutbox{TransactionID: fmt.Sprintf("txn_%d", i), Payload: []byte("{}")}
		if i < maxLineageOutboxesPerInsert {
			first.AddRow(i+1, outboxes[i].TransactionID)
		}
	}
	last := outboxes[maxLineageOutboxesPerInsert]
	mock.ExpectBegin()
	mock.ExpectQuery("INSERT INTO blnk.lineage_outbox").WillReturnRows(first)
	mock.ExpectQuery("INSERT INTO blnk.lineage_outbox").WillReturnRows(sqlmock.NewRows([]string{"id", "transaction_id"}).AddRow(len(outboxes), last.TransactionID))
	mock.ExpectCommit()

	require.NoError(t, (Datasource{Conn: db}).RecordPosting(context.Background(), nil, nil, nil, outboxes))
	require.Equal(t, int64(len(outboxes)), last.ID)
	require.NoError(t, mock.ExpectationsWereMet())
}

// expectNotRecorded answers the check made after a failed commit.
func expectNotRecorded(mock sqlmock.Sqlmock, transactionID string) {
	mock.ExpectBegin()
	mock.ExpectExec("INSERT INTO blnk.transactions").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectRollback()
	mock.ExpectQuery("SELECT EXISTS").WithArgs(transactionID).
		WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))
}
