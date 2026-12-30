package database

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

const conflictOriginalLookup = `SELECT ` + queuedReferenceConflictColumns + ` FROM blnk.transactions
	WHERE transaction_id = $1 AND status IN ('QUEUED', 'SCHEDULED') FOR UPDATE`
const conflictOccupantLookup = `SELECT parent_transaction FROM blnk.transactions WHERE reference = $1`
const conflictChildLookup = `SELECT ` + queuedReferenceConflictColumns + ` FROM blnk.transactions
	WHERE parent_transaction = $1
		  AND source = $2 AND destination = $3 AND currency = $4
		  AND precision = $5 AND precise_amount = $6
		  AND status = 'REJECTED' AND reference LIKE 'queued\_rejection\_%' ESCAPE '\'
		ORDER BY created_at, transaction_id LIMIT 2`
const conflictRejectionInsert = `INSERT INTO blnk.transactions
	(transaction_id, parent_transaction, source, reference, amount, precise_amount, precision, currency, destination, description, status, created_at, meta_data, scheduled_for, hash, effective_date)
	VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
	ON CONFLICT DO NOTHING`

func referenceConflictFixture() (*model.Transaction, *model.Transaction) {
	original := &model.Transaction{
		TransactionID: "queued_original", Reference: "payment", Source: "source", Destination: "destination",
		Amount: 10, AmountString: "10", PreciseAmount: big.NewInt(1000), Precision: 100, Currency: "USD",
		Status: "QUEUED", CreatedAt: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		MetaData: map[string]interface{}{"customer_note": "preserve"},
	}
	original.EffectiveDate = &original.CreatedAt
	rejection := original.Clone()
	rejection.TransactionID = "queue_copy"
	rejection.ParentTransaction = original.TransactionID
	rejection.Reference += "_q"
	rejection.Status = "REJECTED"
	rejection.MetaData["blnk_rejection_reason"] = "queued execution reference is occupied"
	return original, rejection
}

func conflictTransactionRows(t *testing.T, transactions ...*model.Transaction) *sqlmock.Rows {
	t.Helper()
	rows := sqlmock.NewRows([]string{"transaction_id", "parent_transaction", "source", "reference", "amount", "precise_amount", "precision", "currency", "destination", "description", "status", "created_at", "meta_data", "scheduled_for", "hash", "effective_date"})
	for _, transaction := range transactions {
		metadata, err := json.Marshal(transaction.MetaData)
		require.NoError(t, err)
		rows.AddRow(transaction.TransactionID, transaction.ParentTransaction, transaction.Source, transaction.Reference,
			transaction.Amount, transaction.PreciseAmount.String(), transaction.Precision, transaction.Currency,
			transaction.Destination, transaction.Description, transaction.Status, transaction.CreatedAt,
			metadata, transaction.ScheduledFor, transaction.Hash, transaction.EffectiveDate)
	}
	return rows
}

func newReferenceConflictDatasource(t *testing.T) (Datasource, sqlmock.Sqlmock) {
	t.Helper()
	db, expectations, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, expectations.ExpectationsWereMet())
		_ = db.Close()
	})
	return Datasource{Conn: db}, expectations
}

func expectReferenceConflictReads(t *testing.T, expectations sqlmock.Sqlmock, original, rejection *model.Transaction, children ...*model.Transaction) {
	t.Helper()
	expectations.ExpectBegin()
	expectations.ExpectQuery(conflictOriginalLookup).WithArgs(rejection.ParentTransaction).WillReturnRows(conflictTransactionRows(t, original))
	// A null parent is common for an unrelated synchronous payment.
	expectations.ExpectQuery(conflictOccupantLookup).WithArgs(rejection.Reference).
		WillReturnRows(sqlmock.NewRows([]string{"parent_transaction"}).AddRow(nil))
	expectations.ExpectQuery(conflictChildLookup).WithArgs(original.TransactionID, original.Source, original.Destination, original.Currency, original.Precision, original.PreciseAmount.String()).WillReturnRows(conflictTransactionRows(t, children...))
}

type generatedConflictValue struct {
	prefix string
	value  *string
}

func (arg generatedConflictValue) Match(value driver.Value) bool {
	text, ok := value.(string)
	if !ok || !strings.HasPrefix(text, arg.prefix) {
		return false
	}
	*arg.value = text
	return true
}

func expectReferenceConflictInsert(expectations sqlmock.Sqlmock, rejection *model.Transaction, id, reference *string) *sqlmock.ExpectedExec {
	return expectations.ExpectExec(conflictRejectionInsert).WithArgs(
		generatedConflictValue{prefix: "txn_", value: id}, rejection.ParentTransaction, rejection.Source,
		generatedConflictValue{prefix: "queued_rejection_", value: reference}, "10", "1000", rejection.Precision,
		rejection.Currency, rejection.Destination, rejection.Description, "REJECTED", rejection.CreatedAt,
		sqlmock.AnyArg(), rejection.ScheduledFor, sqlmock.AnyArg(), rejection.EffectiveDate,
	)
}

func TestQueuedReferenceConflictRejectionPersistsFreshTerminalChild(t *testing.T) {
	for _, status := range []string{"QUEUED", "SCHEDULED"} {
		t.Run(status, func(t *testing.T) {
			ds, expectations := newReferenceConflictDatasource(t)
			original, rejection := referenceConflictFixture()
			original.Status = status
			expectReferenceConflictReads(t, expectations, original, rejection)
			var id, reference string
			expectReferenceConflictInsert(expectations, rejection, &id, &reference).WillReturnResult(sqlmock.NewResult(0, 1))
			expectations.ExpectCommit()

			stored, created, err := ds.RecordQueuedReferenceConflictRejection(context.Background(), rejection)
			require.NoError(t, err)
			require.True(t, created)
			require.Equal(t, id, stored.TransactionID)
			require.Equal(t, reference, stored.Reference)
			require.NotEqual(t, rejection.TransactionID, stored.TransactionID)
			require.NotEqual(t, rejection.Reference, stored.Reference)
			require.Equal(t, original.TransactionID, stored.ParentTransaction)
			require.Equal(t, "REJECTED", stored.Status)
			require.Equal(t, "1000", stored.PreciseAmount.String())
			require.Equal(t, "10", stored.AmountString)
			require.Equal(t, rejection.MetaData, stored.MetaData)
			require.Equal(t, "payment_q", rejection.Reference, "the failed task must retain its canonical identity")
			require.Equal(t, "queue_copy", rejection.TransactionID)
			require.NotContains(t, original.MetaData, "blnk_rejection_reason")
		})
	}
}

func TestQueuedReferenceConflictRejectionRetriesGeneratedReferenceCollision(t *testing.T) {
	ds, expectations := newReferenceConflictDatasource(t)
	original, rejection := referenceConflictFixture()
	expectReferenceConflictReads(t, expectations, original, rejection)
	var firstID, firstReference, secondID, secondReference string
	expectReferenceConflictInsert(expectations, rejection, &firstID, &firstReference).WillReturnResult(sqlmock.NewResult(0, 0))
	expectReferenceConflictInsert(expectations, rejection, &secondID, &secondReference).WillReturnResult(sqlmock.NewResult(0, 1))
	expectations.ExpectCommit()

	stored, created, err := ds.RecordQueuedReferenceConflictRejection(context.Background(), rejection)
	require.NoError(t, err)
	require.True(t, created)
	require.NotEqual(t, firstID, secondID)
	require.NotEqual(t, firstReference, secondReference, "retrying an occupied deterministic rejection reference would remain stuck")
	require.Equal(t, secondReference, stored.Reference)
}

func TestQueuedReferenceConflictRejectionReusesPriorChildWithoutMetadataMarker(t *testing.T) {
	ds, expectations := newReferenceConflictDatasource(t)
	original, rejection := referenceConflictFixture()
	prior := rejection.Clone()
	prior.TransactionID = "persisted_terminal"
	prior.Reference = "any_prior_generated_reference"
	prior.MetaData = map[string]interface{}{"customer_note": "metadata was edited"}
	expectReferenceConflictReads(t, expectations, original, rejection, prior)
	expectations.ExpectCommit()

	stored, created, err := ds.RecordQueuedReferenceConflictRejection(context.Background(), rejection)
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, prior.TransactionID, stored.TransactionID)
	require.Equal(t, prior.Reference, stored.Reference)
	require.Equal(t, prior.MetaData, stored.MetaData)
}

func TestQueuedReferenceConflictRejectionValidatesOriginalMovement(t *testing.T) {
	for name, mutate := range map[string]func(*model.Transaction){
		"reference": func(txn *model.Transaction) { txn.Reference = "other_q" },
		"parent":    func(txn *model.Transaction) { txn.ParentTransaction = "other_parent" },
		"source":    func(txn *model.Transaction) { txn.Source = "other_source" },
		"destination": func(txn *model.Transaction) {
			txn.Destination = "other_destination"
		},
		"currency":  func(txn *model.Transaction) { txn.Currency = "EUR" },
		"precision": func(txn *model.Transaction) { txn.Precision = 1000 },
		"amount":    func(txn *model.Transaction) { txn.PreciseAmount = big.NewInt(900) },
	} {
		t.Run(name, func(t *testing.T) {
			ds, expectations := newReferenceConflictDatasource(t)
			original, rejection := referenceConflictFixture()
			mutate(rejection)
			expectations.ExpectBegin()
			expectations.ExpectQuery(conflictOriginalLookup).WithArgs(rejection.ParentTransaction).WillReturnRows(conflictTransactionRows(t, original))
			expectations.ExpectRollback()
			stored, created, err := ds.RecordQueuedReferenceConflictRejection(context.Background(), rejection)
			require.ErrorContains(t, err, "does not match queued original")
			require.Nil(t, stored)
			require.False(t, created)
		})
	}
}

func TestQueuedReferenceConflictRejectionRejectsSameParentOccupant(t *testing.T) {
	ds, expectations := newReferenceConflictDatasource(t)
	original, rejection := referenceConflictFixture()
	expectations.ExpectBegin()
	expectations.ExpectQuery(conflictOriginalLookup).WithArgs(rejection.ParentTransaction).WillReturnRows(conflictTransactionRows(t, original))
	expectations.ExpectQuery(conflictOccupantLookup).WithArgs(rejection.Reference).
		WillReturnRows(sqlmock.NewRows([]string{"parent_transaction"}).AddRow(original.TransactionID))
	expectations.ExpectRollback()
	stored, created, err := ds.RecordQueuedReferenceConflictRejection(context.Background(), rejection)
	require.ErrorContains(t, err, "belongs to original")
	require.Nil(t, stored)
	require.False(t, created, "a same-parent mismatch must not become an unrelated-reference rejection")
}

func TestQueuedReferenceConflictRejectionValidatesPriorChild(t *testing.T) {
	for name, mutate := range map[string]func(*model.Transaction){
		"status": func(txn *model.Transaction) { txn.Status = "APPLIED" },
		"parent": func(txn *model.Transaction) { txn.ParentTransaction = "other_parent" },
		"source": func(txn *model.Transaction) { txn.Source = "other_source" },
		"destination": func(txn *model.Transaction) {
			txn.Destination = "other_destination"
		},
		"currency":            func(txn *model.Transaction) { txn.Currency = "EUR" },
		"precision":           func(txn *model.Transaction) { txn.Precision = 1000 },
		"amount":              func(txn *model.Transaction) { txn.PreciseAmount = big.NewInt(900) },
		"empty reference":     func(txn *model.Transaction) { txn.Reference = "" },
		"canonical reference": func(txn *model.Transaction) { txn.Reference = "payment_q" },
	} {
		t.Run(name, func(t *testing.T) {
			ds, expectations := newReferenceConflictDatasource(t)
			original, rejection := referenceConflictFixture()
			prior := rejection.Clone()
			prior.Reference = "prior_generated_reference"
			mutate(prior)
			expectReferenceConflictReads(t, expectations, original, rejection, prior)
			expectations.ExpectRollback()
			stored, created, err := ds.RecordQueuedReferenceConflictRejection(context.Background(), rejection)
			require.ErrorContains(t, err, "existing child does not match")
			require.Nil(t, stored)
			require.False(t, created)
		})
	}
}

func TestQueuedReferenceConflictRejectionDoesNotChooseBetweenMultipleChildren(t *testing.T) {
	ds, expectations := newReferenceConflictDatasource(t)
	original, rejection := referenceConflictFixture()
	first, second := rejection.Clone(), rejection.Clone()
	first.Reference, second.Reference = "first_generated", "second_generated"
	expectReferenceConflictReads(t, expectations, original, rejection, first, second)
	expectations.ExpectRollback()
	stored, created, err := ds.RecordQueuedReferenceConflictRejection(context.Background(), rejection)
	require.ErrorContains(t, err, "existing child does not match")
	require.Nil(t, stored)
	require.False(t, created)
}

func TestQueuedReferenceConflictRejectionPersistenceFailuresRemainRetryable(t *testing.T) {
	for _, stage := range []string{"begin", "original", "occupant", "children", "insert", "receipt", "commit", "generated collisions"} {
		t.Run(stage, func(t *testing.T) {
			ds, expectations := newReferenceConflictDatasource(t)
			original, rejection := referenceConflictFixture()
			failure := errors.New("injected " + stage + " failure")
			begin := expectations.ExpectBegin()
			if stage == "begin" {
				begin.WillReturnError(failure)
			} else {
				for _, step := range []string{"original", "occupant", "children", "insert", "receipt", "commit"} {
					switch step {
					case "original":
						query := expectations.ExpectQuery(conflictOriginalLookup).WithArgs(rejection.ParentTransaction)
						if stage == step {
							query.WillReturnError(failure)
						} else {
							query.WillReturnRows(conflictTransactionRows(t, original))
						}
					case "occupant":
						query := expectations.ExpectQuery(conflictOccupantLookup).WithArgs(rejection.Reference)
						if stage == step {
							query.WillReturnError(failure)
						} else {
							query.WillReturnRows(sqlmock.NewRows([]string{"parent_transaction"}).AddRow("other_parent"))
						}
					case "children":
						query := expectations.ExpectQuery(conflictChildLookup).WithArgs(original.TransactionID, original.Source, original.Destination, original.Currency, original.Precision, original.PreciseAmount.String())
						if stage == step {
							query.WillReturnError(failure)
						} else {
							query.WillReturnRows(conflictTransactionRows(t))
						}
					case "insert":
						var id, reference string
						write := expectReferenceConflictInsert(expectations, rejection, &id, &reference)
						switch stage {
						case "insert":
							write.WillReturnError(failure)
						case "receipt":
							write.WillReturnResult(sqlmock.NewErrorResult(failure))
						case "generated collisions":
							write.WillReturnResult(sqlmock.NewResult(0, 0))
							for i := 1; i < queuedReferenceConflictInsertAttempts; i++ {
								expectReferenceConflictInsert(expectations, rejection, &id, &reference).WillReturnResult(sqlmock.NewResult(0, 0))
							}
						default:
							write.WillReturnResult(sqlmock.NewResult(0, 1))
						}
					case "commit":
						expectations.ExpectCommit().WillReturnError(failure)
					}
					if step == stage || (step == "insert" && (stage == "receipt" || stage == "generated collisions")) {
						break
					}
				}
				if stage != "commit" {
					expectations.ExpectRollback()
				}
			}

			stored, created, err := ds.RecordQueuedReferenceConflictRejection(context.Background(), rejection)
			if stage == "generated collisions" {
				require.ErrorContains(t, err, "could not allocate an unused")
			} else {
				require.ErrorIs(t, err, failure)
			}
			require.Nil(t, stored, "uncertain persistence cannot acknowledge queued work")
			require.False(t, created)
		})
	}
}
