package blnk

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/big"
	"testing"

	"github.com/blnkfinance/blnk/model"
	"github.com/lib/pq"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestQueuedReferenceOutcomeVerifiesFullPriorMovement(t *testing.T) {
	for _, change := range []struct {
		name   string
		mutate func(*model.Transaction)
	}{
		{"source", func(txn *model.Transaction) { txn.Source = "other-source" }},
		{"destination", func(txn *model.Transaction) { txn.Destination = "other-destination" }},
		{"amount", func(txn *model.Transaction) { txn.PreciseAmount = big.NewInt(31) }},
		{"missing amount", func(txn *model.Transaction) { txn.PreciseAmount = nil }},
		{"currency", func(txn *model.Transaction) { txn.Currency = "EUR" }},
		{"precision", func(txn *model.Transaction) { txn.Precision = 100 }},
		{"queued", func(txn *model.Transaction) { txn.Status = StatusQueued }},
		{"unexpected hold", func(txn *model.Transaction) { txn.Status = StatusInflight }},
	} {
		t.Run(change.name, func(t *testing.T) {
			b, ds, _, hooks := newPostingFailureBlnk(t)
			original := postingTxn("accepted", 30)
			queued := createQueueCopy(original, original.Reference)
			prior := queued.Clone()
			prior.Status = StatusApplied
			change.mutate(prior)
			ds.On("GetTransactionByRef", mock.Anything, queued.Reference).
				Return(model.Transaction{TransactionID: prior.TransactionID}, nil).Once()
			ds.On("GetTransaction", mock.Anything, prior.TransactionID).Return(prior, nil).Once()
			ds.On("GetTransaction", mock.Anything, original.TransactionID).Return(original, nil).Once()
			outcome, created, err := b.resolveQueuedReferenceOutcome(context.Background(), queued, "collision")
			require.Error(t, err)
			require.False(t, IsDuplicateReferenceError(err), "unverified work must stay retryable")
			require.Nil(t, outcome)
			require.False(t, created)
			require.Zero(t, hooks.postCalls)
			ds.AssertNotCalled(t, "RecordQueuedReferenceConflictRejection", mock.Anything, mock.Anything)
		})
	}
}

func TestQueuedReferenceResolutionFailureNeverCountsAsCompletion(t *testing.T) {
	for _, stage := range []string{"reference lookup", "full prior lookup", "original lookup", "rejection insert"} {
		t.Run(stage, func(t *testing.T) {
			b, ds, _, hooks := newPostingFailureBlnk(t)
			original := postingTxn("accepted", 30)
			queued := createQueueCopy(original, original.Reference)
			prior := queued.Clone()
			prior.ParentTransaction, prior.Status = "unrelated-parent", StatusApplied
			failure := &pq.Error{Code: "23505", Constraint: "transactions_reference_key"}
			if stage == "reference lookup" {
				ds.On("GetTransactionByRef", mock.Anything, queued.Reference).Return(model.Transaction{}, failure).Once()
			} else {
				ds.On("GetTransactionByRef", mock.Anything, queued.Reference).Return(*prior, nil).Once()
				if stage == "full prior lookup" {
					ds.On("GetTransaction", mock.Anything, prior.TransactionID).Return((*model.Transaction)(nil), failure).Once()
				} else {
					ds.On("GetTransaction", mock.Anything, prior.TransactionID).Return(prior, nil).Once()
					if stage == "original lookup" {
						ds.On("GetTransaction", mock.Anything, original.TransactionID).Return((*model.Transaction)(nil), failure).Once()
					} else {
						ds.On("GetTransaction", mock.Anything, original.TransactionID).Return(original, nil).Once()
						ds.On("RecordQueuedReferenceConflictRejection", mock.Anything, mock.MatchedBy(func(rejection *model.Transaction) bool {
							return rejection.Status == StatusRejected && rejection.ParentTransaction == original.TransactionID && sameQueuedMovement(rejection, original)
						})).Return((*model.Transaction)(nil), false, failure).Once()
					}
				}
			}
			outcome, created, err := b.resolveQueuedReferenceOutcome(context.Background(), queued, "collision")
			require.ErrorIs(t, err, failure, "preserve the underlying failure for diagnostics")
			require.False(t, IsDuplicateReferenceError(fmt.Errorf("consumer context: %w", err)), "even wrapped unique-constraint causes are not completed work")
			var unresolved *queuedReferenceResolutionError
			require.True(t, errors.As(err, &unresolved))
			require.Nil(t, outcome)
			require.False(t, created)
			require.Zero(t, hooks.postCalls)
		})
	}
}

func TestRejectTransactionReusesVerifiedDirectOutcome(t *testing.T) {
	for _, parentKind := range []string{"missing synthetic parent", "nonqueued parent", "lookup unavailable"} {
		t.Run(parentKind, func(t *testing.T) {
			b, ds, server, hooks := newPostingFailureBlnk(t)
			txn := postingTxn("legacy", 30)
			txn.ParentTransaction = "txn_synthetic_split"
			txn.Atomic = true
			txn.MetaData = map[string]interface{}{"atomic": true, "QUEUED_PARENT_TRANSACTION": txn.ParentTransaction}
			prior := txn.Clone()
			prior.Status = StatusRejected
			require.NoError(t, server.Set(atomicBatchReportedKey(txn.ParentTransaction), "reported"))
			ds.On("TransactionExistsByRef", mock.Anything, txn.Reference).Return(true, nil).Once()
			ds.On("GetTransactionByRef", mock.Anything, txn.Reference).Return(*prior, nil).Once()
			ds.On("GetTransaction", mock.Anything, prior.TransactionID).Return(prior, nil).Once()
			var parent *model.Transaction
			var lookupErr error
			switch parentKind {
			case "missing synthetic parent":
				lookupErr = sql.ErrNoRows
			case "nonqueued parent":
				parent = &model.Transaction{TransactionID: txn.ParentTransaction, Status: StatusApplied}
			default:
				lookupErr = errors.New("parent lookup unavailable")
			}
			ds.On("GetTransaction", mock.Anything, txn.ParentTransaction).Return(parent, lookupErr).Once()
			result, err := b.RejectTransaction(context.Background(), txn, "retry")
			if parentKind == "lookup unavailable" {
				require.ErrorIs(t, err, lookupErr)
				require.False(t, IsDuplicateReferenceError(err))
				require.Nil(t, result)
			} else {
				require.NoError(t, err)
				require.Equal(t, prior.TransactionID, result.TransactionID)
			}
			require.Zero(t, hooks.postCalls, "a verified earlier outcome must not rerun rejection hooks")
			ds.AssertNotCalled(t, "RecordQueuedReferenceConflictRejection", mock.Anything, mock.Anything)
		})
	}
}
