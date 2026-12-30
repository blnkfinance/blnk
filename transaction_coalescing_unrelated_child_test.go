package blnk

import (
	"context"
	"testing"

	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

// A payment that only names a queued transfer as its parent is not that
// transfer's execution. The coalescing checks must keep treating the queued
// transfer as pending: not applied, still a batch candidate, and not dropped
// from a batch that holds the lock. Otherwise its queue task would be asked to
// replay an execution that does not exist.
func TestQueuedCoalescingIgnoresUnrelatedChildPayment(t *testing.T) {
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	b.Config().Transaction.EnableCoalescing = true
	b.Config().Transaction.BatchSize = 10
	// Without the in-process tracker each task has only the database to go on,
	// as when the workers run in separate processes.
	b.queuedBatches = nil
	funding, source := newBalancePair(t, ds)
	_, destination := newBalancePair(t, ds)
	recordAppliedTxn(t, b, funding.BalanceID, source.BalanceID, 100)
	copies := queueOverlapTransactions(t, b, source.BalanceID, destination.BalanceID, 3)
	parents := queuedBatchParentIDs(copies)

	otherSource, otherDestination := newBalancePair(t, ds)
	for _, parent := range parents {
		_, err := b.QueueTransaction(ctx, &model.Transaction{
			ParentTransaction: parent, Source: otherSource.BalanceID, Destination: otherDestination.BalanceID,
			Reference: model.GenerateUUIDWithSuffix("related"), Amount: 1, Precision: 100, Currency: "USD",
			AllowOverdraft: true, SkipQueue: true,
		})
		require.NoError(t, err)
	}

	state := func(txn *model.Transaction) (bool, bool) {
		t.Helper()
		applied, hasCandidates, err := ds.GetQueuedCoalescingState(ctx, txn.ParentTransaction, txn.Source, txn.Destination, txn.Currency, txn.CreatedAt)
		require.NoError(t, err)
		return applied, hasCandidates
	}
	applied, hasCandidates := state(copies[0])
	require.False(t, applied, "an unrelated payment does not execute this queued transfer")
	require.True(t, hasCandidates, "queued transfers with only an unrelated child are still batch candidates")
	appliedParents, err := ds.GetAppliedQueuedParents(ctx, parents)
	require.NoError(t, err)
	require.Empty(t, appliedParents, "an unrelated payment must not drop a queued transfer from its batch")

	// The first task leads a batch that posts all three transfers.
	posted, err := b.ProcessQueuedTransaction(ctx, copies[0], false)
	require.NoError(t, err)
	require.NotNil(t, posted)
	require.Equal(t, "9700", balanceOf(t, ds, source.BalanceID))
	require.Equal(t, "300", balanceOf(t, ds, destination.BalanceID))

	appliedParents, err = ds.GetAppliedQueuedParents(ctx, parents)
	require.NoError(t, err)
	require.Len(t, appliedParents, len(parents))
	applied, hasCandidates = state(copies[1])
	require.True(t, applied)
	require.False(t, hasCandidates)

	// A sibling's own task then returns its recorded execution and posts nothing more.
	replayed, err := b.ProcessQueuedTransaction(ctx, copies[1], false)
	require.NoError(t, err)
	require.Equal(t, StatusApplied, replayed.Status)
	require.Equal(t, copies[1].ParentTransaction, replayed.ParentTransaction)
	require.Equal(t, "9700", balanceOf(t, ds, source.BalanceID))
}
