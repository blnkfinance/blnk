package blnk

import (
	"context"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

func TestAtomicRollbackBudgetScalesWithBatchSize(t *testing.T) {
	ctx := context.Background()
	b, _ := newCoreTestBlnk(t)
	b.Config().Transaction.AtomicRollbackTimeout = 0

	require.Equal(t, minAtomicRollbackBudget, b.atomicRollbackBudget(ctx, model.GenerateUUIDWithSuffix("bulk"), 0))
	require.Equal(t, minAtomicRollbackBudget+10000*atomicRollbackPerItem,
		b.atomicRollbackBudget(ctx, model.GenerateUUIDWithSuffix("bulk"), 10000),
		"a 10k batch must not be held to the 30s floor")

	// A queued batch is sized from its tracked progress when the caller
	// does not know the size.
	batchID := model.GenerateUUIDWithSuffix("bulk")
	require.NoError(t, b.trackQueuedAtomicBatch(ctx, batchID, 2000))
	t.Cleanup(func() { b.redis.Del(ctx, atomicBatchProgressKey(batchID)) })
	require.Equal(t, minAtomicRollbackBudget+2000*atomicRollbackPerItem, b.atomicRollbackBudget(ctx, batchID, 0))

	b.Config().Transaction.AtomicRollbackTimeout = 5 * time.Minute
	t.Cleanup(func() { b.Config().Transaction.AtomicRollbackTimeout = 0 })
	require.Equal(t, 5*time.Minute, b.atomicRollbackBudget(ctx, batchID, 10000), "configured timeout wins")
}

func TestBatchHasRejectedTransactionIgnoresOtherBatches(t *testing.T) {
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	source, destination := newBalancePair(t, ds)

	reject := func(batchID, parent string) {
		t.Helper()
		txn := &model.Transaction{
			TransactionID: model.GenerateUUIDWithSuffix("txn"), ParentTransaction: parent,
			Reference: model.GenerateUUIDWithSuffix("rejected"), Source: source.BalanceID, Destination: destination.BalanceID,
			Amount: 1, Precision: 100, Currency: "USD", Status: StatusRejected,
			MetaData: map[string]interface{}{"QUEUED_PARENT_TRANSACTION": batchID},
		}
		model.ApplyPrecision(txn)
		_, err := b.datasource.RecordTransaction(ctx, txn)
		require.NoError(t, err)
	}

	clean := model.GenerateUUIDWithSuffix("bulk")
	other := model.GenerateUUIDWithSuffix("bulk")
	reject(other, model.GenerateUUIDWithSuffix("txn"))
	rejected, err := ds.BatchHasRejectedTransaction(ctx, clean)
	require.NoError(t, err)
	require.False(t, rejected, "a rejection in another batch must not fail this one")

	// The execution child of a queued original points at the original, not
	// the batch, and is found through the batch id it carries in metadata.
	failed := model.GenerateUUIDWithSuffix("bulk")
	reject(failed, model.GenerateUUIDWithSuffix("txn"))
	rejected, err = ds.BatchHasRejectedTransaction(ctx, failed)
	require.NoError(t, err)
	require.True(t, rejected)

	// Synchronous children point at the batch directly.
	direct := model.GenerateUUIDWithSuffix("bulk")
	reject("", direct)
	rejected, err = ds.BatchHasRejectedTransaction(ctx, direct)
	require.NoError(t, err)
	require.True(t, rejected)
}
