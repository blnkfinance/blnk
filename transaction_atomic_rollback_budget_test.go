package blnk

import (
	"context"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/model"
	"github.com/redis/go-redis/v9"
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

// A queued atomic batch that fails while Redis is unavailable must still
// leave durable evidence in Postgres, so the worker rejects the item that was
// queued before the failure once Redis is back (#438).
func TestQueuedAtomicAbortRecordsRejectionWithoutRedis(t *testing.T) {
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	source, destination := newBalancePair(t, ds)

	batchID := model.GenerateUUIDWithSuffix("bulk")
	item := &model.Transaction{
		Reference: model.GenerateUUIDWithSuffix("ref"), Source: source.BalanceID, Destination: destination.BalanceID,
		Amount: 50, Precision: 100, Currency: "USD", Atomic: true, AllowOverdraft: true,
	}
	_, err := b.processBulkTransactions(ctx, []*model.Transaction{item}, batchID, false, false)
	require.NoError(t, err)

	live := b.redis
	b.redis = redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1, DialTimeout: 100 * time.Millisecond})
	_, err = b.rollbackFailedBulkRequest(ctx, batchID, 2, false, true)
	_ = b.redis.Close()
	b.redis = live
	require.Error(t, err, "the abort cannot finish without Redis")

	rejected, err := ds.BatchHasRejectedTransaction(ctx, batchID)
	require.NoError(t, err)
	require.True(t, rejected, "the batch must be failed in Postgres before Redis is needed")
	pending, err := ds.GetPendingAtomicBatchTransaction(ctx, batchID)
	require.NoError(t, err)
	require.Nil(t, pending, "the queued item must have its rejection recorded")
}

// After a sync request has rolled its queued batch back and answered with the
// error, the worker rejects the leftover items without reporting the batch
// again.
func TestSyncQueuedAtomicAbortMarksBatchReported(t *testing.T) {
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	source, destination := newBalancePair(t, ds)

	batchID := model.GenerateUUIDWithSuffix("bulk")
	item := &model.Transaction{
		Reference: model.GenerateUUIDWithSuffix("ref"), Source: source.BalanceID, Destination: destination.BalanceID,
		Amount: 50, Precision: 100, Currency: "USD", Atomic: true, AllowOverdraft: true,
	}
	_, err := b.processBulkTransactions(ctx, []*model.Transaction{item}, batchID, false, false)
	require.NoError(t, err)
	t.Cleanup(func() {
		b.redis.Del(ctx, atomicBatchFailedKey(batchID), atomicBatchReportedKey(batchID))
	})

	_, err = b.rollbackFailedBulkRequest(ctx, batchID, 2, false, true)
	require.NoError(t, err)
	reported, err := b.redis.Exists(ctx, atomicBatchReportedKey(batchID)).Result()
	require.NoError(t, err)
	require.Equal(t, int64(1), reported, "a sync abort answers the request, so the batch is already reported")
}
