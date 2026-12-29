package blnk

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/model"
	"github.com/hibiken/asynq"
	"github.com/stretchr/testify/require"
)

// failQueuedAtomicBatchOf fails a queued batch as a worker does, by rejecting
// its first item.
func failQueuedAtomicBatchOf(t *testing.T, b *Blnk, batchID string) {
	t.Helper()
	pending, err := b.datasource.GetPendingAtomicBatchTransactions(context.Background(), batchID)
	require.NoError(t, err)
	require.NotEmpty(t, pending)
	restoreTransactionFlagsFromMetadata(pending[0])
	_, err = b.RejectTransaction(context.Background(), createQueueCopy(pending[0], pending[0].Reference), "insufficient funds")
	require.NoError(t, err)
}

func TestFailedAtomicBatchSurvivesRedisLossForWorkersAndRecovery(t *testing.T) {
	for _, split := range []bool{false, true} {
		t.Run(fmt.Sprintf("split=%t", split), func(t *testing.T) {
			ctx := context.Background()
			b, ds := newCoreTestBlnk(t)
			b.Config().Queue.TransactionQueue = model.GenerateUUIDWithSuffix("queue_abort")
			inspector := asynq.NewInspector(asynq.RedisClientOpt{Addr: b.Config().Redis.Dns})
			t.Cleanup(func() {
				_ = inspector.DeleteQueue(b.Config().Queue.TransactionQueue+"_1", true)
				_ = inspector.Close()
			})
			funding, source := newBalancePair(t, ds)
			recordAppliedTxn(t, b, funding.BalanceID, source.BalanceID, 100)
			var items []*model.Transaction
			var destinations []string
			for i := 0; i < 3; i++ {
				destination, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: "general_ledger_id"})
				require.NoError(t, err)
				destinations = append(destinations, destination.BalanceID)
				items = append(items, &model.Transaction{Source: source.BalanceID, Destination: destination.BalanceID,
					Reference: model.GenerateUUIDWithSuffix("ref"), Amount: 10, Precision: 100, Currency: "USD"})
			}
			if split {
				items[0].Destination = ""
				items[0].Destinations = []model.Distribution{
					{Identifier: destinations[0], Distribution: "50%"},
					{Identifier: destinations[1], Distribution: "50%"},
				}
			}
			for _, item := range items {
				item.Atomic = true
			}
			batchID := model.GenerateUUIDWithSuffix("bulk")
			err := b.queueAtomicBulk(ctx, items, batchID, false)
			require.NoError(t, err)
			failQueuedAtomicBatchOf(t, b, batchID)
			rejected, err := ds.BatchHasRejectedTransaction(ctx, batchID)
			require.NoError(t, err)
			require.True(t, rejected, "the failure must be durable")
			firstID := items[0].TransactionID
			if split {
				firstID = items[0].Destinations[0].TransactionID
			}
			first, err := ds.GetTransaction(ctx, firstID)
			require.NoError(t, err)
			firstChild, err := ds.GetTransactionByRef(ctx, first.Reference+"_q")
			require.NoError(t, err)
			require.Equal(t, StatusRejected, firstChild.Status, "the rejected item is the durable evidence")
			require.Equal(t, first.TransactionID, firstChild.ParentTransaction)
			if split {
				require.NotEqual(t, batchID, first.ParentTransaction, "split lookup must follow batch metadata")
			}
			// A worker and then recovery must both rediscover the failure after
			// losing Redis state, before executing two other accepted payments.
			pending, err := ds.GetPendingAtomicBatchTransactions(ctx, batchID)
			require.NoError(t, err)
			legs := len(items)
			if split {
				legs++
			}
			require.Len(t, pending, legs-1, "only the item with a terminal child is excluded")
			require.NoError(t, b.redis.Del(ctx, atomicBatchFailedKey(batchID)).Err())
			restoreTransactionFlagsFromMetadata(pending[0])
			worked := createQueueCopy(pending[0], pending[0].Reference)
			require.NoError(t, b.WithQueuedAtomicBatch(ctx, worked, func(failed bool) error {
				require.True(t, failed)
				_, err := b.RejectTransaction(ctx, worked, ErrAtomicBatchFailed.Error())
				return err
			}))
			require.NoError(t, b.redis.Del(ctx, atomicBatchFailedKey(batchID)).Err())
			require.NoError(t, NewQueuedTransactionRecoveryProcessor(b).processStuckTransaction(ctx, pending[1]))

			for _, original := range pending {
				child, err := ds.GetTransactionByRef(ctx, original.Reference+"_q")
				require.NoError(t, err)
				require.Equal(t, StatusRejected, child.Status)
			}
			require.Equal(t, "10000", balanceOf(t, ds, source.BalanceID))
			for _, destination := range destinations {
				require.Equal(t, "0", balanceOf(t, ds, destination), "an aborted batch must not move money after marker loss")
			}
			pending, err = ds.GetPendingAtomicBatchTransactions(ctx, batchID)
			require.NoError(t, err)
			require.Empty(t, pending, "all accepted work has terminal children")
		})
	}
}

func TestAtomicAbortKeepsPendingPaymentsRejectedAfterMarkerLoss(t *testing.T) {
	for _, scenario := range []string{"scheduled payment", "queued payment with unrelated child"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := context.Background()
			b, ds := newCoreTestBlnk(t)
			source, destination := newBalancePair(t, ds)
			batchID := model.GenerateUUIDWithSuffix("bulk")
			item := &model.Transaction{
				Source: source.BalanceID, Destination: destination.BalanceID, Reference: model.GenerateUUIDWithSuffix("item"),
				Amount: 10, Precision: 100, Currency: "USD", AllowOverdraft: true, Atomic: true,
			}
			if scenario == "scheduled payment" {
				item.ScheduledFor = time.Now().Add(-time.Minute)
			}
			sibling := item.Clone()
			sibling.Reference, sibling.ScheduledFor = model.GenerateUUIDWithSuffix("sibling"), time.Time{}
			err := b.queueAtomicBulk(ctx, []*model.Transaction{sibling, item}, batchID, false)
			require.NoError(t, err)
			if scenario == "queued payment with unrelated child" {
				// A separate payment can use the same parent and movement with its own reference.
				other := item.Clone()
				other.ParentTransaction, other.TransactionID = item.TransactionID, ""
				other.Reference = model.GenerateUUIDWithSuffix("other")
				other.MetaData, other.Atomic, other.SkipQueue = nil, false, true
				_, err = b.QueueTransaction(ctx, other)
				require.NoError(t, err)
			}
			before := balanceOf(t, ds, source.BalanceID)
			failQueuedAtomicBatchOf(t, b, batchID)
			require.NoError(t, b.redis.Del(ctx, atomicBatchFailedKey(batchID), atomicBatchReportedKey(batchID)).Err())

			original, err := ds.GetTransaction(ctx, item.TransactionID)
			require.NoError(t, err)
			// Simulate delivery after the request returned and Redis lost the marker.
			require.NoError(t, NewQueuedTransactionRecoveryProcessor(b).processStuckTransaction(ctx, original))
			child, err := ds.GetTransactionByRef(ctx, item.Reference+"_q")
			require.NoError(t, err)
			require.Equal(t, StatusRejected, child.Status)
			require.Equal(t, original.TransactionID, child.ParentTransaction)
			require.Equal(t, before, balanceOf(t, ds, source.BalanceID))
			pending, err := ds.GetPendingAtomicBatchTransactions(ctx, batchID)
			require.NoError(t, err)
			require.Empty(t, pending)
		})
	}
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
