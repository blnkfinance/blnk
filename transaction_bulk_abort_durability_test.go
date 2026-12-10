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

func TestBulkEnqueueAbortSurvivesRedisLossForWorkersAndRecovery(t *testing.T) {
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
			items = append(items, &model.Transaction{Source: source.BalanceID, Destination: destinations[0],
				Reference: model.GenerateUUIDWithSuffix("invalid"), Amount: 0, Precision: 100, Currency: "USD"})
			result, err := b.CreateBulkTransactions(ctx, &model.BulkTransactionRequest{Atomic: true, Transactions: items})
			require.Error(t, err)
			require.Equal(t, "failed", result.Status)
			rejected, err := ds.BatchHasRejectedTransaction(ctx, result.BatchID)
			require.NoError(t, err)
			require.True(t, rejected, "enqueue failure must persist evidence before reporting a completed rollback")
			firstID := items[0].TransactionID
			if split {
				firstID = items[0].Destinations[0].TransactionID
			}
			first, err := ds.GetTransaction(ctx, firstID)
			require.NoError(t, err)
			firstChild, err := ds.GetTransactionByRef(ctx, first.Reference+"_q")
			require.NoError(t, err)
			require.Equal(t, StatusRejected, firstChild.Status, "the oldest accepted original supplies the durable abort")
			require.Equal(t, first.TransactionID, firstChild.ParentTransaction)
			if split {
				require.NotEqual(t, result.BatchID, first.ParentTransaction, "split lookup must follow batch metadata")
			}
			// A worker and then recovery must both rediscover the abort after
			// losing Redis state, before executing two other accepted payments.
			for _, recover := range []bool{false, true} {
				pending, err := ds.GetPendingAtomicBatchTransaction(ctx, result.BatchID)
				require.NoError(t, err)
				require.NotNil(t, pending, "terminal children must be excluded while other queued originals remain")
				require.NoError(t, b.redis.Del(ctx, atomicBatchFailedKey(result.BatchID)).Err())
				if recover {
					require.NoError(t, NewQueuedTransactionRecoveryProcessor(b).processStuckTransaction(ctx, pending))
				} else {
					restoreTransactionFlagsFromMetadata(pending)
					copy := createQueueCopy(pending, pending.Reference)
					require.NoError(t, b.WithQueuedAtomicBatch(ctx, copy, func(failed bool) error {
						if failed {
							_, err := b.RejectTransaction(ctx, copy, ErrAtomicBatchFailed.Error())
							return err
						}
						_, err := b.ProcessQueuedTransaction(ctx, copy, false)
						return err
					}))
				}
				child, err := ds.GetTransactionByRef(ctx, pending.Reference+"_q")
				require.NoError(t, err)
				require.Equal(t, StatusRejected, child.Status)
				require.Equal(t, "10000", balanceOf(t, ds, source.BalanceID))
				for _, destination := range destinations {
					require.Equal(t, "0", balanceOf(t, ds, destination), "an aborted batch must not move money after marker loss")
				}
			}
			// Finish any remaining split original and prove the authoritative
			// query returns nil once all accepted work has terminal children.
			for {
				pending, err := ds.GetPendingAtomicBatchTransaction(ctx, result.BatchID)
				require.NoError(t, err)
				if pending == nil {
					break
				}
				require.NoError(t, NewQueuedTransactionRecoveryProcessor(b).processStuckTransaction(ctx, pending))
			}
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
			_, err := b.processBulkTransactions(ctx, []*model.Transaction{item}, batchID, false, false)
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
			_, err = b.rollbackFailedBulkRequest(ctx, batchID, 2, false, true)
			require.NoError(t, err)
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
			pending, err := ds.GetPendingAtomicBatchTransaction(ctx, batchID)
			require.NoError(t, err)
			require.Nil(t, pending)
		})
	}
}
