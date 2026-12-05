package blnk

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

func occupyQueuedExecutionReference(t *testing.T, b *Blnk, ds database.IDataSource, original *model.Transaction) *model.Transaction {
	t.Helper()
	source, destination := newBalancePair(t, ds)
	unrelated, err := b.QueueTransaction(context.Background(), &model.Transaction{
		Source: source.BalanceID, Destination: destination.BalanceID,
		Reference: original.Reference + "_q", Amount: 1, Precision: 100, Currency: "USD",
		SkipQueue: true, AllowOverdraft: true,
	})
	require.NoError(t, err, "execution references are also valid caller-supplied references")
	require.Equal(t, StatusApplied, unrelated.Status)
	return unrelated
}

func requireQueuedCollisionRejection(t *testing.T, ds database.IDataSource, original, unrelated *model.Transaction) *model.Transaction {
	t.Helper()
	ctx := context.Background()
	var childID string
	var count int
	err := ds.(*database.Datasource).Conn.QueryRowContext(ctx,
		"SELECT COUNT(*), COALESCE(MIN(transaction_id), '') FROM blnk.transactions WHERE parent_transaction = $1", original.TransactionID).
		Scan(&count, &childID)
	require.NoError(t, err)
	require.Equal(t, 1, count, "read fresh children so cached parent lists cannot hide duplicate rejections")
	child, err := ds.GetTransaction(ctx, childID)
	require.NoError(t, err)
	require.Equal(t, StatusRejected, child.Status)
	require.Equal(t, original.Source, child.Source)
	require.Equal(t, original.Destination, child.Destination)
	require.Equal(t, original.PreciseAmount.String(), child.PreciseAmount.String())
	require.NotEqual(t, unrelated.TransactionID, child.TransactionID)
	require.NotEqual(t, unrelated.Reference, child.Reference, "the rejection needs its own durable reference")
	stored, err := ds.GetTransaction(ctx, unrelated.TransactionID)
	require.NoError(t, err)
	require.Equal(t, StatusApplied, stored.Status)
	require.Equal(t, unrelated.ParentTransaction, stored.ParentTransaction)
	require.Equal(t, "-100", balanceOf(t, ds, unrelated.Source))
	require.Equal(t, "100", balanceOf(t, ds, unrelated.Destination))
	return child
}

func TestQueueRecoveryReferenceCollisionPersistsOwnRejection(t *testing.T) {
	for _, coalescing := range []bool{false, true} {
		t.Run(fmt.Sprintf("coalescing=%t", coalescing), func(t *testing.T) {
			ctx := context.Background()
			b, ds := newCoreTestBlnk(t)
			isolateSplitAcceptanceQueue(t, b)
			funding, source := newBalancePair(t, ds)
			_, destination := newBalancePair(t, ds)
			recordAppliedTxn(t, b, funding.BalanceID, source.BalanceID, 100)
			b.Config().Transaction.EnableCoalescing = coalescing
			b.Config().Transaction.EnableQueuedChecks = true
			queue := func(amount float64) *model.Transaction {
				txn, err := b.QueueTransaction(ctx, &model.Transaction{
					Source: source.BalanceID, Destination: destination.BalanceID,
					Reference: model.GenerateUUIDWithSuffix("reference_collision"), Amount: amount, Precision: 100, Currency: "USD",
				})
				require.NoError(t, err)
				return txn
			}
			original := queue(40)
			sibling := queue(20)
			unrelated := occupyQueuedExecutionReference(t, b, ds, original)
			processor := NewQueuedTransactionRecoveryProcessor(b)
			require.NoError(t, processor.processStuckTransaction(ctx, original.Clone()))
			rejected := requireQueuedCollisionRejection(t, ds, original, unrelated)
			require.Equal(t, "10000", balanceOf(t, ds, source.BalanceID))
			require.Equal(t, "0", balanceOf(t, ds, destination.BalanceID))
			reserved, err := ds.GetBalanceByID(source.BalanceID, nil, true)
			require.NoError(t, err)
			require.Equal(t, "2000", reserved.QueuedDebitBalance.String(), "only the unrelated queued sibling remains reserved")

			require.NoError(t, processor.processStuckTransaction(ctx, original.Clone()), "replaying the collision must retain its terminal rejection")
			require.Equal(t, rejected.TransactionID, requireQueuedCollisionRejection(t, ds, original, unrelated).TransactionID)
			require.NoError(t, processor.processStuckTransaction(ctx, sibling.Clone()), "a non-atomic sibling must still execute normally")
			require.Equal(t, "8000", balanceOf(t, ds, source.BalanceID))
			require.Equal(t, "2000", balanceOf(t, ds, destination.BalanceID))
		})
	}
}

func TestQueuedAtomicReferenceCollisionRollsBackAndRemainsFailed(t *testing.T) {
	for _, inflight := range []bool{false, true} {
		for _, directRejection := range []bool{false, true} {
			t.Run(fmt.Sprintf("inflight=%t/direct_rejection=%t", inflight, directRejection), func(t *testing.T) {
				ctx := context.Background()
				fixture := newQueuedAtomicSplitFixture(t, inflight)
				require.False(t, fixture.processLeg(t, 0))
				original := fixture.originals[1]
				unrelated := occupyQueuedExecutionReference(t, fixture.b, fixture.ds, original)
				processor := NewQueuedTransactionRecoveryProcessor(fixture.b)
				if directRejection {
					txn := createQueueCopy(original, original.Reference)
					require.NoError(t, fixture.b.WithQueuedAtomicBatch(ctx, txn, func(bool) error {
						_, err := fixture.b.RejectTransaction(ctx, txn, "retry limit reached")
						return err
					}))
				} else {
					require.NoError(t, processor.processStuckTransaction(ctx, original.Clone()))
				}
				requireQueuedCollisionRejection(t, fixture.ds, original, unrelated)
				fixture.requireRestoredBalances(t)
				require.NoError(t, fixture.b.redis.Del(ctx,
					atomicBatchFailedKey(fixture.parent.TransactionID), atomicBatchReportedKey(fixture.parent.TransactionID)).Err())
				require.NoError(t, processor.processStuckTransaction(ctx, fixture.originals[2].Clone()), "durable rejection must survive lost Redis batch markers")
				fixture.requireRestoredBalances(t)
				children, err := fixture.ds.GetTransactionsByParent(ctx, fixture.originals[2].TransactionID, 10, 0)
				require.NoError(t, err)
				require.Len(t, children, 1)
				require.Equal(t, StatusRejected, children[0].Status)
			})
		}
	}
}

func TestQueuedReferenceCollisionConcurrentDeliveriesCreateOneRejection(t *testing.T) {
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	isolateSplitAcceptanceQueue(t, b)
	b.Config().Transaction.LockWaitTimeout = 5 * time.Second
	source, destination := newBalancePair(t, ds)
	original, err := b.QueueTransaction(ctx, &model.Transaction{
		Source: source.BalanceID, Destination: destination.BalanceID,
		Reference: model.GenerateUUIDWithSuffix("concurrent_collision"), Amount: 40, Precision: 100, Currency: "USD",
	})
	require.NoError(t, err)
	unrelated := occupyQueuedExecutionReference(t, b, ds, original)
	processor := NewQueuedTransactionRecoveryProcessor(b)
	start := make(chan struct{})
	errors := make(chan error, 8)
	var workers sync.WaitGroup
	for i := 0; i < cap(errors); i++ {
		workers.Add(1)
		go func(recovery bool) {
			defer workers.Done()
			<-start
			if recovery {
				errors <- processor.processStuckTransaction(ctx, original.Clone())
				return
			}
			_, err := b.ProcessQueuedTransaction(ctx, createQueueCopy(original, original.Reference), false)
			errors <- err
		}(i%2 == 0)
	}
	close(start)
	workers.Wait()
	close(errors)
	for err := range errors {
		require.NoError(t, err)
	}
	requireQueuedCollisionRejection(t, ds, original, unrelated)
	require.Equal(t, "0", balanceOf(t, ds, source.BalanceID))
	require.Equal(t, "0", balanceOf(t, ds, destination.BalanceID))
}
