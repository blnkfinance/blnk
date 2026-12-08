package blnk

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

func TestRecoveryRejectsUnrelatedExecutionReference(t *testing.T) {
	for _, coalescing := range []bool{false, true} {
		t.Run(fmt.Sprint(coalescing), func(t *testing.T) {
			ctx := context.Background()
			b, ds := newCoreTestBlnk(t)
			b.Config().Queue.TransactionQueue = model.GenerateUUIDWithSuffix("collision")
			b.Config().Transaction.EnableCoalescing = coalescing
			b.Config().Transaction.EnableQueuedChecks = true
			funding, source := newBalancePair(t, ds)
			_, dest := newBalancePair(t, ds)
			recordAppliedTxn(t, b, funding.BalanceID, source.BalanceID, 100)
			queue := func(amount float64) *model.Transaction {
				txn, err := b.QueueTransaction(ctx, &model.Transaction{Source: source.BalanceID, Destination: dest.BalanceID, Reference: model.GenerateUUIDWithSuffix("collision"), Amount: amount, Precision: 100, Currency: "USD"})
				require.NoError(t, err)
				return txn
			}
			original, sibling := queue(40), queue(20)
			otherSource, otherDest := newBalancePair(t, ds)
			occupant, err := b.QueueTransaction(ctx, &model.Transaction{Source: otherSource.BalanceID, Destination: otherDest.BalanceID, Reference: original.Reference + "_q", Amount: 1, Precision: 100, Currency: "USD", SkipQueue: true, AllowOverdraft: true})
			require.NoError(t, err)
			recovery := NewQueuedTransactionRecoveryProcessor(b)
			require.NoError(t, recovery.processStuckTransaction(ctx, original.Clone()))
			var count int
			var childID string
			err = ds.(*database.Datasource).Conn.QueryRowContext(ctx, "SELECT count(*), coalesce(min(transaction_id), '') FROM blnk.transactions WHERE parent_transaction = $1", original.TransactionID).Scan(&count, &childID)
			require.NoError(t, err)
			require.Equal(t, 1, count, "the unrelated occupant cannot count as this payment's terminal outcome")
			child, err := ds.GetTransaction(ctx, childID)
			require.NoError(t, err)
			require.Equal(t, StatusRejected, child.Status)
			require.NotEqual(t, occupant.Reference, child.Reference)
			snapshot, err := ds.GetBalanceByID(source.BalanceID, nil, true)
			require.NoError(t, err)
			require.Equal(t, "2000", snapshot.QueuedDebitBalance.String())
			require.NoError(t, recovery.processStuckTransaction(ctx, original.Clone()))
			require.NoError(t, recovery.processStuckTransaction(ctx, sibling.Clone()))
			require.Equal(t, "8000", balanceOf(t, ds, source.BalanceID))
		})
	}
}

func TestAtomicRecoveryCollisionFailsAndRollsBackBatch(t *testing.T) {
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	b.Config().Transaction.EnableQueuedChecks = true
	bulk := queueLostAtomicBulk(t, b, ds, false, 20, 30, 10)
	recovery := NewQueuedTransactionRecoveryProcessor(b)
	require.NoError(t, recovery.processStuckTransaction(ctx, bulk.rows[0]))
	require.Equal(t, "8000", balanceOf(t, ds, bulk.src))
	collision := bulk.rows[1]
	source, dest := newBalancePair(t, ds)
	_, err := b.QueueTransaction(ctx, &model.Transaction{Source: source.BalanceID, Destination: dest.BalanceID, Currency: "USD", Precision: 100, Amount: 1, Reference: collision.Reference + "_q", SkipQueue: true, AllowOverdraft: true})
	require.NoError(t, err)
	require.NoError(t, recovery.processStuckTransaction(ctx, collision.Clone()))
	require.Equal(t, "10000", balanceOf(t, ds, bulk.src))
	var count int
	var id string
	require.NoError(t, ds.(*database.Datasource).Conn.QueryRowContext(ctx, "SELECT count(*),coalesce(min(transaction_id),'') FROM blnk.transactions WHERE parent_transaction=$1", collision.TransactionID).Scan(&count, &id))
	require.Equal(t, 1, count)
	child, err := ds.GetTransaction(ctx, id)
	require.NoError(t, err)
	require.Equal(t, StatusRejected, child.Status)
	require.NoError(t, b.redis.Del(ctx, atomicBatchFailedKey(bulk.id), atomicBatchReportedKey(bulk.id)).Err())
	require.NoError(t, recovery.processStuckTransaction(ctx, bulk.rows[2]))
	require.Equal(t, "10000", balanceOf(t, ds, bulk.src))
}

func TestConcurrentReferenceCollisionRecordsOneRejection(t *testing.T) {
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	b.Config().Queue.TransactionQueue = model.GenerateUUIDWithSuffix("collision_concurrent")
	source, destination := newBalancePair(t, ds)
	original, err := b.QueueTransaction(ctx, &model.Transaction{
		Source: source.BalanceID, Destination: destination.BalanceID,
		Reference: model.GenerateUUIDWithSuffix("concurrent"), Amount: 10, Precision: 100, Currency: "USD",
	})
	require.NoError(t, err)
	otherSource, otherDestination := newBalancePair(t, ds)
	_, err = b.QueueTransaction(ctx, &model.Transaction{
		Source: otherSource.BalanceID, Destination: otherDestination.BalanceID,
		Reference: original.Reference + "_q", Amount: 1, Precision: 100, Currency: "USD",
		SkipQueue: true, AllowOverdraft: true,
	})
	require.NoError(t, err)

	results := make(chan error, 2)
	var ready sync.WaitGroup
	ready.Add(2)
	start := make(chan struct{})
	for i := 0; i < 2; i++ {
		go func() {
			ready.Done()
			<-start
			_, err := b.ProcessQueuedTransaction(ctx, createQueueCopy(original, original.Reference), false)
			results <- err
		}()
	}
	ready.Wait()
	close(start)
	var retryNeeded bool
	for i := 0; i < 2; i++ {
		err := <-results
		if err != nil {
			require.ErrorContains(t, err, "failed to acquire lock")
			retryNeeded = true
		}
	}
	if retryNeeded {
		_, err = b.ProcessQueuedTransaction(ctx, createQueueCopy(original, original.Reference), false)
		require.NoError(t, err)
	}
	var count int
	var status string
	err = ds.(*database.Datasource).Conn.QueryRowContext(ctx,
		"SELECT count(*),coalesce(min(status),'') FROM blnk.transactions WHERE parent_transaction=$1", original.TransactionID).
		Scan(&count, &status)
	require.NoError(t, err)
	require.Equal(t, 1, count)
	require.Equal(t, StatusRejected, status)
}
