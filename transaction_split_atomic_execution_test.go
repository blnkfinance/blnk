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

type queuedAtomicSplitFixture struct {
	b            *Blnk
	ds           database.IDataSource
	parent       *model.Transaction
	source       string
	destinations []string
	originals    []*model.Transaction
}

func newQueuedAtomicSplitFixture(t *testing.T, inflight bool) *queuedAtomicSplitFixture {
	t.Helper()
	b, ds := newCoreTestBlnk(t)
	isolateSplitAcceptanceQueue(t, b)
	funding, source := newBalancePair(t, ds)
	recordAppliedTxn(t, b, funding.BalanceID, source.BalanceID, 100)
	fixture := &queuedAtomicSplitFixture{b: b, ds: ds, source: source.BalanceID}
	parent := &model.Transaction{
		Source: source.BalanceID, Amount: 170, Precision: 100, Currency: "USD",
		Reference: model.GenerateUUIDWithSuffix("atomic_split"), Atomic: true, Inflight: inflight,
	}
	for _, amount := range []string{"40", "120", "10"} {
		destination, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: "general_ledger_id"})
		require.NoError(t, err)
		fixture.destinations = append(fixture.destinations, destination.BalanceID)
		parent.Destinations = append(parent.Destinations, model.Distribution{Identifier: destination.BalanceID, Distribution: amount})
	}
	_, err := b.QueueTransaction(context.Background(), parent)
	require.NoError(t, err)
	fixture.parent = parent
	for _, destination := range parent.Destinations {
		original, err := ds.GetTransaction(context.Background(), destination.TransactionID)
		require.NoError(t, err)
		restoreTransactionFlagsFromMetadata(original)
		require.True(t, original.Atomic)
		require.Equal(t, parent.TransactionID, original.MetaData["QUEUED_PARENT_TRANSACTION"])
		fixture.originals = append(fixture.originals, original)
	}
	return fixture
}

// processLeg follows the worker's atomic-group callback: a failed group is
// rejected before posting, and an insufficient-funds error fails the group.
func (fixture *queuedAtomicSplitFixture) processLeg(t *testing.T, index int) bool {
	t.Helper()
	ctx := context.Background()
	original := fixture.originals[index]
	txn := createQueueCopy(original, original.Reference)
	var failed bool
	err := fixture.b.WithQueuedAtomicBatch(ctx, txn, func(batchFailed bool) error {
		failed = batchFailed
		if batchFailed {
			_, err := fixture.b.RejectTransaction(ctx, txn, ErrAtomicBatchFailed.Error())
			return err
		}
		_, err := fixture.b.ProcessQueuedTransaction(ctx, txn, false)
		if err != nil {
			require.ErrorContains(t, err, "insufficient funds")
			_, err = fixture.b.RejectTransaction(ctx, txn, err.Error())
		}
		return err
	})
	require.NoError(t, err)
	return failed
}

func (fixture *queuedAtomicSplitFixture) requireRestoredBalances(t *testing.T) {
	t.Helper()
	source, err := fixture.ds.GetBalanceByIDLite(fixture.source)
	require.NoError(t, err)
	require.Equal(t, "10000", source.Balance.String(), "failed atomic split must restore all posted debits")
	require.Zero(t, source.InflightDebitBalance.Sign(), "failed atomic split must release all holds")
	for _, id := range fixture.destinations {
		destination, err := fixture.ds.GetBalanceByIDLite(id)
		require.NoError(t, err)
		require.Zero(t, destination.Balance.Sign())
		require.Zero(t, destination.InflightCreditBalance.Sign())
	}
}

func TestQueuedAtomicSplitRejectsLaterLegAfterRollback(t *testing.T) {
	for _, inflight := range []bool{false, true} {
		for _, loseMarkers := range []bool{false, true} {
			t.Run(fmt.Sprintf("inflight=%t/redis-loss=%t", inflight, loseMarkers), func(t *testing.T) {
				fixture := newQueuedAtomicSplitFixture(t, inflight)
				ctx := context.Background()
				require.False(t, fixture.processLeg(t, 0))
				require.False(t, fixture.processLeg(t, 1), "this leg discovers the insufficient funds and fails the group")
				fixture.requireRestoredBalances(t)
				if loseMarkers {
					require.NoError(t, fixture.b.redis.Del(ctx,
						atomicBatchFailedKey(fixture.parent.TransactionID),
						atomicBatchReportedKey(fixture.parent.TransactionID)).Err())
				}
				failed := fixture.processLeg(t, 2)
				fixture.requireRestoredBalances(t)
				require.True(t, failed, "later split legs must observe the same failure gate as bulk items")
				require.True(t, fixture.processLeg(t, 2), "replaying a rejected leg must remain harmless")
				fixture.requireRestoredBalances(t)
				marked, err := fixture.b.redis.Exists(ctx, atomicBatchFailedKey(fixture.parent.TransactionID)).Result()
				require.NoError(t, err)
				require.Equal(t, int64(1), marked, "durable rejection restores the group failure after Redis data loss")
				for _, index := range []int{1, 2} {
					children, err := fixture.ds.GetTransactionsByParent(ctx, fixture.originals[index].TransactionID, 10, 0)
					require.NoError(t, err)
					require.Len(t, children, 1, "each rejected original has exactly one terminal child")
					require.Equal(t, StatusRejected, children[0].Status)
				}
				posted, err := fixture.ds.GetTransactionByRef(ctx, fixture.originals[0].Reference+"_q")
				require.NoError(t, err)
				compensation, err := fixture.ds.GetTransactionsByParent(ctx, posted.TransactionID, 10, 0)
				require.NoError(t, err)
				require.Len(t, compensation, 1, "losing markers must not duplicate the completed refund or void")
			})
		}
	}
}

func TestQueuedAtomicSplitWorkerAndRecoveryShareGroupLock(t *testing.T) {
	fixture := newQueuedAtomicSplitFixture(t, false)
	fixture.b.Config().Transaction.LockWaitTimeout = 0
	ctx := context.Background()
	original := fixture.originals[0]
	txn := createQueueCopy(original, original.Reference)
	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	workerErr := make(chan error, 1)
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(func() {
		unblock()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("worker failed to leave the atomic split callback")
		}
	})
	go func() {
		defer close(done)
		workerErr <- fixture.b.WithQueuedAtomicBatch(ctx, txn, func(bool) error {
			close(entered)
			<-release
			_, err := fixture.b.ProcessQueuedTransaction(ctx, txn, false)
			return err
		})
	}()
	select {
	case <-entered:
	case <-done:
		t.Fatalf("worker could not enter its callback: %v", <-workerErr)
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not enter its callback")
	}
	processor := NewQueuedTransactionRecoveryProcessor(fixture.b)
	err := processor.processStuckTransaction(ctx, fixture.originals[2].Clone())
	require.ErrorContains(t, err, "failed to acquire lock for atomic batch", "recovery must not execute beside a worker in the same split")
	processed, err := fixture.ds.QueuedTransactionHasChild(ctx, fixture.originals[2].TransactionID)
	require.NoError(t, err)
	require.False(t, processed)
	fixture.requireRestoredBalances(t)
	unblock()
	<-done
	require.NoError(t, <-workerErr)
	require.NoError(t, processor.processStuckTransaction(ctx, fixture.originals[2].Clone()), "recovery proceeds after the worker releases the group lock")
	require.Equal(t, "5000", balanceOf(t, fixture.ds, fixture.source))
	fixture.processLeg(t, 1)
	fixture.requireRestoredBalances(t)
}
