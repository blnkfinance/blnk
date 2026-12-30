package blnk

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	dbmocks "github.com/blnkfinance/blnk/database/mocks"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestQueueRecoveryFailedAtomicSiblingPersistsTerminalChild(t *testing.T) {
	ctx := context.Background()
	ds := new(dbmocks.MockDataSource)
	b, _, _ := setupMetadataQueuesBlnk(t, ds, "")
	b.Config().Transaction.LockDuration = time.Second
	p := NewQueuedTransactionRecoveryProcessor(b)
	parent := positiveStuckTxn()
	parent.MetaData["atomic"] = true
	parent.MetaData["QUEUED_PARENT_TRANSACTION"] = "bulk_recovery"
	p.processQueuedTransaction = func(context.Context, *model.Transaction, bool) (transactionExecutionResult, error) {
		t.Fatal("a failed atomic batch must never replay another debit")
		return transactionExecutionResult{}, nil
	}
	// Model a completed rollback whose failed marker was lost. The rejected
	// sibling is durable evidence that remaining queued items must terminate.
	require.NoError(t, b.redis.Set(ctx, atomicBatchReportedKey("bulk_recovery"), "reported", time.Hour).Err())
	ds.On("BatchHasRejectedTransaction", mock.Anything, "bulk_recovery").Return(true, nil).Once()
	parent.Status = StatusQueued
	ds.On("GetPendingAtomicBatchTransactions", mock.Anything, "bulk_recovery").Return([]*model.Transaction{parent}, nil)
	var rejected *model.Transaction
	ds.On("TransactionExistsByRef", mock.Anything, "ref_1_q").Return(false, nil).Once()
	ds.On("RecordTransaction", mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { rejected = args.Get(1).(*model.Transaction).Clone() }).
		Return(&model.Transaction{TransactionID: "txn_terminal", Status: StatusRejected}, nil).Once()

	require.NoError(t, p.processStuckTransaction(ctx, parent))
	require.NotNil(t, rejected, "returning success without a terminal child leaves this row stuck forever")
	require.Equal(t, StatusRejected, rejected.Status)
	require.Equal(t, parent.TransactionID, rejected.ParentTransaction)
	require.Equal(t, parent.Reference+"_q", rejected.Reference)
	require.Equal(t, parent.PreciseAmount.String(), rejected.PreciseAmount.String())
	require.Equal(t, ErrAtomicBatchFailed.Error(), rejected.MetaData["blnk_rejection_reason"])
	require.Equal(t, StatusQueued, parent.Status, "the immutable original remains queued")
	marked, err := b.redis.Exists(ctx, atomicBatchFailedKey("bulk_recovery")).Result()
	require.NoError(t, err)
	require.Equal(t, int64(1), marked, "recovery restores the batch failure marker")

	// A repeat finds the terminal reference and performs no second insert or
	// balance write, even though it is given the original queued row again.
	ds.On("TransactionExistsByRef", mock.Anything, "ref_1_q").Return(true, nil).Once()
	ds.On("GetTransactionByRef", mock.Anything, "ref_1_q").Return(*rejected, nil).Once()
	ds.On("GetTransaction", mock.Anything, rejected.TransactionID).Return(rejected, nil).Once()
	ds.On("GetTransaction", mock.Anything, parent.TransactionID).Return(parent, nil).Once()
	require.NoError(t, p.processStuckTransaction(ctx, parent))
	ds.AssertNumberOfCalls(t, "RecordTransaction", 1)
	ds.AssertNotCalled(t, "RecordPosting", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
	ds.AssertNotCalled(t, "UpdateTransactionMetadata", mock.Anything, mock.Anything, mock.Anything)
	ds.AssertNotCalled(t, "GetTransactionsByParent", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
	ds.AssertExpectations(t)
}

func TestQueueRecoveryUnresolvedDuplicateReferenceRemainsRetryable(t *testing.T) {
	ds := new(dbmocks.MockDataSource)
	p := NewQueuedTransactionRecoveryProcessor(&Blnk{datasource: ds})
	parent := positiveStuckTxn()
	parent.MetaData["customer_note"] = "preserve"
	var calls int
	conflict := errors.New("reference has already been used")
	p.processQueuedTransaction = func(ctx context.Context, txn *model.Transaction, hot bool) (transactionExecutionResult, error) {
		calls++
		require.Equal(t, parent.TransactionID, txn.ParentTransaction)
		require.Equal(t, parent.Reference+"_q", txn.Reference)
		return transactionExecutionResult{}, fmt.Errorf("transaction validation failed: %w", conflict)
	}
	ds.On("UpdateTransactionMetadata", mock.Anything, parent.TransactionID, mock.MatchedBy(func(meta map[string]interface{}) bool {
		_, overwritesNote := meta["customer_note"]
		return meta["recovery_status"] == recoveryStatusFailed && meta["recovery_attempts"] == 1 && !overwritesNote
	})).Return(nil).Once()
	require.ErrorIs(t, p.processStuckTransaction(context.Background(), parent), conflict,
		"an occupied reference alone does not prove this queued payment has a terminal child")
	require.Equal(t, 1, calls, "a duplicate result must not cause a second execution attempt")
	require.Equal(t, "preserve", parent.MetaData["customer_note"])
	ds.AssertNotCalled(t, "RecordTransaction", mock.Anything, mock.Anything)
	ds.AssertExpectations(t)
}

func TestQueueRecoveryRetryLimitUsesPersistedJSONAttempts(t *testing.T) {
	for _, attempts := range []interface{}{float64(3), int(3)} {
		t.Run(fmt.Sprintf("%T", attempts), func(t *testing.T) {
			ds := new(dbmocks.MockDataSource)
			p := NewQueuedTransactionRecoveryProcessor(&Blnk{datasource: ds})
			parent := positiveStuckTxn()
			parent.MetaData["recovery_attempts"] = attempts
			p.processQueuedTransaction = func(context.Context, *model.Transaction, bool) (transactionExecutionResult, error) {
				return transactionExecutionResult{}, errors.New("insufficient funds in source balance")
			}
			persistFailure := errors.New("terminal write unavailable")
			ds.On("RecordTransaction", mock.Anything, mock.MatchedBy(func(txn *model.Transaction) bool {
				return txn.Status == StatusRejected && txn.ParentTransaction == parent.TransactionID && txn.MetaData["blnk_rejection_reason"] == "insufficient funds in source balance"
			})).Return((*model.Transaction)(nil), persistFailure).Once()
			require.ErrorIs(t, p.processStuckTransaction(context.Background(), parent), persistFailure)
			ds.AssertNotCalled(t, "UpdateTransactionMetadata", mock.Anything, mock.Anything, mock.Anything)
			ds.AssertExpectations(t)
		})
	}
}

func TestQueueRecoveryAtomicSiblingLookupFailureRemainsRetryable(t *testing.T) {
	ds := new(dbmocks.MockDataSource)
	parent := positiveStuckTxn()
	parent.Atomic = true
	parent.MetaData["QUEUED_PARENT_TRANSACTION"] = "txn_atomic_parent"
	failure := errors.New("sibling read unavailable")
	ds.On("BatchHasRejectedTransaction", mock.Anything, "txn_atomic_parent").Return(false, failure).Once()
	b, _, _ := setupMetadataQueuesBlnk(t, ds, "")
	b.Config().Transaction.LockDuration = time.Minute
	p := NewQueuedTransactionRecoveryProcessor(b)
	p.processQueuedTransaction = func(context.Context, *model.Transaction, bool) (transactionExecutionResult, error) {
		t.Fatal("uncertain atomic state must not execute a debit")
		return transactionExecutionResult{}, nil
	}
	require.ErrorIs(t, p.processStuckTransaction(context.Background(), parent), failure)
	ds.AssertNotCalled(t, "RecordTransaction", mock.Anything, mock.Anything)
	ds.AssertNotCalled(t, "UpdateTransactionMetadata", mock.Anything, mock.Anything, mock.Anything)
	ds.AssertExpectations(t)
}

// Recovery of a split leg waits its turn like the worker does: while another leg
// of the same atomic split is being applied, it posts nothing and tries later.
func TestRecoveryOfAtomicSplitLegTakesTheBatchLock(t *testing.T) {
	ds := new(dbmocks.MockDataSource)
	leg := positiveStuckTxn()
	leg.Atomic = true
	leg.ParentTransaction = "txn_atomic_parent"
	leg.MetaData["QUEUED_PARENT_TRANSACTION"] = "txn_atomic_parent"
	b, _, _ := setupMetadataQueuesBlnk(t, ds, "")
	require.NoError(t, b.redis.Set(context.Background(), atomicBatchLockKey("txn_atomic_parent"), "another leg", time.Minute).Err())
	b.Config().Transaction.LockDuration = time.Minute
	b.Config().Transaction.LockWaitTimeout = 0
	p := NewQueuedTransactionRecoveryProcessor(b)
	p.processQueuedTransaction = func(context.Context, *model.Transaction, bool) (transactionExecutionResult, error) {
		t.Fatal("a leg must not be applied while another holds the batch lock")
		return transactionExecutionResult{}, nil
	}
	require.ErrorContains(t, p.processStuckTransaction(context.Background(), leg), "failed to acquire lock for atomic batch")
	ds.AssertExpectations(t)
}

func TestRecoveryAtomicFailureSurvivesLostRedisMarker(t *testing.T) {
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	bulk := queueLostAtomicBulk(t, b, ds, false, 50, 500)
	// Warm the old cached sibling lookup before the rejection. Recovery must
	// consult the actual execution children, not this stale list of originals.
	_, err := ds.GetTransactionsByParent(ctx, bulk.id, 100, 0)
	require.NoError(t, err)
	_, err = b.RejectTransaction(ctx, bulk.tasks[1], "insufficient funds")
	require.NoError(t, err)
	require.NoError(t, b.redis.Del(ctx, atomicBatchFailedKey(bulk.id)).Err())

	rejected, err := ds.BatchHasRejectedTransaction(ctx, bulk.id)
	require.NoError(t, err)
	require.True(t, rejected, "a rejected execution child is durable batch failure evidence")
	rejected, err = ds.BatchHasRejectedTransaction(ctx, model.GenerateUUIDWithSuffix("bulk"))
	require.NoError(t, err)
	require.False(t, rejected, "another batch's failure must not leak across group boundaries")
	p := NewQueuedTransactionRecoveryProcessor(b)
	for attempt := 0; attempt < 2; attempt++ {
		require.NoError(t, p.processStuckTransaction(ctx, bulk.rows[0]))
		child, err := ds.GetTransactionByRef(ctx, bulk.tasks[0].Reference)
		require.NoError(t, err)
		require.Equal(t, StatusRejected, child.Status)
		require.Equal(t, bulk.rows[0].TransactionID, child.ParentTransaction)
		require.Equal(t, "10000", balanceOf(t, ds, bulk.src), "failure recovery must not debit the funded source")
		require.Equal(t, "0", balanceOf(t, ds, bulk.dsts[0]))
	}
	children, err := ds.GetTransactionsByParent(ctx, bulk.rows[0].TransactionID, 100, 0)
	require.NoError(t, err)
	require.Len(t, children, 1, "recovery retries create exactly one terminal child")
	require.Equal(t, []string{"bulk_transaction.failed"}, bulk.bulkEvents(t))
}

func TestQueueRecoveryDoesNotFailAtomicBatchAfterStaleScan(t *testing.T) {
	ctx := context.Background()
	b, ds := newDryRunFailureBlnk(t)
	parent := dryRunTxn("parent", "source", "destination", 30, StatusQueued)
	parent.MetaData = map[string]interface{}{
		"atomic": true, "QUEUED_PARENT_TRANSACTION": "bulk_stale", "recovery_attempts": float64(3),
	}
	outcome := createQueueCopy(parent, parent.Reference)
	outcome.Status = StatusApplied
	ds.On("GetPendingAtomicBatchTransactions", mock.Anything, "bulk_stale").Return([]*model.Transaction{parent.Clone()}, nil).Once()
	ds.On("BatchHasRejectedTransaction", mock.Anything, "bulk_stale").Return(false, nil).Once()
	ds.On("GetExistingTransactionReferences", mock.Anything, []string{outcome.Reference}).Return(map[string]struct{}{outcome.Reference: {}}, nil).Once()
	ds.On("GetTransactionByRef", mock.Anything, outcome.Reference).Return(*outcome, nil).Once()
	ds.On("GetTransaction", mock.Anything, outcome.TransactionID).Return(outcome, nil).Once()
	ds.On("UpdateTransactionMetadata", mock.Anything, parent.TransactionID, mock.Anything).Return(nil).Maybe()

	err := NewQueuedTransactionRecoveryProcessor(b).processStuckTransaction(ctx, parent)
	require.NoError(t, err)
	marked, err := b.redis.Exists(ctx, atomicBatchFailedKey("bulk_stale")).Result()
	require.NoError(t, err)
	require.Zero(t, marked, "a payment booked after the stuck scan cannot fail and roll back its atomic batch")
	ds.AssertNotCalled(t, "RecordTransaction", mock.Anything, mock.Anything)
}

func TestQueueRecoveryStaleAtomicScanFailsClosedOnUncertainOutcome(t *testing.T) {
	for _, stage := range []string{"reference lookup", "mismatched outcome"} {
		t.Run(stage, func(t *testing.T) {
			ctx := context.Background()
			b, ds := newDryRunFailureBlnk(t)
			parent := dryRunTxn("parent", "source", "destination", 30, StatusQueued)
			parent.MetaData = map[string]interface{}{
				"atomic": true, "QUEUED_PARENT_TRANSACTION": "bulk_stale", "recovery_attempts": float64(3),
			}
			outcome := createQueueCopy(parent, parent.Reference)
			outcome.Status = StatusApplied
			failure := errors.New("reference store unavailable")
			ds.On("GetPendingAtomicBatchTransactions", mock.Anything, "bulk_stale").Return([]*model.Transaction{parent.Clone()}, nil).Once()
			ds.On("BatchHasRejectedTransaction", mock.Anything, "bulk_stale").Return(false, nil).Once()
			if stage == "reference lookup" {
				ds.On("GetExistingTransactionReferences", mock.Anything, []string{outcome.Reference}).Return((map[string]struct{})(nil), failure).Once()
			} else {
				outcome.Destination = "other"
				ds.On("GetExistingTransactionReferences", mock.Anything, []string{outcome.Reference}).Return(map[string]struct{}{outcome.Reference: {}}, nil).Once()
				ds.On("GetTransactionByRef", mock.Anything, outcome.Reference).Return(*outcome, nil).Twice()
				ds.On("GetTransaction", mock.Anything, outcome.TransactionID).Return(outcome, nil).Twice()
				ds.On("GetTransaction", mock.Anything, parent.TransactionID).Return(parent, nil).Once()
			}
			ds.On("UpdateTransactionMetadata", mock.Anything, parent.TransactionID, mock.Anything).Return(nil).Maybe()

			err := NewQueuedTransactionRecoveryProcessor(b).processStuckTransaction(ctx, parent)
			require.Error(t, err)
			if stage == "reference lookup" {
				require.ErrorIs(t, err, failure)
			} else {
				require.ErrorContains(t, err, "does not match")
			}
			marked, err := b.redis.Exists(ctx, atomicBatchFailedKey("bulk_stale")).Result()
			require.NoError(t, err)
			require.Zero(t, marked)
			ds.AssertNotCalled(t, "RecordTransaction", mock.Anything, mock.Anything)
		})
	}
}

func TestQueueRecoveryStaleExhaustedScanKeepsAtomicPayments(t *testing.T) {
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	bulk := queueLostAtomicBulk(t, b, ds, false, 20, 30)
	recovery := NewQueuedTransactionRecoveryProcessor(b)
	stale := bulk.rows[0].Clone()
	stale.MetaData["recovery_attempts"] = float64(3)

	// A worker books the first payment after recovery captured the stale row.
	firstCopy := createQueueCopy(bulk.rows[0], bulk.rows[0].Reference)
	_, err := b.ProcessQueuedTransaction(ctx, firstCopy, false)
	require.NoError(t, err)
	require.Equal(t, "8000", balanceOf(t, ds, bulk.src))

	// Recovery on the stale exhausted row must keep the booked payment and apply the rest.
	require.NoError(t, recovery.processStuckTransaction(ctx, stale))
	marked, err := b.redis.Exists(ctx, atomicBatchFailedKey(bulk.id)).Result()
	require.NoError(t, err)
	require.Zero(t, marked)
	require.Equal(t, "5000", balanceOf(t, ds, bulk.src))
	require.Equal(t, "2000", balanceOf(t, ds, bulk.dsts[0]))
	require.Equal(t, "3000", balanceOf(t, ds, bulk.dsts[1]))
}

func TestQueuedRecoveryIgnoresUnrelatedChildPayment(t *testing.T) {
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	b.Config().Transaction.EnableQueuedChecks = true
	funding, source := newBalancePair(t, ds)
	_, destination := newBalancePair(t, ds)
	recordAppliedTxn(t, b, funding.BalanceID, source.BalanceID, 100)
	original, err := b.QueueTransaction(ctx, &model.Transaction{
		Source: source.BalanceID, Destination: destination.BalanceID,
		Reference: model.GenerateUUIDWithSuffix("pending"), Amount: 40, Precision: 100, Currency: "USD",
	})
	require.NoError(t, err)
	otherSource, otherDestination := newBalancePair(t, ds)
	_, err = b.QueueTransaction(ctx, &model.Transaction{
		ParentTransaction: original.TransactionID, Source: otherSource.BalanceID, Destination: otherDestination.BalanceID,
		Reference: model.GenerateUUIDWithSuffix("related"), Amount: 1, Precision: 100, Currency: "USD",
		AllowOverdraft: true, SkipQueue: true,
	})
	require.NoError(t, err)
	hasChild, err := ds.QueuedTransactionHasChild(ctx, original.TransactionID)
	require.NoError(t, err)
	require.False(t, hasChild, "an unrelated payment does not execute this queued transfer")
	balance, err := ds.GetBalanceByID(source.BalanceID, nil, true)
	require.NoError(t, err)
	require.Equal(t, "4000", balance.QueuedDebitBalance.String())
	stuck, err := ds.GetStuckQueuedTransactions(ctx, -time.Hour, nil, 1000)
	require.NoError(t, err)
	var found bool
	for _, txn := range stuck {
		found = found || txn.TransactionID == original.TransactionID
	}
	require.True(t, found, "unrelated children must not hide an accepted payment from recovery")
	require.NoError(t, NewQueuedTransactionRecoveryProcessor(b).processStuckTransaction(ctx, original))
	require.Equal(t, "6000", balanceOf(t, ds, source.BalanceID))
	require.Equal(t, "4000", balanceOf(t, ds, destination.BalanceID))
}

func TestQueuedCollisionRejectionIgnoresUnrelatedChild(t *testing.T) {
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	b.Config().Transaction.EnableQueuedChecks = true
	funding, source := newBalancePair(t, ds)
	_, destination := newBalancePair(t, ds)
	recordAppliedTxn(t, b, funding.BalanceID, source.BalanceID, 100)
	pending, err := b.QueueTransaction(ctx, &model.Transaction{
		Source: source.BalanceID, Destination: destination.BalanceID,
		Reference: model.GenerateUUIDWithSuffix("occupied"), Amount: 40, Precision: 100, Currency: "USD",
	})
	require.NoError(t, err)
	otherSource, otherDestination := newBalancePair(t, ds)
	_, err = b.QueueTransaction(ctx, &model.Transaction{
		ParentTransaction: pending.TransactionID, Source: otherSource.BalanceID, Destination: otherDestination.BalanceID,
		Reference: model.GenerateUUIDWithSuffix("related"), Amount: 1, Precision: 100, Currency: "USD",
		AllowOverdraft: true, SkipQueue: true,
	})
	require.NoError(t, err)
	_, err = b.QueueTransaction(ctx, &model.Transaction{
		Source: otherSource.BalanceID, Destination: otherDestination.BalanceID,
		Reference: pending.Reference + "_q", Amount: 1, Precision: 100, Currency: "USD",
		AllowOverdraft: true, SkipQueue: true,
	})
	require.NoError(t, err)
	processor := NewQueuedTransactionRecoveryProcessor(b)
	require.NoError(t, processor.processStuckTransaction(ctx, pending.Clone()))
	require.NoError(t, processor.processStuckTransaction(ctx, pending.Clone()))
	hasChild, err := ds.QueuedTransactionHasChild(ctx, pending.TransactionID)
	require.NoError(t, err)
	require.True(t, hasChild)
	snapshot, err := ds.GetBalanceByID(source.BalanceID, nil, true)
	require.NoError(t, err)
	require.Equal(t, "10000", snapshot.Balance.String())
	require.Zero(t, snapshot.QueuedDebitBalance.Sign())
}
