package blnk

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/database/mocks"
	redlock "github.com/blnkfinance/blnk/internal/lock"
	"github.com/blnkfinance/blnk/model"
	"github.com/hibiken/asynq"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestBulkEnqueueFailurePreventsQueuedSiblingLanding(t *testing.T) {
	ds := new(mocks.MockDataSource)
	b, _, _ := setupMetadataQueuesBlnk(t, ds, "")
	b.Config().Transaction.LockDuration = time.Second
	b.Config().Transaction.BatchSize = 2
	ctx := context.Background()
	first := dryRunTxn("first", "source", "destination", 10, "")
	invalid := dryRunTxn("invalid", "source", "destination", 0, "")
	// Twice each: once in the atomic bulk currency check added by #489,
	// and once when the accepted item is prepared for the queue.
	ds.On("GetBalanceByIDLite", "source").Return(dryRunBalance("source", 100, 0, 0), nil).Twice()
	ds.On("GetBalanceByIDLite", "destination").Return(dryRunBalance("destination", 0, 0, 0), nil).Twice()
	persisted := new(model.Transaction)
	ds.On("RecordTransaction", mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { *persisted = *args.Get(1).(*model.Transaction).Clone() }).
		Return(persisted, nil).Once()
	// Once before the batch lock, which records the rejection, and once
	// under it, which finds that rejection.
	ds.On("BatchHasRejectedTransaction", mock.Anything, mock.Anything).Return(false, nil).Once()
	ds.On("BatchHasRejectedTransaction", mock.Anything, mock.Anything).Return(true, nil).Once()
	ds.On("GetPendingAtomicBatchTransaction", mock.Anything, mock.Anything).Return(persisted, nil).Once()
	ds.On("TransactionExistsByRef", mock.Anything, "first-ref_q").Return(false, nil).Once()
	ds.On("RecordTransaction", mock.Anything, mock.MatchedBy(func(txn *model.Transaction) bool {
		return txn.Status == StatusRejected && txn.ParentTransaction == "first" && txn.Reference == "first-ref_q"
	})).Return(&model.Transaction{Status: StatusRejected}, nil).Once()
	ds.On("GetRefundableTransactionsByParentID", mock.Anything, mock.Anything, 2, int64(0)).Return([]*model.Transaction{}, nil).Once()

	result, err := b.CreateBulkTransactions(ctx, &model.BulkTransactionRequest{Atomic: true, Transactions: []*model.Transaction{first, invalid}})
	require.Error(t, err)
	require.Equal(t, "failed", result.Status)
	require.Equal(t, result.BatchID, persisted.MetaData["QUEUED_PARENT_TRANSACTION"])
	require.Equal(t, StatusQueued, persisted.Status, "the earlier item was accepted before the later validation failure")
	var failed bool
	require.NoError(t, b.WithQueuedAtomicBatch(ctx, persisted, func(batchFailed bool) error {
		failed = batchFailed
		return nil
	}))
	require.True(t, failed, "a worker must reject accepted siblings after the atomic request fails")
	ds.AssertExpectations(t)
}

func TestAsyncBulkEnqueueFailureReportsOnceAndStopsQueuedSiblings(t *testing.T) {
	for _, inflight := range []bool{false, true} {
		t.Run(fmt.Sprintf("inflight=%t", inflight), func(t *testing.T) {
			ds := new(mocks.MockDataSource)
			b, webhookQueue, _ := setupMetadataQueuesBlnk(t, ds, "http://127.0.0.1:1/webhook")
			b.Config().Transaction.LockDuration = time.Second
			b.Config().Transaction.LockWaitTimeout = 2 * time.Second
			b.Config().Transaction.BatchSize = 2
			ctx := context.Background()
			first := dryRunTxn("first", "source", "destination", 10, "")
			invalid := dryRunTxn("invalid", "source", "destination", 0, "")
			// Twice each: once in the atomic bulk currency check added by #489,
			// and once when the accepted item is prepared for the queue.
			ds.On("GetBalanceByIDLite", "source").Return(dryRunBalance("source", 100, 0, 0), nil).Twice()
			ds.On("GetBalanceByIDLite", "destination").Return(dryRunBalance("destination", 0, 0, 0), nil).Twice()
			persisted := new(model.Transaction)
			ds.On("RecordTransaction", mock.Anything, mock.Anything).
				Run(func(args mock.Arguments) { *persisted = *args.Get(1).(*model.Transaction).Clone() }).
				Return(persisted, nil).Once()
			// The first abort checks before the batch lock, which records the
			// rejection, and under it; the retry below checks twice more.
			ds.On("BatchHasRejectedTransaction", mock.Anything, mock.Anything).Return(false, nil).Once()
			ds.On("BatchHasRejectedTransaction", mock.Anything, mock.Anything).Return(true, nil).Times(3)
			ds.On("GetPendingAtomicBatchTransaction", mock.Anything, mock.Anything).Return(persisted, nil).Once()
			ds.On("TransactionExistsByRef", mock.Anything, "first-ref_q").Return(false, nil).Once()
			ds.On("RecordTransaction", mock.Anything, mock.MatchedBy(func(txn *model.Transaction) bool {
				return txn.Status == StatusRejected && txn.ParentTransaction == "first" && txn.Reference == "first-ref_q"
			})).Return(&model.Transaction{Status: StatusRejected}, nil).Once()
			rollbackSeen := make(chan struct{})
			if inflight {
				// A failed queued batch must not try to void this unbooked item.
				ds.On("GetInflightTransactionsByParentID", mock.Anything, mock.Anything, inflightSnapshotLimit, int64(0)).
					Run(func(mock.Arguments) { close(rollbackSeen) }).Return([]*model.Transaction{persisted}, nil).Once()
			} else {
				ds.On("GetRefundableTransactionsByParentID", mock.Anything, mock.Anything, 2, int64(0)).
					Run(func(mock.Arguments) { close(rollbackSeen) }).Return([]*model.Transaction{}, nil).Once()
			}
			result, err := b.CreateBulkTransactions(ctx, &model.BulkTransactionRequest{Atomic: true, Inflight: inflight, RunAsync: true, Transactions: []*model.Transaction{first, invalid}})
			require.NoError(t, err)
			require.Equal(t, "processing", result.Status)
			select {
			case <-rollbackSeen:
			case <-time.After(3 * time.Second):
				t.Fatal("async failure did not start rollback")
			}
			inspector := asynq.NewInspector(asynq.RedisClientOpt{Addr: b.Config().Redis.Dns})
			t.Cleanup(func() { _ = inspector.Close() })
			require.Eventually(t, func() bool {
				tasks, err := inspector.ListPendingTasks(webhookQueue)
				return err == nil && len(tasks) == 1
			}, 3*time.Second, 10*time.Millisecond)
			// Join the handler's batch lock before simulating a worker/retry.
			require.NoError(t, b.WithQueuedAtomicBatch(ctx, persisted, func(failed bool) error {
				require.True(t, failed, "an async enqueue failure must stop every waiting sibling")
				return b.failQueuedAtomicBatch(ctx, ErrAtomicBatchFailed, result.BatchID, inflight)
			}))
			b.handleAsyncBulkTransactionFailure(ctx, errors.New("repeated enqueue failure"), result.BatchID, true, inflight, true)
			tasks, err := inspector.ListPendingTasks(webhookQueue)
			require.NoError(t, err)
			require.Len(t, tasks, 1, "the enqueue failure and its rejected siblings share one failure report")
			require.Len(t, metadataEvents(t, tasks, "bulk_transaction.failed", "batch_id", result.BatchID), 1)
			ds.AssertNotCalled(t, "GetTransaction", mock.Anything, mock.Anything)
			ds.AssertExpectations(t)
		})
	}
}

func TestBulkRollbackWaitsForActiveWorkerAfterCallerCancellation(t *testing.T) {
	b, ds := newDryRunFailureBlnk(t)
	// Ordinary workers use fail-fast locks; compensation must still wait.
	b.Config().Transaction.LockWaitTimeout = 0
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	const batchID = "bulk_canceled"
	workerLock := redlock.NewLocker(b.redis, atomicBatchLockKey(batchID), "active-worker")
	require.NoError(t, workerLock.Lock(context.Background(), 5*time.Second))
	var unlockOnce sync.Once
	unlock := func() { unlockOnce.Do(func() { require.NoError(t, workerLock.Unlock(context.Background())) }) }
	t.Cleanup(unlock)
	rollbackStarted := make(chan struct{})
	// The evidence is looked up before the batch lock and again under it.
	ds.On("BatchHasRejectedTransaction", mock.Anything, batchID).Return(false, nil).Twice()
	ds.On("GetPendingAtomicBatchTransaction", mock.Anything, batchID).Return((*model.Transaction)(nil), nil).Twice()
	ds.On("GetRefundableTransactionsByParentID", mock.Anything, batchID, 2, int64(0)).
		Run(func(args mock.Arguments) {
			rollbackCtx := args.Get(0).(context.Context)
			require.NoError(t, rollbackCtx.Err(), "caller cancellation must not cancel compensation")
			deadline, ok := rollbackCtx.Deadline()
			require.True(t, ok)
			require.WithinDuration(t, time.Now(), deadline, 31*time.Second)
			close(rollbackStarted)
		}).Return([]*model.Transaction{}, nil).Once()
	done := make(chan error, 1)
	go func() {
		_, err := b.rollbackFailedBulkRequest(ctx, batchID, 0, false, true)
		done <- err
	}()
	require.Eventually(t, func() bool {
		failed, err := b.redis.Exists(context.Background(), atomicBatchFailedKey(batchID)).Result()
		return err == nil && failed == 1
	}, time.Second, 5*time.Millisecond, "stop new workers before waiting on the active worker")
	select {
	case <-rollbackStarted:
		t.Fatal("rollback ran while a worker could still apply funds")
	default:
	}
	unlock()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("rollback did not resume after the active worker exited")
	}
	require.ErrorIs(t, ctx.Err(), context.Canceled)
}

func TestBulkRefundCollectsAllPagesBeforeAnyReversal(t *testing.T) {
	for _, failSecondPage := range []bool{false, true} {
		t.Run(fmt.Sprintf("page-error=%t", failSecondPage), func(t *testing.T) {
			b, ds := newDryRunFailureBlnk(t)
			one := dryRunTxn("one", "source", "destination", 10, StatusApplied)
			two := dryRunTxn("two", "source", "destination", 20, StatusApplied)
			three := dryRunTxn("three", "source", "destination", 30, StatusApplied)
			pageFailure := errors.New("second page unavailable")
			refundFailure := errors.New("refund lookup unavailable")
			firstPage := ds.On("GetRefundableTransactionsByParentID", mock.Anything, "bulk_test", 2, int64(0)).Return([]*model.Transaction{one, two}, nil).Once()
			if failSecondPage {
				ds.On("GetRefundableTransactionsByParentID", mock.Anything, "bulk_test", 2, int64(2)).Return([]*model.Transaction(nil), pageFailure).NotBefore(firstPage).Once()
				count, err := b.refundBatchTransactions(context.Background(), "bulk_test")
				require.Zero(t, count)
				require.ErrorIs(t, err, pageFailure)
				ds.AssertNotCalled(t, "GetTransaction", mock.Anything, mock.Anything)
				return
			}
			lastPage := ds.On("GetRefundableTransactionsByParentID", mock.Anything, "bulk_test", 2, int64(2)).Return([]*model.Transaction{three}, nil).NotBefore(firstPage).Once()
			// Already refunded legs count as completed; a failed middle leg must
			// not prevent later legs from being examined on the same pass.
			for _, txn := range []*model.Transaction{one, three} {
				ds.On("GetTransaction", mock.Anything, txn.TransactionID).Return(txn, nil).NotBefore(lastPage).Once()
				ds.On("IsTransactionRefunded", mock.Anything, txn).Return(true, nil).Once()
			}
			ds.On("GetTransaction", mock.Anything, "two").Return((*model.Transaction)(nil), refundFailure).NotBefore(lastPage).Once()
			count, err := b.refundBatchTransactions(context.Background(), "bulk_test")
			require.Equal(t, 2, count)
			require.ErrorIs(t, err, refundFailure)
			ds.AssertNotCalled(t, "RecordTransaction", mock.Anything, mock.Anything)
			ds.AssertNotCalled(t, "RecordTransactionWithBalancesAndOutbox", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
		})
	}
}

func TestBulkAbortEvidenceFailureStopsCompensation(t *testing.T) {
	for _, stage := range []string{"state read", "pending read", "reference read", "occupied reference", "concurrent duplicate", "rejection write"} {
		t.Run(stage, func(t *testing.T) {
			b, ds := newDryRunFailureBlnk(t)
			const batchID = "bulk_abort_failure"
			failure := errors.New("injected " + stage)
			original := dryRunTxn("queued", "source", "destination", 10, StatusQueued)
			// Each read fails both before the batch lock and under it.
			switch stage {
			case "state read":
				ds.On("BatchHasRejectedTransaction", mock.Anything, batchID).Return(false, failure).Twice()
			default:
				ds.On("BatchHasRejectedTransaction", mock.Anything, batchID).Return(false, nil).Twice()
				if stage == "pending read" {
					ds.On("GetPendingAtomicBatchTransaction", mock.Anything, batchID).Return((*model.Transaction)(nil), failure).Twice()
				} else {
					ds.On("GetPendingAtomicBatchTransaction", mock.Anything, batchID).Return(original, nil).Twice()
					switch stage {
					case "reference read":
						ds.On("TransactionExistsByRef", mock.Anything, "queued-ref_q").Return(false, failure).Twice()
					case "occupied reference", "concurrent duplicate":
						ds.On("TransactionExistsByRef", mock.Anything, "queued-ref_q").Return(stage == "occupied reference", nil).Twice()
						if stage == "concurrent duplicate" {
							ds.On("RecordTransaction", mock.Anything, mock.Anything).Return((*model.Transaction)(nil), errors.New("reference queued-ref_q has already been used")).Twice()
						}
						ds.On("BatchHasRejectedTransaction", mock.Anything, batchID).Return(false, nil).Twice()
						ds.On("RecordQueuedReferenceConflictRejection", mock.Anything, mock.Anything).Return((*model.Transaction)(nil), false, failure).Twice()
					case "rejection write":
						ds.On("TransactionExistsByRef", mock.Anything, "queued-ref_q").Return(false, nil).Twice()
						ds.On("RecordTransaction", mock.Anything, mock.MatchedBy(func(txn *model.Transaction) bool {
							return txn.Status == StatusRejected && txn.ParentTransaction == original.TransactionID &&
								txn.MetaData["QUEUED_PARENT_TRANSACTION"] == batchID && txn.PreciseAmount.Cmp(original.PreciseAmount) == 0
						})).Return((*model.Transaction)(nil), failure).Twice()
					}
				}
			}
			count, err := b.rollbackFailedBulkRequest(context.Background(), batchID, 0, false, true)
			require.Zero(t, count)
			require.ErrorIs(t, err, failure)
			ds.AssertNotCalled(t, "GetRefundableTransactionsByParentID", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
			require.Equal(t, StatusQueued, original.Status, "failed evidence persistence must leave the accepted original immutable")
			marked, err := b.redis.Exists(context.Background(), atomicBatchFailedKey(batchID)).Result()
			require.NoError(t, err)
			require.Equal(t, int64(1), marked, "remaining workers must remain stopped while persistence is retried")
		})
	}
}
