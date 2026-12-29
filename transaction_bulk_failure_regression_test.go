package blnk

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/database/mocks"
	"github.com/blnkfinance/blnk/model"
	"github.com/hibiken/asynq"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// An async atomic request that is refused writes nothing (the mock would fail on
// a write) and is reported once.
func TestAsyncAtomicBulkRefusalReportsOnce(t *testing.T) {
	ds := new(mocks.MockDataSource)
	b, webhookQueue, _ := setupMetadataQueuesBlnk(t, ds, "http://127.0.0.1:1/webhook")
	ctx := context.Background()
	ds.On("GetBalanceByIDLite", "source").Return(dryRunBalance("source", 100, 0, 0), nil).Once()
	ds.On("GetBalanceByIDLite", "destination").Return(dryRunBalance("destination", 0, 0, 0), nil).Once()

	result, err := b.CreateBulkTransactions(ctx, &model.BulkTransactionRequest{Atomic: true, RunAsync: true, Transactions: []*model.Transaction{
		dryRunTxn("first", "source", "destination", 10, ""), dryRunTxn("invalid", "source", "destination", 0, ""),
	}})
	require.NoError(t, err)
	require.Equal(t, "processing", result.Status)

	inspector := asynq.NewInspector(asynq.RedisClientOpt{Addr: b.Config().Redis.Dns})
	t.Cleanup(func() { _ = inspector.Close() })
	var tasks []*asynq.TaskInfo
	require.Eventually(t, func() bool {
		tasks, err = inspector.ListPendingTasks(webhookQueue)
		return err == nil && len(tasks) > 0
	}, 3*time.Second, 10*time.Millisecond)
	require.Len(t, metadataEvents(t, tasks, "bulk_transaction.failed", "batch_id", result.BatchID), 1)
	ds.AssertExpectations(t)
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
			ds.AssertNotCalled(t, "RecordPosting", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
		})
	}
}
