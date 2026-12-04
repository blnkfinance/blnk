package blnk

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/database/mocks"
	"github.com/blnkfinance/blnk/internal/apierror"
	"github.com/blnkfinance/blnk/model"
	"github.com/hibiken/asynq"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func newSettlementMock(t *testing.T) (*Blnk, *mocks.MockDataSource, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	client := asynq.NewClient(asynq.RedisClientOpt{Addr: mr.Addr()})
	cfg := &config.Configuration{
		Redis:       config.RedisConfig{Dns: mr.Addr()},
		Queue:       config.QueueConfig{TransactionQueue: "settlement", NumberOfQueues: 1},
		Transaction: config.TransactionConfig{LockDuration: time.Second},
	}
	q := NewQueue(cfg, client, rdb)
	t.Cleanup(func() { _ = q.Inspector.Close(); _ = client.Close(); _ = rdb.Close() })
	ds := new(mocks.MockDataSource)
	return &Blnk{datasource: ds, redis: rdb, queue: q, config: cfg}, ds, mr
}

func settlementHold() *model.Transaction {
	return &model.Transaction{
		TransactionID: "hold", Reference: "hold_ref", Status: StatusInflight,
		Source: "source", Destination: "destination", Currency: "USD",
		PreciseAmount: big.NewInt(6000), Amount: 60, Precision: 100,
		MetaData: map[string]interface{}{"inflight": true},
	}
}

func TestQueuedCommitDoesNotSettleShadowsBeforeExecution(t *testing.T) {
	for _, queueFails := range []bool{false, true} {
		t.Run(fmt.Sprintf("queue_failure=%t", queueFails), func(t *testing.T) {
			b, ds, mr := newSettlementMock(t)
			hold := settlementHold()
			ds.On("GetTransaction", mock.Anything, hold.TransactionID).Return(hold, nil).Once()
			ds.On("IsParentTransactionVoid", mock.Anything, hold.TransactionID).Return(false, nil).Once()
			ds.On("GetTotalCommittedTransactions", mock.Anything, hold.TransactionID).Return(big.NewInt(2000), nil).Once()
			if queueFails {
				require.NoError(t, b.queue.Client.Close())
			}
			// nil and zero both mean the full remainder. Enqueueing cannot
			// move main balances or prematurely settle lineage shadows.
			result, err := b.CommitInflightTransactionWithQueue(context.Background(), hold.TransactionID, nil)
			if queueFails {
				require.ErrorContains(t, err, "failed to enqueue transaction")
				require.Nil(t, result)
			} else {
				require.NoError(t, err)
				require.Equal(t, "4000", result.PreciseAmount.String())
				payload, err := b.queue.GetTransactionFromQueue(result.TransactionID)
				require.NoError(t, err)
				require.NotNil(t, payload)
				assert.Equal(t, StatusCommit, payload.Status)
				assert.Equal(t, "4000", payload.PreciseAmount.String())
			}
			ds.AssertNotCalled(t, "GetBalanceByIDLite", mock.Anything)
			ds.AssertNotCalled(t, "GetOutboxByTransactionID", mock.Anything, mock.Anything)
			ds.AssertNotCalled(t, "RecordTransactionWithBalancesAndOutbox", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
			assert.False(t, mr.Exists("inflight-commit:hold"), "settlement lock must be released on queue failure too")
			ds.AssertExpectations(t)
		})
	}
}

func TestInflightSettlementReadFailuresPreserveCause(t *testing.T) {
	for _, action := range []string{"commit", "queued_commit", "void"} {
		for _, phase := range []string{"transaction", "void status", "committed amount"} {
			t.Run(action+"/"+phase, func(t *testing.T) {
				b, ds, mr := newSettlementMock(t)
				cause := errors.New("injected " + phase + " failure")
				hold := settlementHold()
				if phase == "transaction" {
					ds.On("GetTransaction", mock.Anything, "hold").Return((*model.Transaction)(nil), cause).Once()
				} else {
					ds.On("GetTransaction", mock.Anything, "hold").Return(hold, nil).Once()
					if phase == "void status" {
						ds.On("IsParentTransactionVoid", mock.Anything, "hold").Return(false, cause).Once()
					} else {
						ds.On("IsParentTransactionVoid", mock.Anything, "hold").Return(false, nil).Once()
						ds.On("GetTotalCommittedTransactions", mock.Anything, "hold").Return((*big.Int)(nil), cause).Once()
					}
				}
				var err error
				switch action {
				case "commit":
					_, err = b.CommitInflightTransaction(context.Background(), "hold", big.NewInt(0))
				case "queued_commit":
					_, err = b.CommitInflightTransactionWithQueue(context.Background(), "hold", big.NewInt(0))
				case "void":
					_, err = b.VoidInflightTransaction(context.Background(), "hold")
				}
				require.ErrorIs(t, err, cause)
				assert.Equal(t, "6000", hold.PreciseAmount.String())
				assert.Equal(t, StatusInflight, hold.Status)
				assert.False(t, mr.Exists("inflight-commit:hold"))
				ds.AssertNotCalled(t, "GetBalanceByIDLite", mock.Anything)
				ds.AssertNotCalled(t, "RecordTransactionWithBalancesAndOutbox", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
				ds.AssertExpectations(t)
			})
		}
	}
}

func TestInflightResolveFallsBackForWrappedNotFound(t *testing.T) {
	for _, missing := range []error{
		sql.ErrNoRows, fmt.Errorf("lookup failed: %w", sql.ErrNoRows), errors.New("Transaction with ID 'hold' not found"),
		apierror.APIError{Code: apierror.ErrNotFound, Message: "missing transaction"},
		fmt.Errorf("lookup: %w", &apierror.APIError{Code: apierror.ErrNotFound, Message: "missing transaction"}),
	} {
		t.Run(missing.Error(), func(t *testing.T) {
			b, ds, _ := newSettlementMock(t)
			hold := settlementHold()
			hold.Status = StatusQueued
			require.NoError(t, b.queue.Enqueue(context.Background(), hold))
			ds.On("GetTransaction", mock.Anything, "hold").Return((*model.Transaction)(nil), missing).Once()
			ds.On("GetTransactionByRef", mock.Anything, "hold_ref_q").Return(model.Transaction{}, sql.ErrNoRows).Once()
			resolved, err := b.resolveInflightTransaction(context.Background(), "hold")
			require.ErrorIs(t, err, ErrInflightPending)
			require.NotNil(t, resolved)
			assert.Equal(t, "hold", resolved.TransactionID)
			ds.AssertExpectations(t)
		})
	}
}

func TestInflightResolveDoesNotHideInfrastructureNotFound(t *testing.T) {
	for _, cause := range []error{
		errors.New("connection endpoint not found"),
		apierror.APIError{Code: apierror.ErrInternalServer, Message: "connection endpoint not found"},
		&apierror.APIError{Code: apierror.ErrInternalServer, Message: "Transaction with ID 'hold' not found"},
	} {
		t.Run(cause.Error(), func(t *testing.T) {
			b, ds, _ := newSettlementMock(t)
			ds.On("GetTransaction", mock.Anything, "hold").Return((*model.Transaction)(nil), cause).Once()
			_, err := b.resolveInflightTransaction(context.Background(), "hold")
			require.ErrorIs(t, err, cause)
			ds.AssertExpectations(t)
		})
	}
}

func TestQueuedCommitReplayRepairsShadowOutboxWithoutPosting(t *testing.T) {
	b, ds, _ := newSettlementMock(t)
	hold := settlementHold()
	child := &model.Transaction{
		TransactionID: "commit", ParentTransaction: "hold", Reference: "commit_ref", Status: StatusApplied,
		Source: "source", Destination: "destination", Currency: "USD", Precision: 100, PreciseAmount: big.NewInt(2000),
		MetaData: map[string]interface{}{LineageFundAllocation: map[string]interface{}{}},
	}
	ds.On("GetTransaction", mock.Anything, "hold").Return(hold, nil).Twice()
	ds.On("TransactionExistsByRef", mock.Anything, child.Reference).Return(true, nil).Twice()
	ds.On("GetTransactionByRef", mock.Anything, child.Reference).Return(*child, nil).Twice()
	ds.On("GetTransaction", mock.Anything, child.TransactionID).Return(child, nil).Twice()
	ds.On("GetOutboxByTransactionID", mock.Anything, "hold").Return(&model.LineageOutbox{Status: model.OutboxStatusPending}, nil).Twice()
	ds.On("GetOutboxByTransactionID", mock.Anything, "hold_commit_shadow_commit").Return((*model.LineageOutbox)(nil), nil).Twice()
	matchWork := mock.MatchedBy(func(entry *model.LineageOutbox) bool {
		var payload shadowWorkPayload
		return entry.TransactionID == "hold_commit_shadow_commit" && entry.LineageType == model.LineageTypeShadowCommit &&
			json.Unmarshal(entry.Payload, &payload) == nil && payload.ParentTransactionID == "hold" && payload.CommitID == "commit" && payload.Amount == "2000"
	})
	cause := errors.New("outbox unavailable")
	ds.On("InsertLineageOutbox", mock.Anything, matchWork).Return(cause).Once()
	ds.On("InsertLineageOutbox", mock.Anything, matchWork).Return(nil).Once()
	payload := *child
	payload.Status = StatusCommit
	for i := 0; i < 2; i++ {
		result, err := b.ProcessQueuedTransaction(context.Background(), &payload, false)
		if i == 0 {
			require.ErrorIs(t, err, cause, "the worker must retry when shadow work is not durable")
			require.Nil(t, result)
			continue
		}
		require.NoError(t, err)
		assert.Equal(t, child.TransactionID, result.TransactionID)
	}
	ds.AssertNotCalled(t, "RecordTransactionWithBalancesAndOutbox", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
	ds.AssertExpectations(t)
}

func TestRefundWorkersPropagateReadFailuresWithoutPosting(t *testing.T) {
	for _, workerKind := range []string{"legacy", "queue option", "refund options"} {
		t.Run(workerKind, func(t *testing.T) {
			b, ds, mr := newSettlementMock(t)
			cause := errors.New("refund original read failed")
			ds.On("GetTransaction", mock.Anything, "original").Return((*model.Transaction)(nil), cause).Once()
			worker := b.RefundWorker
			if workerKind == "queue option" {
				worker = b.RefundWorkerWithOptions(true)
			} else if workerKind == "refund options" {
				worker = b.RefundWorkerWithRefundOptions(RefundOptions{SkipQueue: true, Description: "reversal"})
			}
			jobs := make(chan *model.Transaction, 1)
			results := make(chan BatchJobResult, 1)
			jobs <- &model.Transaction{TransactionID: "original"}
			close(jobs)
			var wg sync.WaitGroup
			wg.Add(1)
			worker(context.Background(), jobs, results, &wg, nil)
			wg.Wait()
			result := <-results
			require.ErrorIs(t, result.Error, cause)
			assert.Nil(t, result.Txn)
			assert.False(t, mr.Exists("refund:original"))
			ds.AssertNotCalled(t, "IsTransactionRefunded", mock.Anything, mock.Anything)
			ds.AssertNotCalled(t, "RecordTransactionWithBalancesAndOutbox", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
			ds.AssertExpectations(t)
		})
	}
}
