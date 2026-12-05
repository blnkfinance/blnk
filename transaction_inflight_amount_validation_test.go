package blnk

import (
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"testing"

	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestQueueInflightActionRejectsNegativeCommit(t *testing.T) {
	for _, target := range []string{"hold", "parent"} {
		t.Run(target, func(t *testing.T) {
			b, ds, _ := newSettlementMock(t)
			b.config.Queue.InflightCommitQueue = "inflight_amount_validation"
			hold := settlementHold()
			original := hold
			if target == "parent" {
				original = &model.Transaction{TransactionID: target, Status: StatusApplied}
				ds.On("GetInflightTransactionsByParentID", mock.Anything, target, inflightSnapshotLimit, int64(0)).
					Return([]*model.Transaction{hold}, nil).Maybe()
			}
			ds.On("GetTransaction", mock.Anything, target).Return(original, nil).Maybe()
			ds.On("IsParentTransactionVoid", mock.Anything, hold.TransactionID).Return(false, nil).Maybe()
			ds.On("GetTotalCommittedTransactions", mock.Anything, hold.TransactionID).Return(big.NewInt(0), nil).Maybe()

			result, queued, err := b.QueueInflightAction(context.Background(), target, big.NewInt(-1), InflightActionCommit, "")
			require.ErrorContains(t, err, "commit amount cannot be negative")
			require.Equal(t, "INVALID_AMOUNT", ClassifyInflightError(err))
			require.Nil(t, result)
			require.False(t, queued)
			task, taskErr := b.queue.Inspector.GetTaskInfo(b.config.Queue.InflightCommitQueue, "inflight-action:"+target)
			require.Error(t, taskErr, "an invalid commit must never reach the worker queue")
			require.Nil(t, task)
			require.Equal(t, "6000", hold.PreciseAmount.String())
		})
	}
}

func TestDirectInflightNegativeCommitIsTerminal(t *testing.T) {
	for _, withQueue := range []bool{false, true} {
		t.Run(fmt.Sprintf("queued=%t", withQueue), func(t *testing.T) {
			b, ds, mr := newSettlementMock(t)
			hold := settlementHold()
			ds.On("GetTransaction", mock.Anything, hold.TransactionID).Return(hold, nil).Once()
			ds.On("IsParentTransactionVoid", mock.Anything, hold.TransactionID).Return(false, nil).Once()
			ds.On("GetTotalCommittedTransactions", mock.Anything, hold.TransactionID).Return(big.NewInt(2000), nil).Once()
			commit := b.CommitInflightTransaction
			if withQueue {
				commit = b.CommitInflightTransactionWithQueue
			}
			result, err := commit(context.Background(), hold.TransactionID, big.NewInt(-1))
			require.ErrorContains(t, err, "commit amount cannot be negative")
			require.Equal(t, "INVALID_AMOUNT", ClassifyInflightError(fmt.Errorf("settlement: %w", err)))
			require.True(t, b.isTerminalInflightError(err))
			require.Nil(t, result)
			require.Equal(t, "6000", hold.PreciseAmount.String())
			require.Equal(t, StatusInflight, hold.Status)
			require.False(t, mr.Exists("inflight-commit:"+hold.TransactionID))
			ds.AssertExpectations(t)
		})
	}
}

func TestInflightParentWorkerDoesNotRetryNegativeCommit(t *testing.T) {
	b, ds, mr := newSettlementMock(t)
	first, second := settlementHold(), settlementHold()
	second.TransactionID = "second_hold"
	legs := []*model.Transaction{first, second}
	ds.On("GetInflightTransactionsByParentID", mock.Anything, "parent", inflightSnapshotLimit, int64(0)).Return(legs, nil).Once()
	for _, hold := range legs {
		ds.On("GetTransaction", mock.Anything, hold.TransactionID).Return(hold, nil).Once()
		ds.On("IsParentTransactionVoid", mock.Anything, hold.TransactionID).Return(false, nil).Once()
		ds.On("GetTotalCommittedTransactions", mock.Anything, hold.TransactionID).Return(big.NewInt(0), nil).Once()
	}

	// Tasks accepted before validation was fixed must terminate without posting
	// or consuming all retries on an amount that can never become valid.
	retryable, err := b.RunInflightActionByParent(context.Background(), "parent", InflightActionCommit, big.NewInt(-1), "")
	require.NoError(t, err)
	require.False(t, retryable)
	for _, hold := range legs {
		require.Equal(t, "6000", hold.PreciseAmount.String())
		require.Equal(t, StatusInflight, hold.Status)
		require.False(t, mr.Exists("inflight-commit:"+hold.TransactionID))
	}
	ds.AssertExpectations(t)
}

func TestQueueInflightParentPreservesFullCommitAmounts(t *testing.T) {
	for _, amount := range []*big.Int{nil, big.NewInt(0)} {
		t.Run(fmt.Sprint(amount), func(t *testing.T) {
			b, ds, _ := newSettlementMock(t)
			b.config.Queue.InflightCommitQueue = "inflight_amount_validation"
			hold := settlementHold()
			ds.On("GetTransaction", mock.Anything, "parent").
				Return(&model.Transaction{TransactionID: "parent", Status: StatusApplied}, nil).Once()
			ds.On("GetInflightTransactionsByParentID", mock.Anything, "parent", inflightSnapshotLimit, int64(0)).
				Return([]*model.Transaction{hold}, nil).Once()
			ds.On("GetTotalCommittedTransactions", mock.Anything, hold.TransactionID).Return(big.NewInt(2000), nil).Once()

			result, queued, err := b.QueueInflightAction(context.Background(), "parent", amount, InflightActionCommit, "")
			require.NoError(t, err)
			require.True(t, queued)
			require.Equal(t, "parent", result.TransactionID)
			task, err := b.queue.Inspector.GetTaskInfo(b.config.Queue.InflightCommitQueue, "inflight-action:parent")
			require.NoError(t, err)
			var payload InflightActionPayload
			require.NoError(t, json.Unmarshal(task.Payload, &payload))
			require.Equal(t, "parent", payload.TransactionID)
			require.Equal(t, InflightActionCommit, payload.Action)
			require.Equal(t, "0", payload.PreciseAmount, "nil and zero must still mean the entire remainder")
			require.Equal(t, "6000", hold.PreciseAmount.String())
			ds.AssertExpectations(t)
		})
	}
}
