package blnk

import (
	"context"
	"fmt"
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/database/mocks"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// A shadow commit that exhausted its attempts never lands. Work that depends
// on it must fail instead of waiting forever.
func TestFailedEarlierShadowCommitIsNotTreatedAsPending(t *testing.T) {
	failed := *settlementShadowWork("hold", &model.Transaction{TransactionID: "first", PreciseAmount: big.NewInt(60)}, model.LineageTypeShadowCommit, nil)
	failed.ID = 11
	failed.Status = model.OutboxStatusFailed
	later := *settlementShadowWork("hold", &model.Transaction{TransactionID: "second", PreciseAmount: big.NewInt(40)}, model.LineageTypeShadowCommit, nil)

	t.Run("later commit", func(t *testing.T) {
		ds := new(mocks.MockDataSource)
		b := &Blnk{datasource: ds}
		ds.On("GetPendingShadowCommitOutbox", mock.Anything, "hold").Return([]model.LineageOutbox{failed, later}, nil).Once()
		_, err := b.shadowCommitAmounts(context.Background(), "hold", "second",
			[]model.Transaction{shadowWithStatus("shadow", StatusInflight, "release", "provider", 100)}, big.NewInt(40))
		require.ErrorIs(t, err, errPriorShadowCommitFailed)
		require.NotErrorIs(t, err, errPriorShadowCommitPending)
		require.Contains(t, err.Error(), "outbox entry 11")
		ds.AssertExpectations(t)
	})

	t.Run("void", func(t *testing.T) {
		ds := new(mocks.MockDataSource)
		b := &Blnk{datasource: ds}
		ds.On("GetPendingShadowCommitOutbox", mock.Anything, "hold").Return([]model.LineageOutbox{failed}, nil).Once()
		err := b.requireShadowCommitsLanded(context.Background(), "hold")
		require.ErrorIs(t, err, errPriorShadowCommitFailed)
		ds.AssertExpectations(t)
	})

	t.Run("still retrying is pending", func(t *testing.T) {
		ds := new(mocks.MockDataSource)
		b := &Blnk{datasource: ds}
		retrying := failed
		retrying.Status = model.OutboxStatusPending
		ds.On("GetPendingShadowCommitOutbox", mock.Anything, "hold").Return([]model.LineageOutbox{retrying}, nil).Once()
		err := b.requireShadowCommitsLanded(context.Background(), "hold")
		require.ErrorIs(t, err, errPriorShadowCommitPending)
		ds.AssertExpectations(t)
	})
}

func TestLineageWorkerFailedPriorShadowCommitUsesAttempts(t *testing.T) {
	ds := new(mocks.MockDataSource)
	entry := model.LineageOutbox{ID: 72, TransactionID: "later_settlement", Attempts: 4, MaxAttempts: 5,
		LineageType: model.LineageTypeShadowVoid, Payload: []byte(`{"parent_transaction_id":"parent"}`)}
	ds.On("ClaimPendingOutboxEntries", mock.Anything, 100, 30*time.Second).Return([]model.LineageOutbox{entry}, nil).Once()
	ds.On("GetOutboxByTransactionID", mock.Anything, "parent").
		Return((*model.LineageOutbox)(nil), fmt.Errorf("dependency: %w", errPriorShadowCommitFailed)).Once()
	ds.On("MarkOutboxFailed", mock.Anything, entry.ID, mock.MatchedBy(func(msg string) bool {
		return strings.Contains(msg, errPriorShadowCommitFailed.Error())
	})).Return(nil).Once()
	NewLineageOutboxProcessor(&Blnk{datasource: ds}).processBatch(context.Background())
	ds.AssertNotCalled(t, "MarkOutboxCompleted", mock.Anything, mock.Anything)
	ds.AssertExpectations(t)
}

// Losing the settlement lock to another worker is not a failure of the work, so
// it must not use up one of the entry's attempts.
func TestLineageWorkerBusySettlementDoesNotUseAttempts(t *testing.T) {
	ds := new(mocks.MockDataSource)
	entry := model.LineageOutbox{ID: 73, TransactionID: "parent_shadow_void", Attempts: 4, MaxAttempts: 5,
		LineageType: model.LineageTypeShadowVoid, Payload: []byte(`{"parent_transaction_id":"parent"}`)}
	ds.On("ClaimPendingOutboxEntries", mock.Anything, 100, 30*time.Second).Return([]model.LineageOutbox{entry}, nil).Once()
	ds.On("GetOutboxByTransactionID", mock.Anything, "parent").
		Return((*model.LineageOutbox)(nil), fmt.Errorf("failed to void shadow transactions: %w", errShadowSettlementBusy)).Once()
	NewLineageOutboxProcessor(&Blnk{datasource: ds}).processBatch(context.Background())
	ds.AssertNotCalled(t, "MarkOutboxFailed", mock.Anything, mock.Anything, mock.Anything)
	ds.AssertNotCalled(t, "MarkOutboxCompleted", mock.Anything, mock.Anything)
	ds.AssertExpectations(t)
}
