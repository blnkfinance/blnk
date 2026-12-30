package blnk

import (
	"errors"
	"math/big"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestRefundDropsOriginalSchedule(t *testing.T) {
	for _, status := range []string{StatusApplied, StatusVoid} {
		t.Run(status, func(t *testing.T) {
			original := originalForRefund()
			original.Status = status
			original.ScheduledFor = time.Now().Add(-time.Hour)
			refund := prepareRefundTransaction(original, RefundOptions{})
			setTransactionStatus(refund)
			require.True(t, refund.ScheduledFor.IsZero())
			require.Equal(t, StatusQueued, refund.Status)
			require.False(t, original.ScheduledFor.IsZero())
		})
	}
}

func TestRefundByPaymentIDDoesNotReverseLegacyRefund(t *testing.T) {
	ctx := t.Context()
	b, ds := newCoreTestBlnk(t)
	source, destination := newBalancePair(t, ds)
	group := model.GenerateUUIDWithSuffix("bulk")
	paid, err := b.QueueTransaction(ctx, &model.Transaction{
		ParentTransaction: group, Reference: model.GenerateUUIDWithSuffix("payment"),
		Source: source.BalanceID, Destination: destination.BalanceID,
		Amount: 100, Precision: 100, Currency: "USD", SkipQueue: true, AllowOverdraft: true,
		MetaData: map[string]interface{}{"QUEUED_PARENT_TRANSACTION": group},
	})
	require.NoError(t, err)
	// Older reversals used generated references instead of the _refund suffix.
	_, err = b.QueueTransaction(ctx, &model.Transaction{
		ParentTransaction: paid.TransactionID, Reference: model.GenerateUUIDWithSuffix("ref"),
		Source: destination.BalanceID, Destination: source.BalanceID,
		Amount: 100, Precision: 100, Currency: "USD", SkipQueue: true,
		MetaData: cloneMetadata(paid.MetaData),
	})
	require.NoError(t, err)

	for _, id := range []string{paid.TransactionID, group} {
		preview, err := b.PreviewRefund(ctx, id)
		require.NoError(t, err)
		assert.False(t, preview.WouldApply)
		refunds, err := b.ProcessRefundsInBatches(ctx, id, RefundOptions{SkipQueue: true})
		assert.True(t, isTransactionAlreadyRefundedError(err), "expected a replay conflict, got %v", err)
		assert.Empty(t, refunds)
		assert.Equal(t, "0", balanceOf(t, ds, source.BalanceID))
		assert.Equal(t, "0", balanceOf(t, ds, destination.BalanceID))
	}
}

func TestRefundLookupRejectsBlankParent(t *testing.T) {
	b, ds := newCoreTestBlnk(t)
	source, destination := newBalancePair(t, ds)
	recordAppliedTxn(t, b, source.BalanceID, destination.BalanceID, 10)

	// Ordinary standalone payments are stored with an empty parent.
	// A missing ID must never select them as a single refund batch.
	for _, id := range []string{"", " \t"} {
		legs, err := b.GetRefundableTransactionsByParentID(t.Context(), id, 1, 0)
		assert.Empty(t, legs)
		assert.Error(t, err)
	}
}

func TestRefundByQueuedIDOnlyReversesItsOwnExecution(t *testing.T) {
	ctx := t.Context()
	b, ds := newCoreTestBlnk(t)
	source, destination := newBalancePair(t, ds)
	accepted, err := b.QueueTransaction(ctx, &model.Transaction{
		Reference: model.GenerateUUIDWithSuffix("payment"), Source: source.BalanceID, Destination: destination.BalanceID,
		Amount: 25, Precision: 100, Currency: "USD", AllowOverdraft: true,
	})
	require.NoError(t, err)
	// A separate payment can share the same parent, endpoints and amount.
	_, err = b.QueueTransaction(ctx, &model.Transaction{
		Reference: model.GenerateUUIDWithSuffix("other"), ParentTransaction: accepted.TransactionID,
		Source: source.BalanceID, Destination: destination.BalanceID,
		Amount: 25, Precision: 100, Currency: "USD", AllowOverdraft: true, SkipQueue: true,
	})
	require.NoError(t, err)
	legs, err := b.GetRefundableTransactionsByParentID(ctx, accepted.TransactionID, 10, 0)
	require.NoError(t, err)
	assert.Empty(t, legs, "the accepted payment is still pending")

	applied, err := b.ProcessQueuedTransaction(ctx, createQueueCopy(accepted, accepted.Reference), false)
	require.NoError(t, err)
	preview, err := b.PreviewRefund(ctx, accepted.TransactionID)
	require.NoError(t, err)
	assert.Equal(t, "2500", preview.PreciseAmount)
	refunds, err := b.ProcessRefundsInBatches(ctx, accepted.TransactionID, RefundOptions{SkipQueue: true})
	require.NoError(t, err)
	assert.Equal(t, "-2500", balanceOf(t, ds, source.BalanceID))
	assert.Equal(t, "2500", balanceOf(t, ds, destination.BalanceID))
	require.Len(t, refunds, 1)
	require.Equal(t, applied.TransactionID, refunds[0].ParentTransaction)
}

func TestRefundByQueuedHoldIDFindsItsBulkSettlements(t *testing.T) {
	ctx := t.Context()
	b, ds := newCoreTestBlnk(t)
	source, destination := newBalancePair(t, ds)
	batchID := model.GenerateUUIDWithSuffix("bulk")
	accepted, err := b.QueueTransaction(ctx, &model.Transaction{
		Reference: model.GenerateUUIDWithSuffix("hold"), ParentTransaction: batchID,
		Source: source.BalanceID, Destination: destination.BalanceID,
		Amount: 60, Precision: 100, Currency: "USD", AllowOverdraft: true, Inflight: true,
	})
	require.NoError(t, err)
	held, err := b.ProcessQueuedTransaction(ctx, createQueueCopy(accepted, accepted.Reference), false)
	require.NoError(t, err)
	committed, err := b.CommitInflightTransaction(ctx, held.TransactionID, big.NewInt(2000))
	require.NoError(t, err)
	voided, err := b.VoidInflightTransaction(ctx, held.TransactionID)
	require.NoError(t, err)
	require.Equal(t, batchID, voided.MetaData["QUEUED_PARENT_TRANSACTION"])

	refunds, err := b.ProcessRefundsInBatches(ctx, accepted.TransactionID, RefundOptions{SkipQueue: true})
	require.NoError(t, err)
	require.Len(t, refunds, 2)
	require.ElementsMatch(t, []string{committed.TransactionID, voided.TransactionID},
		[]string{refunds[0].ParentTransaction, refunds[1].ParentTransaction})
	src, err := ds.GetBalanceByIDLite(source.BalanceID)
	require.NoError(t, err)
	requireBalanceAmounts(t, src, "0", "4000", "0")
	dst, err := ds.GetBalanceByIDLite(destination.BalanceID)
	require.NoError(t, err)
	requireBalanceAmounts(t, dst, "0", "0", "4000")
	_, err = b.ProcessRefundsInBatches(ctx, batchID, RefundOptions{SkipQueue: true})
	require.True(t, isTransactionAlreadyRefundedError(err), "the batch must see both reversals: %v", err)
}

func TestRefundReturnsSettledFundsBeforeReopeningHold(t *testing.T) {
	ctx := t.Context()
	v := newVoidedHold(t, true, false)
	v.b.Config().Transaction.BatchSize = 1
	// 20 remains spendable. Returning the committed 20 funds the entire 40 hold.
	recordAppliedTxn(t, v.b, v.source.BalanceID, v.other.BalanceID, 60)
	preview, err := v.b.PreviewRefund(ctx, v.hold.TransactionID)
	require.NoError(t, err)
	assert.True(t, preview.WouldApply)
	assert.Equal(t, "6000", preview.PreciseAmount)
	refunds, err := v.b.ProcessRefundsInBatches(ctx, v.hold.TransactionID, RefundOptions{SkipQueue: true})
	require.NoError(t, err)
	require.Len(t, refunds, 2)
	source, destination := v.balances(t)
	requireBalanceAmounts(t, source, "4000", "4000", "0")
	requireBalanceAmounts(t, destination, "0", "0", "4000")
}

func TestRefundSplitFindsSettlementsOfEveryHold(t *testing.T) {
	for _, mode := range []string{"direct", "queued", "queued in bulk"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			b, ds, source, destinations := fundedSplitRegression(t)
			b.Config().Transaction.BatchSize = 1
			split := &model.Transaction{
				Reference: model.GenerateUUIDWithSuffix("split"), Source: source.BalanceID,
				Amount: 100, Precision: 100, Currency: "USD", Inflight: true, SkipQueue: mode == "direct",
				Destinations: []model.Distribution{
					{Identifier: destinations[0].BalanceID, Distribution: "50%"},
					{Identifier: destinations[1].BalanceID, Distribution: "50%"},
				},
			}
			if mode == "queued in bulk" {
				split.ParentTransaction = model.GenerateUUIDWithSuffix("bulk")
			}
			_, err := b.QueueTransaction(ctx, split)
			require.NoError(t, err)
			children, err := ds.GetTransactionsByParent(ctx, split.TransactionID, 10, 0)
			require.NoError(t, err)
			require.Len(t, children, 2)
			for _, leg := range children {
				if !split.SkipQueue {
					restoreTransactionFlagsFromMetadata(leg)
					leg, err = b.ProcessQueuedTransaction(ctx, createQueueCopy(leg, leg.Reference), false)
					require.NoError(t, err)
				}
				require.Equal(t, StatusInflight, leg.Status)
				_, err := b.CommitInflightTransaction(ctx, leg.TransactionID, nil)
				require.NoError(t, err)
			}
			require.Equal(t, "90000", balanceOf(t, ds, source.BalanceID))
			refunds, err := b.ProcessRefundsInBatches(ctx, split.TransactionID, RefundOptions{SkipQueue: true})
			require.NoError(t, err)
			require.Len(t, refunds, 2)
			require.Equal(t, "100000", balanceOf(t, ds, source.BalanceID))
			for _, destination := range destinations[:2] {
				require.Equal(t, "0", balanceOf(t, ds, destination.BalanceID))
			}
		})
	}
}

func TestRefundAttemptConflictRequiresAMatchingReversal(t *testing.T) {
	readFailure := errors.New("could not verify reversal")
	for _, tc := range []struct {
		name     string
		refunded bool
		readErr  error
	}{
		{name: "unrelated reference owner"},
		{name: "another refund won", refunded: true},
		{name: "verification failed", readErr: readFailure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, ds, _ := newSettlementMock(t)
			original := originalForRefund()
			ref := model.RefundReference(original.TransactionID)
			ds.On("GetTransaction", mock.Anything, original.TransactionID).Return(original, nil).Once()
			ds.On("IsTransactionRefunded", mock.Anything, original).Return(false, nil).Once()
			ds.On("RefundAttemptOutcome", mock.Anything, ref).Return(true, false, nil).Once()
			ds.On("IsTransactionRefunded", mock.Anything, original).Return(tc.refunded, tc.readErr).Once()

			refund, err := b.refundTransaction(t.Context(), original.TransactionID, RefundOptions{SkipQueue: true})
			require.Nil(t, refund)
			require.Error(t, err)
			require.Equal(t, tc.refunded, isTransactionAlreadyRefundedError(err))
			if tc.readErr != nil {
				require.ErrorIs(t, err, tc.readErr)
			} else if !tc.refunded {
				require.True(t, IsDuplicateReferenceError(err), "unexpected error: %v", err)
			}
			ds.AssertExpectations(t)
		})
	}
}

func TestRefundBatchReportsUnrefundedLegWithOccupiedReference(t *testing.T) {
	ctx := t.Context()
	b, ds := newCoreTestBlnk(t)
	source, destination := newBalancePair(t, ds)
	group := model.GenerateUUIDWithSuffix("bulk")
	var blocked *model.Transaction
	for i := 0; i < 2; i++ {
		leg, err := b.QueueTransaction(ctx, &model.Transaction{
			Reference: model.GenerateUUIDWithSuffix("payment"), ParentTransaction: group,
			Source: source.BalanceID, Destination: destination.BalanceID,
			Amount: 10, Precision: 100, Currency: "USD", AllowOverdraft: true, SkipQueue: true,
		})
		require.NoError(t, err)
		blocked = leg
	}
	otherSource, otherDestination := newBalancePair(t, ds)
	_, err := b.QueueTransaction(ctx, &model.Transaction{
		Reference: model.RefundReference(blocked.TransactionID),
		Source:    otherSource.BalanceID, Destination: otherDestination.BalanceID,
		Amount: 1, Precision: 100, Currency: "USD", AllowOverdraft: true, SkipQueue: true,
	})
	require.NoError(t, err)

	refunds, err := b.ProcessRefundsInBatches(ctx, group, RefundOptions{SkipQueue: true})
	require.Len(t, refunds, 1)
	require.NotEqual(t, blocked.TransactionID, refunds[0].ParentTransaction)
	require.Equal(t, "1000", balanceOf(t, ds, destination.BalanceID))
	assert.True(t, IsDuplicateReferenceError(err), "the blocked leg was never reversed: %v", err)
	count, err := b.refundBatchTransactions(ctx, group)
	assert.Equal(t, 1, count, "rollback must only count the refunded leg")
	assert.True(t, IsDuplicateReferenceError(err), "the collision still blocks rollback: %v", err)
	assert.Equal(t, "1000", balanceOf(t, ds, destination.BalanceID))
}
