/*
Copyright 2024 Blnk Finance Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0
*/

package blnk

import (
	"context"
	"fmt"
	"math/big"
	"testing"

	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/database/mocks"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestQueuedInflightPendingIsRetryable(t *testing.T) {
	ctx := context.Background()
	ds := new(mocks.MockDataSource)
	b := &Blnk{datasource: ds}
	pending := &model.Transaction{
		TransactionID: "pending", Reference: "pending_ref", Status: StatusQueued,
		MetaData: map[string]interface{}{"inflight": true}, PreciseAmount: big.NewInt(6000),
	}
	ds.On("GetTransaction", mock.Anything, pending.TransactionID).Return(pending, nil)
	ds.On("GetTransactionByRef", mock.Anything, "pending_ref_q").Return(model.Transaction{}, fmt.Errorf("transaction not found"))
	ds.On("GetTotalCommittedTransactions", mock.Anything, pending.TransactionID).Return(big.NewInt(0), nil)

	_, err := b.CommitInflightTransaction(ctx, pending.TransactionID, big.NewInt(0))
	require.ErrorIs(t, err, ErrInflightPending)
	assert.Equal(t, "PENDING", ClassifyInflightError(err))
	assert.False(t, b.isTerminalInflightError(err))
	_, err = b.VoidInflightTransaction(ctx, pending.TransactionID)
	require.ErrorIs(t, err, ErrInflightPending)
	_, err = b.CommitInflightTransactionWithQueue(ctx, pending.TransactionID, big.NewInt(0))
	require.ErrorIs(t, err, ErrInflightPending)

	// Accept the action for asynchronous execution while the worker still
	// refuses to settle. No Redis client or balance access is needed here.
	validated, err := b.preValidateInflightAction(ctx, pending.TransactionID, InflightActionCommit, big.NewInt(0))
	require.NoError(t, err)
	assert.Equal(t, pending.TransactionID, validated.TransactionID)
	ds.AssertExpectations(t)
}

// queuedInflightCopy restores the flags carried by a real queue payload but
// stored only in metadata (not ordinary transaction columns).
func queuedInflightCopy(original *model.Transaction) *model.Transaction {
	copy := createQueueCopy(original, original.Reference)
	copy.Inflight = true
	copy.AllowOverdraft = true
	model.ApplyPrecision(copy)
	return copy
}

func TestQueuedInflightSettlementWaitsForOwnHold(t *testing.T) {
	for _, action := range []string{InflightActionCommit, InflightActionVoid} {
		t.Run(action, func(t *testing.T) {
			ctx := context.Background()
			b, ds := newCoreTestBlnk(t)
			t.Cleanup(func() { _ = b.Close() })
			src, dst := newBalancePair(t, ds)
			unrelated, err := b.QueueTransaction(ctx, &model.Transaction{
				Reference: model.GenerateUUIDWithSuffix("hold"),
				Source:    src.BalanceID, Destination: dst.BalanceID,
				Amount: 60, Precision: 100, Currency: "USD",
				AllowOverdraft: true, Inflight: true, SkipQueue: true,
			})
			require.NoError(t, err)
			pending, err := b.QueueTransaction(ctx, &model.Transaction{
				Reference: model.GenerateUUIDWithSuffix("pending"),
				Source:    src.BalanceID, Destination: dst.BalanceID,
				Amount: 60, Precision: 100, Currency: "USD",
				AllowOverdraft: true, Inflight: true,
			})
			require.NoError(t, err)
			require.Equal(t, StatusQueued, pending.Status)

			ref := model.GenerateUUIDWithSuffix("settlement")
			settle := func(id string) (*model.Transaction, error) {
				if action == InflightActionVoid {
					return b.VoidInflightTransactionWithRef(ctx, id, ref)
				}
				return b.CommitInflightTransactionWithRef(ctx, id, big.NewInt(6000), ref)
			}
			_, err = settle(pending.TransactionID)
			require.ErrorIs(t, err, ErrInflightPending)
			preview, err := b.PreviewInflightAction(ctx, pending.TransactionID, action, big.NewInt(0))
			require.NoError(t, err)
			assert.False(t, preview.WouldApply)

			before, err := ds.GetBalanceByIDLite(src.BalanceID)
			require.NoError(t, err)
			assert.Equal(t, "6000", before.InflightDebitBalance.String())
			assert.Equal(t, "0", before.DebitBalance.String())
			beforeDst, err := ds.GetBalanceByIDLite(dst.BalanceID)
			require.NoError(t, err)
			assert.Equal(t, "6000", beforeDst.InflightCreditBalance.String())
			assert.Equal(t, "0", beforeDst.CreditBalance.String())

			// Once booked, the original id resolves to its own immutable hold.
			hold, err := b.ProcessQueuedTransaction(ctx, queuedInflightCopy(pending), false)
			require.NoError(t, err)
			require.Equal(t, StatusInflight, hold.Status)
			settled, err := settle(pending.TransactionID)
			require.NoError(t, err)
			assert.Equal(t, hold.TransactionID, settled.ParentTransaction)
			assert.Equal(t, float64(100), settled.Precision)
			assert.Equal(t, float64(60), settled.Amount)
			for _, id := range []string{pending.TransactionID, hold.TransactionID} {
				replayed, err := settle(id)
				require.NoError(t, err)
				assert.Equal(t, settled.TransactionID, replayed.TransactionID)
			}
			if action == InflightActionCommit {
				_, err = b.CommitInflightTransactionWithRef(ctx, pending.TransactionID, big.NewInt(3000), ref)
				require.ErrorContains(t, err, "has already been used")
			} else {
				_, err = b.CommitInflightTransaction(ctx, pending.TransactionID, big.NewInt(0))
				require.ErrorContains(t, err, "already been voided")
			}

			srcAfter, err := ds.GetBalanceByIDLite(src.BalanceID)
			require.NoError(t, err)
			dstAfter, err := ds.GetBalanceByIDLite(dst.BalanceID)
			require.NoError(t, err)
			assert.Equal(t, "6000", srcAfter.InflightDebitBalance.String(), "unrelated hold must remain untouched")
			assert.Equal(t, "6000", dstAfter.InflightCreditBalance.String())
			applied := "0"
			if action == InflightActionCommit {
				applied = "6000"
			}
			assert.Equal(t, applied, srcAfter.DebitBalance.String())
			assert.Equal(t, applied, dstAfter.CreditBalance.String())
			for _, original := range []*model.Transaction{pending, unrelated} {
				committed, err := ds.GetTotalCommittedTransactions(ctx, original.TransactionID)
				require.NoError(t, err)
				assert.Equal(t, "0", committed.String(), "settlements belong only to the booked child")
			}
		})
	}
}

func TestInflightParentWaitsForQueuedSibling(t *testing.T) {
	for _, tc := range []struct {
		name, action string
		amount       int64
		applied      string
		hold         string
	}{
		{"commit", InflightActionCommit, 0, "5000", "0"},
		{"partial commit", InflightActionCommit, 2500, "2500", "2500"},
		{"void and expiry", InflightActionVoid, 0, "0", "0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			b, ds := newCoreTestBlnk(t)
			t.Cleanup(func() { _ = b.Close() })
			b.Config().Transaction.BatchSize = 1
			src, dstA := newBalancePair(t, ds)
			dstB, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: "general_ledger_id"})
			require.NoError(t, err)
			parent, err := b.QueueTransaction(ctx, &model.Transaction{
				Reference: model.GenerateUUIDWithSuffix("split"), Source: src.BalanceID,
				Amount: 100, Precision: 100, Currency: "USD", AllowOverdraft: true, Inflight: true,
				Destinations: []model.Distribution{
					{Identifier: dstA.BalanceID, Distribution: "50%"},
					{Identifier: dstB.BalanceID, Distribution: "50%"},
				},
			})
			require.NoError(t, err)
			originals, err := ds.GetTransactionsByParent(ctx, parent.TransactionID, 100, 0)
			require.NoError(t, err)
			require.Len(t, originals, 2)
			legA, err := b.ProcessQueuedTransaction(ctx, queuedInflightCopy(originals[0]), false)
			require.NoError(t, err)
			visible, err := b.collectInflightLegs(ctx, parent.TransactionID)
			require.NoError(t, err)
			require.Len(t, visible, 2, "the booked hold must not hide its queued sibling")
			assert.ElementsMatch(t, []string{legA.TransactionID, originals[1].TransactionID},
				[]string{visible[0].TransactionID, visible[1].TransactionID})
			preview, err := b.PreviewInflightAction(ctx, parent.TransactionID, tc.action, big.NewInt(tc.amount))
			require.NoError(t, err)
			assert.False(t, preview.WouldApply)
			_, err = b.preValidateInflightAction(ctx, parent.TransactionID, tc.action, big.NewInt(tc.amount))
			require.NoError(t, err, "the worker may accept an action before every sibling is booked")

			actionID := model.GenerateUUIDWithSuffix("action")
			for attempt := 0; attempt < 2; attempt++ {
				retryable, err := b.RunInflightActionByParent(ctx, parent.TransactionID, tc.action, big.NewInt(tc.amount), actionID)
				require.True(t, retryable, "must not acknowledge a parent with a pending sibling")
				require.ErrorIs(t, err, ErrInflightPending)
			}
			legB, err := b.ProcessQueuedTransaction(ctx, queuedInflightCopy(originals[1]), false)
			require.NoError(t, err)
			for attempt := 0; attempt < 2; attempt++ {
				retryable, err := b.RunInflightActionByParent(ctx, parent.TransactionID, tc.action, big.NewInt(tc.amount), actionID)
				require.NoError(t, err)
				require.False(t, retryable)
			}
			for _, leg := range []*model.Transaction{legA, legB} {
				after, err := ds.GetBalanceByIDLite(leg.Destination)
				require.NoError(t, err)
				assert.Equal(t, tc.applied, after.CreditBalance.String(), "each leg must settle once across retries")
				assert.Equal(t, tc.hold, after.InflightCreditBalance.String())
				children, err := ds.GetTransactionsByParent(ctx, leg.TransactionID, 100, 0)
				require.NoError(t, err)
				require.Len(t, children, 1)
			}
			visible, err = b.collectInflightLegs(ctx, parent.TransactionID)
			require.NoError(t, err)
			require.Len(t, visible, 2, "settled holds must not resurrect their queued originals")
		})
	}
}

func TestInflightPaginationKeepsQueuedLegPositionAfterBooking(t *testing.T) {
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	t.Cleanup(func() { _ = b.Close() })
	src, dst := newBalancePair(t, ds)
	parentID := model.GenerateUUIDWithSuffix("bulk")
	var originals []*model.Transaction
	for i := 0; i < 3; i++ {
		original, err := b.QueueTransaction(ctx, &model.Transaction{
			Reference: model.GenerateUUIDWithSuffix("page"), ParentTransaction: parentID,
			Source: src.BalanceID, Destination: dst.BalanceID, Amount: 10,
			Precision: 100, Currency: "USD", AllowOverdraft: true, Inflight: true,
		})
		require.NoError(t, err)
		originals = append(originals, original)
	}
	first, err := b.GetInflightTransactionsByParentID(ctx, parentID, 1, 0)
	require.NoError(t, err)
	require.Len(t, first, 1)
	require.Equal(t, originals[2].TransactionID, first[0].TransactionID)
	// Booking the oldest leg would normally put its newer child first,
	// causing OFFSET 1 to repeat the already-seen newest queued original.
	booked, err := b.ProcessQueuedTransaction(ctx, queuedInflightCopy(originals[0]), false)
	require.NoError(t, err)
	second, err := b.GetInflightTransactionsByParentID(ctx, parentID, 1, 1)
	require.NoError(t, err)
	require.Len(t, second, 1)
	assert.Equal(t, originals[1].TransactionID, second[0].TransactionID)
	third, err := b.GetInflightTransactionsByParentID(ctx, parentID, 1, 2)
	require.NoError(t, err)
	require.Len(t, third, 1)
	assert.Equal(t, booked.TransactionID, third[0].TransactionID)
}

// inflightSnapshotDatasource simulates a worker finishing immediately after a
// parent query. All reads and writes still use the real database.
type inflightSnapshotDatasource struct {
	database.IDataSource
	afterRead func()
}

func (d *inflightSnapshotDatasource) GetInflightTransactionsByParentID(ctx context.Context, parent string, limit int, offset int64) ([]*model.Transaction, error) {
	transactions, err := d.IDataSource.GetInflightTransactionsByParentID(ctx, parent, limit, offset)
	if err == nil && d.afterRead != nil {
		afterRead := d.afterRead
		d.afterRead = nil
		afterRead()
	}
	return transactions, err
}

func TestInflightParentSnapshotDoesNotSkipSiblingWhenQueuedLegIsRejected(t *testing.T) {
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	t.Cleanup(func() { _ = b.Close() })
	b.Config().Transaction.BatchSize = 1
	src, dst := newBalancePair(t, ds)
	parentID := model.GenerateUUIDWithSuffix("bulk")
	var holds []*model.Transaction
	var pending *model.Transaction
	for i := 0; i < 3; i++ {
		original, err := b.QueueTransaction(ctx, &model.Transaction{
			Reference: model.GenerateUUIDWithSuffix("snapshot"), ParentTransaction: parentID,
			Source: src.BalanceID, Destination: dst.BalanceID, Amount: 10,
			Precision: 100, Currency: "USD", AllowOverdraft: true, Inflight: true,
		})
		require.NoError(t, err)
		if i == 2 {
			pending = original
			continue
		}
		hold, err := b.ProcessQueuedTransaction(ctx, queuedInflightCopy(original), false)
		require.NoError(t, err)
		holds = append(holds, hold)
	}
	b.datasource = &inflightSnapshotDatasource{IDataSource: ds, afterRead: func() {
		// The newest candidate disappears from subsequent queries once its
		// worker records rejection. OFFSET 1 would then skip the middle hold.
		rejected := queuedInflightCopy(pending)
		rejected.Status = StatusRejected
		_, err := ds.RecordTransaction(ctx, rejected)
		require.NoError(t, err)
	}}
	retryable, err := b.RunInflightActionByParent(ctx, parentID, InflightActionCommit, big.NewInt(0), model.GenerateUUIDWithSuffix("action"))
	require.NoError(t, err)
	require.False(t, retryable)
	for _, hold := range holds {
		committed, err := ds.GetTotalCommittedTransactions(ctx, hold.TransactionID)
		require.NoError(t, err)
		assert.Equal(t, "1000", committed.String(), "every booked sibling must remain in the snapshot")
	}
	after, err := ds.GetBalanceByIDLite(src.BalanceID)
	require.NoError(t, err)
	assert.Equal(t, "0", after.InflightDebitBalance.String())
	assert.Equal(t, "2000", after.DebitBalance.String())
}

func TestHoldSettlementIgnoresPaymentToDifferentDestination(t *testing.T) {
	for _, action := range []string{InflightActionCommit, InflightActionVoid} {
		t.Run(action, func(t *testing.T) {
			ctx := context.Background()
			b, ds := newCoreTestBlnk(t)
			source, destination := newBalancePair(t, ds)
			_, other := newBalancePair(t, ds)
			hold, err := b.QueueTransaction(ctx, &model.Transaction{
				Source: source.BalanceID, Destination: destination.BalanceID,
				Amount: 100, Precision: 100, Currency: "USD",
				Reference: model.GenerateUUIDWithSuffix("hold"), Inflight: true, SkipQueue: true, AllowOverdraft: true,
			})
			require.NoError(t, err)
			_, err = b.CommitInflightTransaction(ctx, hold.TransactionID, big.NewInt(2000))
			require.NoError(t, err)
			related, err := b.QueueTransaction(ctx, &model.Transaction{
				ParentTransaction: hold.TransactionID,
				Source:            source.BalanceID, Destination: other.BalanceID,
				Amount: 10, Precision: 100, Currency: "USD",
				Reference: model.GenerateUUIDWithSuffix("related_payment"), SkipQueue: true, AllowOverdraft: true,
			})
			require.NoError(t, err)

			if action == InflightActionCommit {
				replayed, err := b.CommitInflightTransactionWithRef(ctx, hold.TransactionID, related.PreciseAmount, related.Reference)
				require.ErrorContains(t, err, "has already been used")
				require.Nil(t, replayed)
			}

			var settled *model.Transaction
			if action == InflightActionVoid {
				settled, err = b.VoidInflightTransaction(ctx, hold.TransactionID)
			} else {
				settled, err = b.CommitInflightTransaction(ctx, hold.TransactionID, nil)
			}
			require.NoError(t, err)
			require.Equal(t, "8000", settled.PreciseAmount.String())
			src, err := ds.GetBalanceByIDLite(source.BalanceID)
			require.NoError(t, err)
			dst, err := ds.GetBalanceByIDLite(destination.BalanceID)
			require.NoError(t, err)
			require.Zero(t, src.InflightDebitBalance.Sign())
			require.Zero(t, dst.InflightCreditBalance.Sign())
			require.Equal(t, "1000", balanceOf(t, ds, other.BalanceID))
		})
	}
}

func TestInflightActionCannotSpendAnOvercommittedHold(t *testing.T) {
	for _, action := range []string{InflightActionCommit, InflightActionVoid} {
		t.Run(action, func(t *testing.T) {
			b, ds, _ := newSettlementMock(t)
			hold := settlementHold()
			ds.On("GetTransaction", mock.Anything, hold.TransactionID).Return(hold, nil)
			ds.On("IsParentTransactionVoid", mock.Anything, hold.TransactionID).Return(false, nil)
			ds.On("GetTotalCommittedTransactions", mock.Anything, hold.TransactionID).Return(big.NewInt(6001), nil)
			// The balance also contains an unrelated hold; any reported movement is wrong.
			ds.On("GetBalanceByIDLite", hold.Source).Return(dryRunBalance(hold.Source, 10000, 1000, 0), nil).Maybe()
			ds.On("GetBalanceByIDLite", hold.Destination).Return(dryRunBalance(hold.Destination, 0, 0, 1000), nil).Maybe()

			preview, err := b.PreviewInflightAction(context.Background(), hold.TransactionID, action, nil)
			require.NoError(t, err)
			require.False(t, preview.WouldApply, "overcommitted hold projected amount %s", preview.PreciseAmount)
			require.Equal(t, "0", preview.PreciseAmount)
			require.NotNil(t, preview.Rejection)
			require.Contains(t, preview.Rejection.Message, "already committed")
			require.Empty(t, preview.Balances)
			ds.AssertNotCalled(t, "GetBalanceByIDLite", mock.Anything)
		})
	}
}

func TestQueueInflightActionRejectsExhaustedHoldAndParent(t *testing.T) {
	for _, action := range []string{InflightActionCommit, InflightActionVoid} {
		for _, target := range []string{"hold", "parent"} {
			t.Run(action+"/"+target, func(t *testing.T) {
				b, ds, _ := newSettlementMock(t)
				b.config.Queue.InflightCommitQueue = "inflight_amount_validation"
				hold := settlementHold()
				if target == "parent" {
					ds.On("GetTransaction", mock.Anything, target).Return(&model.Transaction{TransactionID: target, Status: StatusApplied}, nil).Once()
					ds.On("GetInflightTransactionsByParentID", mock.Anything, target, inflightSnapshotLimit, int64(0)).Return([]*model.Transaction{hold}, nil).Once()
				} else {
					ds.On("GetTransaction", mock.Anything, target).Return(hold, nil).Once()
					ds.On("IsParentTransactionVoid", mock.Anything, target).Return(false, nil).Once()
				}
				ds.On("GetTotalCommittedTransactions", mock.Anything, hold.TransactionID).Return(big.NewInt(6001), nil).Once()
				result, queued, err := b.QueueInflightAction(context.Background(), target, nil, action, "")
				require.ErrorContains(t, err, "already committed")
				require.Nil(t, result)
				require.False(t, queued)
				ds.AssertExpectations(t)
			})
		}
	}
}

func TestCommitSumIgnoresPaymentWithDifferentPrecision(t *testing.T) {
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	src, dst := newBalancePair(t, ds)
	hold, err := b.QueueTransaction(ctx, &model.Transaction{
		Source: src.BalanceID, Destination: dst.BalanceID, Reference: model.GenerateUUIDWithSuffix("hold"),
		Amount: 10, Precision: 100, Currency: "USD", Inflight: true, SkipQueue: true, AllowOverdraft: true,
	})
	require.NoError(t, err)
	paySrc, payDst := newBalancePair(t, ds)
	_, err = b.QueueTransaction(ctx, &model.Transaction{
		Source: paySrc.BalanceID, Destination: payDst.BalanceID, ParentTransaction: hold.TransactionID,
		Reference: model.GenerateUUIDWithSuffix("payment"), Amount: 1, Precision: 10, Currency: "USD",
		SkipQueue: true, AllowOverdraft: true,
	})
	require.NoError(t, err)
	committed, err := b.CommitInflightTransaction(ctx, hold.TransactionID, nil)
	require.NoError(t, err)
	require.Equal(t, "1000", committed.PreciseAmount.String())
}
