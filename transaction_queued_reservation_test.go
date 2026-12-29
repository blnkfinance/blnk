package blnk

import (
	"context"
	"testing"

	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

func TestQueuedChecksConsumeOnlyCurrentReservation(t *testing.T) {
	for _, tc := range []struct {
		name        string
		otherAmount float64
		inflight    bool
		wantError   bool
	}{
		{name: "single"},
		{name: "other payments remain reserved", otherAmount: 30},
		{name: "oversubscribed queue remains rejected", otherAmount: 50, wantError: true},
		{name: "reservation becomes inflight hold", inflight: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, ds := newCoreTestBlnk(t)
			feeder, source := newBalancePair(t, ds)
			_, destination := newBalancePair(t, ds)
			recordAppliedTxn(t, b, feeder.BalanceID, source.BalanceID, 100)
			b.Config().Transaction.EnableQueuedChecks = true
			b.Config().Transaction.EnableCoalescing = false
			ctx := context.Background()
			queue := func(amount float64, inflight bool) *model.Transaction {
				txn, err := b.QueueTransaction(ctx, &model.Transaction{
					Source: source.BalanceID, Destination: destination.BalanceID,
					Amount: amount, Precision: 100, Currency: "USD", Inflight: inflight,
					Reference: model.GenerateUUIDWithSuffix("reservation"),
				})
				require.NoError(t, err)
				return txn
			}
			pending := queue(60, tc.inflight)
			if tc.otherAmount > 0 {
				queue(tc.otherAmount, false)
			}
			_, err := b.ProcessQueuedTransaction(ctx, createQueueCopy(pending, pending.Reference), false)
			if tc.wantError {
				require.ErrorContains(t, err, "insufficient funds")
			} else {
				require.NoError(t, err)
			}
			after, err := ds.GetBalanceByID(source.BalanceID, nil, true)
			require.NoError(t, err)
			if tc.wantError {
				require.Equal(t, "10000", after.Balance.String())
				require.Equal(t, "11000", after.QueuedDebitBalance.String())
			} else if tc.inflight {
				require.Equal(t, "10000", after.Balance.String())
				require.Equal(t, "6000", after.InflightDebitBalance.String())
				require.Zero(t, after.QueuedDebitBalance.Sign())
			} else {
				require.Equal(t, "4000", after.Balance.String())
				require.Equal(t, int64(tc.otherAmount*100), after.QueuedDebitBalance.Int64())
			}
		})
	}
}

func TestQueuedChecksConsumeReservationsAcrossCoalescedBatch(t *testing.T) {
	b, ds := newCoreTestBlnk(t)
	feeder, source := newBalancePair(t, ds)
	_, destination := newBalancePair(t, ds)
	recordAppliedTxn(t, b, feeder.BalanceID, source.BalanceID, 100)
	b.Config().Transaction.EnableQueuedChecks = true
	ctx := context.Background()
	var batch []*model.Transaction
	for _, amount := range []float64{60, 40} {
		pending, err := b.QueueTransaction(ctx, &model.Transaction{
			Source: source.BalanceID, Destination: destination.BalanceID,
			Amount: amount, Precision: 100, Currency: "USD",
			Reference: model.GenerateUUIDWithSuffix("batch_reservation"),
		})
		require.NoError(t, err)
		batch = append(batch, createQueueCopy(pending, pending.Reference))
	}
	require.NoError(t, b.persistQueuedTransactionBatch(ctx, batch, nil))
	after, err := ds.GetBalanceByID(source.BalanceID, nil, true)
	require.NoError(t, err)
	require.Zero(t, after.Balance.Sign())
	require.Zero(t, after.QueuedDebitBalance.Sign())
	credited, err := ds.GetBalanceByIDLite(destination.BalanceID)
	require.NoError(t, err)
	require.Equal(t, "10000", credited.Balance.String())
}
