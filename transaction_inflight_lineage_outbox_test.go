package blnk

import (
	"context"
	"fmt"
	"math/big"
	"testing"

	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

func TestParentedInflightCreatesInitialLineageOutbox(t *testing.T) {
	for _, tracked := range []string{"source", "destination"} {
		t.Run(tracked, func(t *testing.T) {
			b := &Blnk{}
			txn := &model.Transaction{
				TransactionID: "hold", ParentTransaction: "queued_or_void_parent", Reference: "hold_ref",
				Source: "source", Destination: "destination", Status: StatusQueued, Inflight: true,
				PreciseAmount: big.NewInt(6000), Amount: 60, Precision: 100, Currency: "USD",
				MetaData: map[string]interface{}{"inflight": true},
			}
			source := &model.Balance{BalanceID: txn.Source}
			destination := &model.Balance{BalanceID: txn.Destination}
			wantKind := model.LineageTypeDebit
			if tracked == "source" {
				source.TrackFundLineage = true
			} else {
				destination.TrackFundLineage = true
				txn.MetaData[LineageProviderKey] = "provider"
				wantKind = model.LineageTypeCredit
			}
			work, skip := b.buildTransactionExecutionWork(context.Background(), txn, source, destination)
			require.False(t, skip)
			require.Equal(t, StatusInflight, work.transaction.Status)
			require.NotNil(t, work.outbox, "a queued child or reopened hold still needs its initial lineage allocation")
			require.Equal(t, txn.TransactionID, work.outbox.TransactionID)
			require.Equal(t, wantKind, work.outbox.LineageType)
			require.True(t, work.outbox.Inflight)
		})
	}
}

func TestQueuedInflightLineagePersistsAndSettlesOnce(t *testing.T) {
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	destination := lineageCreditDestination(t, b)
	queued, err := b.QueueTransaction(ctx, &model.Transaction{
		Reference: model.GenerateUUIDWithSuffix("queued_hold"), Source: "@world", Destination: destination.BalanceID,
		Amount: 60, Precision: 100, Currency: "USD", AllowOverdraft: true, Inflight: true,
		MetaData: map[string]interface{}{LineageProviderKey: "provider"},
	})
	require.NoError(t, err)
	original, err := ds.GetTransaction(ctx, queued.TransactionID)
	require.NoError(t, err)
	hold, err := b.ProcessQueuedTransaction(ctx, queuedInflightCopy(original), false)
	require.NoError(t, err)
	require.Equal(t, StatusInflight, hold.Status)
	initial, err := ds.GetOutboxByTransactionID(ctx, hold.TransactionID)
	require.NoError(t, err)
	require.NotNil(t, initial, "the booked queued hold must atomically persist lineage recovery work")
	require.Equal(t, model.LineageTypeCredit, initial.LineageType)
	require.True(t, initial.Inflight)
	for attempt := 0; attempt < 2; attempt++ {
		require.NoError(t, b.ProcessLineageFromOutbox(ctx, *initial))
	}
	require.NoError(t, ds.MarkOutboxCompleted(ctx, initial.ID))
	mapping, err := ds.GetLineageMappingByProvider(ctx, destination.BalanceID, "provider")
	require.NoError(t, err)
	require.NotNil(t, mapping)
	aggregate, err := ds.GetBalanceByIDLite(mapping.AggregateBalanceID)
	require.NoError(t, err)
	require.Equal(t, "6000", aggregate.InflightCreditBalance.String())
	shadows, err := ds.GetTransactionsByShadowFor(ctx, hold.TransactionID)
	require.NoError(t, err)
	require.Len(t, shadows, 1, "initial outbox replay must not duplicate the shadow hold")

	committed, err := b.CommitInflightTransaction(ctx, queued.TransactionID, big.NewInt(2000))
	require.NoError(t, err)
	duplicateInitial, err := ds.GetOutboxByTransactionID(ctx, committed.TransactionID)
	require.NoError(t, err)
	require.Nil(t, duplicateInitial, "actual commits must settle existing shadows, not allocate again")
	workID := settlementShadowWork(hold.TransactionID, committed, model.LineageTypeShadowCommit, nil).TransactionID
	work, err := ds.GetOutboxByTransactionID(ctx, workID)
	require.NoError(t, err)
	require.NotNil(t, work)
	require.Equal(t, model.LineageTypeShadowCommit, work.LineageType)
	for attempt := 0; attempt < 2; attempt++ {
		require.NoError(t, b.ProcessLineageFromOutbox(ctx, *work))
	}
	main, err := ds.GetBalanceByIDLite(destination.BalanceID)
	require.NoError(t, err)
	aggregate, err = ds.GetBalanceByIDLite(mapping.AggregateBalanceID)
	require.NoError(t, err)
	shadow, err := ds.GetBalanceByIDLite(mapping.ShadowBalanceID)
	require.NoError(t, err)
	for _, balance := range []*model.Balance{main, aggregate} {
		require.Equal(t, "2000", balance.Balance.String())
		require.Equal(t, "4000", balance.InflightCreditBalance.String())
	}
	require.Equal(t, "-2000", shadow.Balance.String())
	require.Equal(t, "4000", shadow.InflightDebitBalance.String())
}

func TestRefundVoidRestoresLineageReservations(t *testing.T) {
	for _, skipQueue := range []bool{true, false} {
		t.Run(fmt.Sprintf("skip_queue=%t", skipQueue), func(t *testing.T) {
			ctx := context.Background()
			b, ds := newCoreTestBlnk(t)
			destination := lineageCreditDestination(t, b)
			hold, err := b.QueueTransaction(ctx, &model.Transaction{
				Reference: model.GenerateUUIDWithSuffix("refundable_hold"), Source: "@world", Destination: destination.BalanceID,
				Amount: 60, Precision: 100, Currency: "USD", AllowOverdraft: true, SkipQueue: true, Inflight: true,
				MetaData: map[string]interface{}{LineageProviderKey: "provider"},
			})
			require.NoError(t, err)
			initial, err := ds.GetOutboxByTransactionID(ctx, hold.TransactionID)
			require.NoError(t, err)
			require.NotNil(t, initial)
			require.NoError(t, b.ProcessLineageFromOutbox(ctx, *initial))
			require.NoError(t, ds.MarkOutboxCompleted(ctx, initial.ID))
			voided, err := b.VoidInflightTransaction(ctx, hold.TransactionID)
			require.NoError(t, err)
			mapping, err := ds.GetLineageMappingByProvider(ctx, destination.BalanceID, "provider")
			require.NoError(t, err)
			require.NotNil(t, mapping)
			aggregate, err := ds.GetBalanceByIDLite(mapping.AggregateBalanceID)
			require.NoError(t, err)
			require.Zero(t, aggregate.InflightCreditBalance.Sign(), "void must release the original shadow hold")

			refund, err := b.RefundTransaction(ctx, voided.TransactionID, skipQueue)
			require.NoError(t, err)
			if !skipQueue {
				original, err := ds.GetTransaction(ctx, refund.TransactionID)
				require.NoError(t, err)
				refund, err = b.ProcessQueuedTransaction(ctx, queuedInflightCopy(original), false)
				require.NoError(t, err)
			}
			require.Equal(t, StatusInflight, refund.Status)
			restoredWork, err := ds.GetOutboxByTransactionID(ctx, refund.TransactionID)
			require.NoError(t, err)
			require.NotNil(t, restoredWork, "reopening the main hold must durably schedule its shadow reservations")
			require.Equal(t, model.LineageTypeCredit, restoredWork.LineageType)
			require.True(t, restoredWork.Inflight)
			for attempt := 0; attempt < 2; attempt++ {
				require.NoError(t, b.ProcessLineageFromOutbox(ctx, *restoredWork))
			}
			require.NoError(t, ds.MarkOutboxCompleted(ctx, restoredWork.ID))
			main, err := ds.GetBalanceByIDLite(destination.BalanceID)
			require.NoError(t, err)
			aggregate, err = ds.GetBalanceByIDLite(mapping.AggregateBalanceID)
			require.NoError(t, err)
			shadow, err := ds.GetBalanceByIDLite(mapping.ShadowBalanceID)
			require.NoError(t, err)
			for _, balance := range []*model.Balance{main, aggregate} {
				require.Zero(t, balance.Balance.Sign(), "reopening a hold must not settle money")
				require.Equal(t, "6000", balance.InflightCreditBalance.String())
			}
			require.Zero(t, shadow.Balance.Sign())
			require.Equal(t, "6000", shadow.InflightDebitBalance.String())
			shadows, err := ds.GetTransactionsByShadowFor(ctx, refund.TransactionID)
			require.NoError(t, err)
			require.Len(t, shadows, 1, "replayed refund lineage work must restore exactly one hold")
		})
	}
}
