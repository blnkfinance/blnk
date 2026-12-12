package blnk

import (
	"context"
	"fmt"
	"testing"

	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

func TestRefundRestoresOriginalProviderSharesIssue476(t *testing.T) {
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	source := lineageCreditDestination(t, b)
	_, destination := newBalancePair(t, ds)
	for i, amount := range []float64{60, 40} {
		deposit, err := b.QueueTransaction(ctx, &model.Transaction{Source: "@world", Destination: source.BalanceID, Reference: model.GenerateUUIDWithSuffix("issue476_deposit"), Amount: amount, Precision: 100, Currency: "USD", AllowOverdraft: true, SkipQueue: true, MetaData: map[string]interface{}{LineageProviderKey: fmt.Sprintf("p%d", i)}})
		require.NoError(t, err)
		outbox, err := ds.GetOutboxByTransactionID(ctx, deposit.TransactionID)
		require.NoError(t, err)
		require.NotNil(t, outbox)
		require.NoError(t, b.ProcessLineageFromOutbox(ctx, *outbox))
		require.NoError(t, ds.MarkOutboxCompleted(ctx, outbox.ID))
	}
	debit, err := b.QueueTransaction(ctx, &model.Transaction{Source: source.BalanceID, Destination: destination.BalanceID, Reference: model.GenerateUUIDWithSuffix("issue476_debit"), Amount: 80, Precision: 100, Currency: "USD", SkipQueue: true})
	require.NoError(t, err)
	outbox, err := ds.GetOutboxByTransactionID(ctx, debit.TransactionID)
	require.NoError(t, err)
	require.NotNil(t, outbox)
	require.NoError(t, b.ProcessLineageFromOutbox(ctx, *outbox))
	require.NoError(t, ds.MarkOutboxCompleted(ctx, outbox.ID))
	refund, err := b.RefundTransaction(ctx, debit.TransactionID, true)
	require.NoError(t, err)
	require.Equal(t, "10000", balanceOf(t, ds, source.BalanceID))
	outbox, err = ds.GetOutboxByTransactionID(ctx, refund.TransactionID)
	require.NoError(t, err)
	require.NotNil(t, outbox, "a refund must schedule restoration of provider shares")
	require.NoError(t, b.ProcessLineageFromOutbox(ctx, *outbox))
	mappings, err := ds.GetLineageMappings(ctx, source.BalanceID)
	require.NoError(t, err)
	require.Len(t, mappings, 2)
	want := map[string]string{"p0": "-6000", "p1": "-4000"}
	for _, mapping := range mappings {
		shadow, err := ds.GetBalanceByIDLite(mapping.ShadowBalanceID)
		require.NoError(t, err)
		require.Equal(t, want[mapping.Provider], shadow.Balance.String())
	}
}
