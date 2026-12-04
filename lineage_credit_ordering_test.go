package blnk

import (
	"context"
	"testing"

	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

func lineageCreditDestination(t *testing.T, b *Blnk) model.Balance {
	t.Helper()
	identity, err := b.datasource.CreateIdentity(model.Identity{FirstName: model.GenerateUUIDWithSuffix("credit_retry"), LastName: "Test", Category: "individual"})
	require.NoError(t, err)
	balance, err := b.datasource.CreateBalance(model.Balance{Currency: "USD", LedgerID: GeneralLedgerID, IdentityID: identity.IdentityID, TrackFundLineage: true})
	require.NoError(t, err)
	return balance
}

func TestLineageCreditMappingFailureRemainsRetryable(t *testing.T) {
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	destination := lineageCreditDestination(t, b)
	deposit, err := b.QueueTransaction(ctx, &model.Transaction{
		Reference: model.GenerateUUIDWithSuffix("deposit"), Source: "@world", Destination: destination.BalanceID,
		Amount: 60, Precision: 100, Currency: "USD", AllowOverdraft: true, SkipQueue: true,
		MetaData: map[string]interface{}{LineageProviderKey: "provider"},
	})
	require.NoError(t, err)
	entry, err := ds.GetOutboxByTransactionID(ctx, deposit.TransactionID)
	require.NoError(t, err)
	require.NotNil(t, entry)
	b.datasource = &lineageRetryFailureDatasource{IDataSource: ds, failMapping: true, mappingBalanceID: destination.BalanceID, mappingProvider: "provider"}
	firstErr := b.ProcessLineageFromOutbox(ctx, *entry)
	require.ErrorContains(t, firstErr, "injected destination lineage mapping failure")
	require.NoError(t, ds.MarkOutboxFailed(ctx, entry.ID, firstErr.Error()))
	shadows, err := ds.GetTransactionsByShadowFor(ctx, deposit.TransactionID)
	require.NoError(t, err)
	require.Len(t, shadows, 1)
	mapping, err := ds.GetLineageMappingByProvider(ctx, destination.BalanceID, "provider")
	require.NoError(t, err)
	require.Nil(t, mapping)
	require.NoError(t, b.ProcessLineageFromOutbox(ctx, *entry))
	require.NoError(t, ds.MarkOutboxCompleted(ctx, entry.ID))
	require.NoError(t, b.ProcessLineageFromOutbox(ctx, *entry))
	mapping, err = ds.GetLineageMappingByProvider(ctx, destination.BalanceID, "provider")
	require.NoError(t, err)
	require.NotNil(t, mapping)
	shadows, err = ds.GetTransactionsByShadowFor(ctx, deposit.TransactionID)
	require.NoError(t, err)
	require.Len(t, shadows, 1, "retries must never duplicate the shadow credit")
	aggregate, err := ds.GetBalanceByIDLite(mapping.AggregateBalanceID)
	require.NoError(t, err)
	require.Equal(t, "6000", aggregate.Balance.String())
}
