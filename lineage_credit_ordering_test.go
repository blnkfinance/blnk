package blnk

import (
	"context"
	"fmt"
	"math/big"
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

func TestLineageSettlementWaitsForInitialOutbox(t *testing.T) {
	for _, action := range []string{InflightActionCommit, InflightActionVoid} {
		t.Run(action, func(t *testing.T) {
			ctx := context.Background()
			b, ds := newCoreTestBlnk(t)
			destination := lineageCreditDestination(t, b)
			hold, err := b.QueueTransaction(ctx, &model.Transaction{
				Reference: model.GenerateUUIDWithSuffix("late_lineage"), Source: "@world", Destination: destination.BalanceID,
				Amount: 60, Precision: 100, Currency: "USD", AllowOverdraft: true, SkipQueue: true, Inflight: true,
				MetaData: map[string]interface{}{LineageProviderKey: "provider"},
			})
			require.NoError(t, err)
			initial, err := ds.GetOutboxByTransactionID(ctx, hold.TransactionID)
			require.NoError(t, err)
			require.NotNil(t, initial)
			var settlement *model.Transaction
			if action == InflightActionCommit {
				settlement, err = b.CommitInflightTransaction(ctx, hold.TransactionID, big.NewInt(0))
			} else {
				settlement, err = b.VoidInflightTransaction(ctx, hold.TransactionID)
			}
			require.NoError(t, err)
			workID := fmt.Sprintf("%s_%s", hold.TransactionID, model.LineageTypeShadowVoid)
			if action == InflightActionCommit {
				workID = fmt.Sprintf("%s_%s_%s", hold.TransactionID, settlement.TransactionID, model.LineageTypeShadowCommit)
			}
			work, err := ds.GetOutboxByTransactionID(ctx, workID)
			require.NoError(t, err)
			require.NotNil(t, work, "settling before initial lineage must retain shadow work")
			require.ErrorContains(t, b.ProcessLineageFromOutbox(ctx, *work), "pending")
			require.NoError(t, b.ProcessLineageFromOutbox(ctx, *initial))
			require.NoError(t, ds.MarkOutboxCompleted(ctx, initial.ID))
			require.NoError(t, b.ProcessLineageFromOutbox(ctx, *work))
			require.NoError(t, ds.MarkOutboxCompleted(ctx, work.ID))
			require.NoError(t, b.ProcessLineageFromOutbox(ctx, *work), "acknowledgement retry must be idempotent")
			mapping, err := ds.GetLineageMappingByProvider(ctx, destination.BalanceID, "provider")
			require.NoError(t, err)
			require.NotNil(t, mapping)
			main, err := ds.GetBalanceByIDLite(destination.BalanceID)
			require.NoError(t, err)
			aggregate, err := ds.GetBalanceByIDLite(mapping.AggregateBalanceID)
			require.NoError(t, err)
			require.Equal(t, main.Balance.String(), aggregate.Balance.String())
			require.Zero(t, aggregate.InflightCreditBalance.Sign(), "late shadow must not retain a stranded hold")
		})
	}
}
