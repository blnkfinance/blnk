package blnk

import (
	"context"
	"fmt"
	"math/big"
	"testing"

	"github.com/blnkfinance/blnk/database/mocks"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestTrackedLineageTransferCreditsDestinationOnce(t *testing.T) {
	for _, inflight := range []bool{false, true} {
		t.Run(fmt.Sprintf("inflight=%t", inflight), func(t *testing.T) {
			ctx := context.Background()
			b, ds := newCoreTestBlnk(t)
			tracked := func() model.Balance {
				identity, err := ds.CreateIdentity(model.Identity{FirstName: model.GenerateUUIDWithSuffix("lineage"), LastName: "Transfer", Category: "individual"})
				require.NoError(t, err)
				balance, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: GeneralLedgerID, IdentityID: identity.IdentityID, TrackFundLineage: true, AllocationStrategy: AllocationFIFO})
				require.NoError(t, err)
				return balance
			}
			source, destination := tracked(), tracked()
			deposit, err := b.QueueTransaction(ctx, &model.Transaction{Reference: model.GenerateUUIDWithSuffix("deposit"), Source: "@world", Destination: source.BalanceID,
				Amount: 100, Precision: 100, Currency: "USD", SkipQueue: true, AllowOverdraft: true, MetaData: map[string]interface{}{LineageProviderKey: "provider"}})
			require.NoError(t, err)
			initial, err := ds.GetOutboxByTransactionID(ctx, deposit.TransactionID)
			require.NoError(t, err)
			require.NotNil(t, initial)
			require.NoError(t, b.ProcessLineageFromOutbox(ctx, *initial))
			require.NoError(t, ds.MarkOutboxCompleted(ctx, initial.ID))
			transfer, err := b.QueueTransaction(ctx, &model.Transaction{Reference: model.GenerateUUIDWithSuffix("transfer"), Source: source.BalanceID, Destination: destination.BalanceID,
				Amount: 40, Precision: 100, Currency: "USD", SkipQueue: true, Inflight: inflight, MetaData: map[string]interface{}{LineageProviderKey: "provider"}})
			require.NoError(t, err)
			entry, err := ds.GetOutboxByTransactionID(ctx, transfer.TransactionID)
			require.NoError(t, err)
			require.NotNil(t, entry)
			for attempt := 0; attempt < 2; attempt++ {
				require.NoError(t, b.ProcessLineageFromOutbox(ctx, *entry))
				mappings, err := ds.GetLineageMappings(ctx, destination.BalanceID)
				require.NoError(t, err)
				require.Len(t, mappings, 1)
				aggregate, err := ds.GetBalanceByIDLite(mappings[0].AggregateBalanceID)
				require.NoError(t, err)
				main, err := ds.GetBalanceByIDLite(destination.BalanceID)
				require.NoError(t, err)
				require.Equal(t, main.Balance.String(), aggregate.Balance.String(), "provider metadata must not create a second destination credit")
				require.Equal(t, main.InflightCreditBalance.String(), aggregate.InflightCreditBalance.String())
				shadows, err := ds.GetTransactionsByShadowFor(ctx, transfer.TransactionID)
				require.NoError(t, err)
				require.Len(t, shadows, 2, "one release and one receive, including on replay")
			}
		})
	}
}

func TestLineageDebitRejectsUnrelatedReleaseReferences(t *testing.T) {
	for _, change := range []struct {
		name   string
		mutate func(*model.Transaction)
	}{
		{"parent", func(txn *model.Transaction) { txn.MetaData["_shadow_for"] = "other-parent" }},
		{"source", func(txn *model.Transaction) { txn.Source = "other-aggregate" }},
		{"destination", func(txn *model.Transaction) { txn.Destination = "other-shadow" }},
		{"currency", func(txn *model.Transaction) { txn.Currency = "EUR" }},
		{"provider", func(txn *model.Transaction) { txn.MetaData["_provider"] = "other-provider" }},
		{"type", func(txn *model.Transaction) { txn.MetaData["_lineage_type"] = "credit" }},
		{"main balance", func(txn *model.Transaction) { txn.MetaData["_main_balance"] = "other-main" }},
		{"missing metadata", func(txn *model.Transaction) { txn.MetaData = nil }},
	} {
		t.Run(change.name, func(t *testing.T) {
			txn := &model.Transaction{TransactionID: "parent", Reference: "transfer", Source: "main", Currency: "USD", PreciseAmount: big.NewInt(40)}
			mapping := model.LineageMapping{BalanceID: "main", Provider: "provider", ShadowBalanceID: "shadow", AggregateBalanceID: "aggregate"}
			prior := model.Transaction{TransactionID: "release", Source: "aggregate", Destination: "shadow", Currency: "USD", PreciseAmount: big.NewInt(40), Status: StatusApplied,
				MetaData: map[string]interface{}{"_shadow_for": "parent", "_provider": "provider", "_lineage_type": "release", "_main_balance": "main"}}
			change.mutate(&prior)
			for _, processing := range []bool{false, true} {
				ds := new(mocks.MockDataSource)
				ds.On("TransactionExistsByRef", mock.Anything, "transfer_release_provider").Return(true, nil).Once()
				ds.On("GetTransactionByRef", mock.Anything, "transfer_release_provider").Return(prior, nil).Once()
				b := &Blnk{datasource: ds}
				if processing {
					err := b.processAllocations(context.Background(), txn, []Allocation{{BalanceID: "shadow", Amount: big.NewInt(40)}}, []model.LineageMapping{mapping}, &model.Balance{BalanceID: "main"}, nil, nil, nil)
					require.Error(t, err, "a collided release must not authorize destination movement")
				} else {
					_, _, err := b.priorLineageReleases(context.Background(), txn, []model.LineageMapping{mapping})
					require.Error(t, err, "a collided reference must not count as already-released funds")
				}
				ds.AssertExpectations(t)
			}
		})
	}
}
