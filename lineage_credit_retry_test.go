package blnk

import (
	"context"
	"errors"
	"math/big"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/database/mocks"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func newLineageCreditMock(t *testing.T) (*Blnk, *mocks.MockDataSource, *model.Transaction, *model.Balance) {
	t.Helper()
	server := miniredis.RunT(t)
	previous := config.ConfigStore.Load()
	configuration := &config.Configuration{
		Redis:       config.RedisConfig{Dns: server.Addr()},
		Transaction: config.TransactionConfig{LockDuration: time.Second},
	}
	config.ConfigStore.Store(configuration)
	if previous != nil {
		t.Cleanup(func() { config.ConfigStore.Store(previous) })
	}
	ds := new(mocks.MockDataSource)
	b, err := NewBlnk(ds)
	require.NoError(t, err)
	t.Cleanup(func() { _ = b.Close() })
	txn := &model.Transaction{TransactionID: "parent", Reference: "deposit", PreciseAmount: big.NewInt(6000), Amount: 60, Precision: 100, Currency: "USD"}
	destination := &model.Balance{BalanceID: "main", IdentityID: "identity", Currency: "USD", TrackFundLineage: true}
	return b, ds, txn, destination
}

func creditShadow(parent *model.Transaction) model.Transaction {
	return model.Transaction{TransactionID: "credit-shadow", Source: "shadow", Destination: "aggregate", Currency: "USD",
		PreciseAmount: new(big.Int).Set(parent.PreciseAmount), Status: StatusApplied,
		MetaData: map[string]interface{}{"_shadow_for": parent.TransactionID, "_provider": "provider", "_lineage_type": "credit", "_main_balance": "main"}}
}

func expectExistingCreditBalances(ds *mocks.MockDataSource) {
	ds.On("GetLineageMappings", mock.Anything, "main").Return([]model.LineageMapping(nil), nil)
	ds.On("GetIdentityByID", "identity").Return(&model.Identity{IdentityID: "identity"}, nil)
	ds.On("GetBalanceByIndicator", "@provider_identity_lineage", "USD").Return(&model.Balance{BalanceID: "shadow"}, nil)
	ds.On("GetBalanceByIndicator", "@identity_lineage", "USD").Return(&model.Balance{BalanceID: "aggregate"}, nil)
}

func TestLineageCreditRetryRepairsMappingWithoutReposting(t *testing.T) {
	b, ds, txn, destination := newLineageCreditMock(t)
	expectExistingCreditBalances(ds)
	ds.On("TransactionExistsByRef", mock.Anything, "deposit_shadow_provider").Return(true, nil)
	ds.On("GetTransactionByRef", mock.Anything, "deposit_shadow_provider").Return(creditShadow(txn), nil)
	wantMapping := model.LineageMapping{BalanceID: "main", Provider: "provider", ShadowBalanceID: "shadow", AggregateBalanceID: "aggregate", IdentityID: "identity"}
	ds.On("UpsertLineageMapping", mock.Anything, wantMapping).Return(errors.New("mapping temporarily unavailable")).Once()
	ds.On("UpsertLineageMapping", mock.Anything, wantMapping).Return(nil).Once()
	require.ErrorContains(t, b.processLineageCredit(context.Background(), txn, destination, "provider"), "mapping temporarily unavailable")
	require.NoError(t, b.processLineageCredit(context.Background(), txn, destination, "provider"))
	ds.AssertNotCalled(t, "RecordTransactionWithBalancesAndOutbox", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
	ds.AssertExpectations(t)
}

func TestLineageCreditRetryRejectsUnrelatedOrUnpostedReference(t *testing.T) {
	for _, change := range []struct {
		name   string
		mutate func(*model.Transaction)
	}{
		{"wrong parent", func(txn *model.Transaction) { txn.MetaData["_shadow_for"] = "someone-else" }},
		{"wrong amount", func(txn *model.Transaction) { txn.PreciseAmount = big.NewInt(1) }},
		{"wrong source", func(txn *model.Transaction) { txn.Source = "other-shadow" }},
		{"wrong destination", func(txn *model.Transaction) { txn.Destination = "other-aggregate" }},
		{"wrong currency", func(txn *model.Transaction) { txn.Currency = "EUR" }},
		{"wrong provider", func(txn *model.Transaction) { txn.MetaData["_provider"] = "other-provider" }},
		{"wrong type", func(txn *model.Transaction) { txn.MetaData["_lineage_type"] = "receive" }},
		{"wrong main balance", func(txn *model.Transaction) { txn.MetaData["_main_balance"] = "other-main" }},
		{"rejected", func(txn *model.Transaction) { txn.Status = StatusRejected }},
		{"queued", func(txn *model.Transaction) { txn.Status = StatusQueued }},
	} {
		t.Run(change.name, func(t *testing.T) {
			b, ds, txn, destination := newLineageCreditMock(t)
			expectExistingCreditBalances(ds)
			prior := creditShadow(txn)
			change.mutate(&prior)
			ds.On("TransactionExistsByRef", mock.Anything, "deposit_shadow_provider").Return(true, nil)
			ds.On("GetTransactionByRef", mock.Anything, "deposit_shadow_provider").Return(prior, nil)
			require.ErrorContains(t, b.processLineageCredit(context.Background(), txn, destination, "provider"), "does not match")
			ds.AssertNotCalled(t, "UpsertLineageMapping", mock.Anything, mock.Anything)
			ds.AssertExpectations(t)
		})
	}
}

func TestLineageCreditRetryRetainsInflightHold(t *testing.T) {
	for _, status := range []string{StatusInflight, StatusApplied} {
		t.Run(status, func(t *testing.T) {
			b, ds, txn, destination := newLineageCreditMock(t)
			txn.Inflight = true
			expectExistingCreditBalances(ds)
			prior := creditShadow(txn)
			prior.Status = status
			ds.On("TransactionExistsByRef", mock.Anything, "deposit_shadow_provider").Return(true, nil)
			ds.On("GetTransactionByRef", mock.Anything, "deposit_shadow_provider").Return(prior, nil)
			if status == StatusInflight {
				ds.On("UpsertLineageMapping", mock.Anything, mock.MatchedBy(func(mapping model.LineageMapping) bool {
					return mapping.BalanceID == destination.BalanceID && mapping.ShadowBalanceID == prior.Source
				})).Return(nil).Once()
				require.NoError(t, b.processLineageCredit(context.Background(), txn, destination, "provider"))
			} else {
				require.ErrorContains(t, b.processLineageCredit(context.Background(), txn, destination, "provider"), "does not match")
				ds.AssertNotCalled(t, "UpsertLineageMapping", mock.Anything, mock.Anything)
			}
			ds.AssertNotCalled(t, "RecordTransactionWithBalancesAndOutbox", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
			ds.AssertExpectations(t)
		})
	}
}
