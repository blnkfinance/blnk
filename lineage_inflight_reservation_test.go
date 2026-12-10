package blnk

import (
	"context"
	"math/big"
	"testing"

	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

type lineageReservationFixture struct {
	b                   *Blnk
	ds                  database.IDataSource
	source, destination model.Balance
}

func newLineageReservationFixture(t *testing.T, strategy string) *lineageReservationFixture {
	t.Helper()
	b, ds := newCoreTestBlnk(t)
	identity, err := ds.CreateIdentity(model.Identity{
		FirstName: model.GenerateUUIDWithSuffix("lineage_reservation"), LastName: "Test", Category: "individual",
	})
	require.NoError(t, err)
	source, err := ds.CreateBalance(model.Balance{
		Currency: "USD", LedgerID: GeneralLedgerID, IdentityID: identity.IdentityID,
		TrackFundLineage: true, AllocationStrategy: strategy,
	})
	require.NoError(t, err)
	_, destination := newBalancePair(t, ds)
	f := &lineageReservationFixture{b: b, ds: ds, source: source, destination: *destination}
	f.deposit(t, "a", 50)
	f.deposit(t, "b", 50)
	return f
}

func (f *lineageReservationFixture) processOutbox(t *testing.T, transactionID string) {
	t.Helper()
	ctx := context.Background()
	work, err := f.ds.GetOutboxByTransactionID(ctx, transactionID)
	require.NoError(t, err)
	require.NotNil(t, work)
	require.NoError(t, f.b.ProcessLineageFromOutbox(ctx, *work))
	require.NoError(t, f.ds.MarkOutboxCompleted(ctx, work.ID))
}

func (f *lineageReservationFixture) deposit(t *testing.T, provider string, amount float64) {
	t.Helper()
	txn, err := f.b.QueueTransaction(context.Background(), &model.Transaction{
		Source: "@world", Destination: f.source.BalanceID, Amount: amount, Precision: 100, Currency: "USD",
		Reference: model.GenerateUUIDWithSuffix("reservation_deposit"), SkipQueue: true, AllowOverdraft: true,
		MetaData: map[string]interface{}{LineageProviderKey: provider},
	})
	require.NoError(t, err)
	f.processOutbox(t, txn.TransactionID)
}

func (f *lineageReservationFixture) debit(t *testing.T, amount float64, inflight bool) *model.Transaction {
	t.Helper()
	txn, err := f.b.QueueTransaction(context.Background(), &model.Transaction{
		Source: f.source.BalanceID, Destination: f.destination.BalanceID, Amount: amount, Precision: 100, Currency: "USD",
		Reference: model.GenerateUUIDWithSuffix("reservation_debit"), SkipQueue: true, Inflight: inflight,
	})
	require.NoError(t, err)
	f.processOutbox(t, txn.TransactionID)
	return txn
}

func (f *lineageReservationFixture) assertAllocations(t *testing.T, txn *model.Transaction, want map[string]string) {
	t.Helper()
	shadows, err := f.ds.GetTransactionsByShadowFor(context.Background(), txn.TransactionID)
	require.NoError(t, err)
	got := make(map[string]string, len(shadows))
	for _, shadow := range shadows {
		require.Equal(t, "release", shadow.MetaData["_lineage_type"])
		provider, ok := shadow.MetaData["_provider"].(string)
		require.True(t, ok)
		require.NotContains(t, got, provider, "each debit must release each provider only once")
		got[provider] = shadow.PreciseAmount.String()
	}
	require.Equal(t, want, got, "provider allocations must exclude funds reserved by earlier holds")
}

func (f *lineageReservationFixture) settle(t *testing.T, hold *model.Transaction, void bool) {
	t.Helper()
	ctx := context.Background()
	kind := model.LineageTypeShadowCommit
	var settlement *model.Transaction
	var err error
	if void {
		kind = model.LineageTypeShadowVoid
		settlement, err = f.b.VoidInflightTransaction(ctx, hold.TransactionID)
	} else {
		settlement, err = f.b.CommitInflightTransaction(ctx, hold.TransactionID, big.NewInt(0))
	}
	require.NoError(t, err)
	f.processOutbox(t, settlementShadowWork(hold.TransactionID, settlement, kind, nil).TransactionID)
}

func (f *lineageReservationFixture) assertSettledBalances(t *testing.T, mainBalance string, providerBalances map[string]string) {
	t.Helper()
	main, err := f.ds.GetBalanceByIDLite(f.source.BalanceID)
	require.NoError(t, err)
	require.Equal(t, mainBalance, main.Balance.String())
	require.Zero(t, main.InflightDebitBalance.Sign())
	mappings, err := f.ds.GetLineageMappings(context.Background(), f.source.BalanceID)
	require.NoError(t, err)
	require.Len(t, mappings, len(providerBalances))
	for _, mapping := range mappings {
		shadow, err := f.ds.GetBalanceByIDLite(mapping.ShadowBalanceID)
		require.NoError(t, err)
		require.Equal(t, providerBalances[mapping.Provider], shadow.Balance.String(), mapping.Provider)
		require.Zero(t, shadow.InflightCreditBalance.Sign(), "settlement must release every provider reservation")
		aggregate, err := f.ds.GetBalanceByIDLite(mapping.AggregateBalanceID)
		require.NoError(t, err)
		require.Equal(t, mainBalance, aggregate.Balance.String())
		require.Zero(t, aggregate.InflightDebitBalance.Sign())
	}
}

func TestLineageSequentialHoldsReserveDistinctProviders(t *testing.T) {
	for _, strategy := range []string{AllocationFIFO, AllocationLIFO} {
		t.Run(strategy, func(t *testing.T) {
			f := newLineageReservationFixture(t, strategy)
			firstProvider, secondProvider := "a", "b"
			if strategy == AllocationLIFO {
				firstProvider, secondProvider = secondProvider, firstProvider
			}
			first := f.debit(t, 50, true)
			f.assertAllocations(t, first, map[string]string{firstProvider: "5000"})
			second := f.debit(t, 50, true)
			f.assertAllocations(t, second, map[string]string{secondProvider: "5000"})
			f.settle(t, first, false)
			f.settle(t, second, false)
			f.assertSettledBalances(t, "0", map[string]string{"a": "0", "b": "0"})
		})
	}
}

func TestLineageDebitUsesOnlyUnreservedProviderFunds(t *testing.T) {
	f := newLineageReservationFixture(t, AllocationFIFO)
	hold := f.debit(t, 50, true)
	f.assertAllocations(t, hold, map[string]string{"a": "5000"})
	debit := f.debit(t, 50, false)
	f.assertAllocations(t, debit, map[string]string{"b": "5000"})
	f.settle(t, hold, false)
	f.assertSettledBalances(t, "0", map[string]string{"a": "0", "b": "0"})
}

func TestLineageProportionalDebitUsesUnreservedShares(t *testing.T) {
	f := newLineageReservationFixture(t, AllocationProp)
	hold := f.debit(t, 50, true)
	f.assertAllocations(t, hold, map[string]string{"a": "2500", "b": "2500"})
	// New funds change the providers' available proportions while the old
	// hold remains reserved: a has 75 available and b has 25 available.
	f.deposit(t, "a", 50)
	debit := f.debit(t, 100, false)
	f.assertAllocations(t, debit, map[string]string{"a": "7500", "b": "2500"})
	f.settle(t, hold, false)
	f.assertSettledBalances(t, "0", map[string]string{"a": "0", "b": "0"})
}

func TestLineageVoidMakesProviderFundsAvailableAgain(t *testing.T) {
	f := newLineageReservationFixture(t, AllocationFIFO)
	hold := f.debit(t, 50, true)
	beforeVoid := f.debit(t, 25, false)
	f.assertAllocations(t, beforeVoid, map[string]string{"b": "2500"})
	f.settle(t, hold, true)
	afterVoid := f.debit(t, 50, false)
	f.assertAllocations(t, afterVoid, map[string]string{"a": "5000"})
	f.assertSettledBalances(t, "2500", map[string]string{"a": "0", "b": "-2500"})
}

func TestSettledLineageDebitAfterSourceIdentityRename(t *testing.T) {
	f := newLineageReservationFixture(t, AllocationFIFO)
	ctx := context.Background()
	require.NoError(t, f.ds.UpdateIdentity(&model.Identity{IdentityID: f.source.IdentityID, FirstName: model.GenerateUUIDWithSuffix("renamed")}))

	debit := f.debit(t, 70, false)
	f.assertAllocations(t, debit, map[string]string{"a": "5000", "b": "2000"})
	mappings, err := f.ds.GetLineageMappings(ctx, f.source.BalanceID)
	require.NoError(t, err)
	require.Len(t, mappings, 2)
	aggregate, err := f.ds.GetBalanceByIDLite(mappings[0].AggregateBalanceID)
	require.NoError(t, err)
	require.Equal(t, "3000", aggregate.Balance.String())
}
