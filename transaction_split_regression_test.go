package blnk

import (
	"context"
	"math/big"
	"testing"

	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func fundedSplitRegression(t *testing.T) (*Blnk, database.IDataSource, *model.Balance, []*model.Balance) {
	t.Helper()
	b, ds := newCoreTestBlnk(t)
	feeder, source := newBalancePair(t, ds)
	recordAppliedTxn(t, b, feeder.BalanceID, source.BalanceID, 1000)
	destinations := make([]*model.Balance, 3)
	for i := range destinations {
		created, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: "general_ledger_id"})
		require.NoError(t, err)
		destinations[i] = &created
	}
	return b, ds, source, destinations
}

func splitRegressionBalances(t *testing.T, ds database.IDataSource, source *model.Balance, destinations []*model.Balance) (*model.Balance, []*model.Balance) {
	t.Helper()
	sourceAfter, err := ds.GetBalanceByIDLite(source.BalanceID)
	require.NoError(t, err)
	destinationsAfter := make([]*model.Balance, len(destinations))
	for i, destination := range destinations {
		destinationsAfter[i], err = ds.GetBalanceByIDLite(destination.BalanceID)
		require.NoError(t, err)
	}
	return sourceAfter, destinationsAfter
}

func TestSplitTransactionRejectsCombinedOverAllocationBeforePosting(t *testing.T) {
	b, ds, source, destinations := fundedSplitRegression(t)
	txn := &model.Transaction{
		Source: source.BalanceID, Amount: 100, Precision: 100, Currency: "USD",
		Reference: model.GenerateUUIDWithSuffix("split_overallocated"), SkipQueue: true,
		Destinations: []model.Distribution{
			{Identifier: destinations[0].BalanceID, Distribution: "80"},
			{Identifier: destinations[1].BalanceID, Distribution: "80%"},
			{Identifier: destinations[2].BalanceID, Distribution: "left"},
		},
	}
	_, err := b.QueueTransaction(context.Background(), txn)
	require.Error(t, err, "fixed plus percentage allocations exceeding the parent must be rejected before posting")
	sourceAfter, destinationsAfter := splitRegressionBalances(t, ds, source, destinations)
	assert.Equal(t, "0", sourceAfter.DebitBalance.String(), "invalid split must not move any funds")
	for _, destination := range destinationsAfter {
		assert.Equal(t, "0", destination.CreditBalance.String())
	}
	children, err := ds.GetTransactionsByParent(context.Background(), txn.TransactionID, 100, 0)
	require.NoError(t, err)
	assert.Empty(t, children, "invalid split must not persist any children")
}

func TestSplitTransactionAccumulatesDuplicateRecipients(t *testing.T) {
	b, ds, source, destinations := fundedSplitRegression(t)
	txn := &model.Transaction{
		Source: source.BalanceID, Amount: 100, Precision: 100, Currency: "USD",
		Reference: model.GenerateUUIDWithSuffix("split_duplicate"), SkipQueue: true,
		Destinations: []model.Distribution{
			{Identifier: destinations[0].BalanceID, Distribution: "10"},
			{Identifier: destinations[0].BalanceID, Distribution: "20"},
			{Identifier: destinations[1].BalanceID, Distribution: "70"},
		},
	}
	_, err := b.QueueTransaction(context.Background(), txn)
	require.NoError(t, err)
	sourceAfter, destinationsAfter := splitRegressionBalances(t, ds, source, destinations)
	assert.Equal(t, "10000", sourceAfter.DebitBalance.String())
	assert.Equal(t, "3000", destinationsAfter[0].CreditBalance.String())
	assert.Equal(t, "7000", destinationsAfter[1].CreditBalance.String())
	children, err := ds.GetTransactionsByParent(context.Background(), txn.TransactionID, 100, 0)
	require.NoError(t, err)
	require.Len(t, children, 2, "each recipient must have exactly one persisted child")
	want := map[string]string{destinations[0].BalanceID: "3000", destinations[1].BalanceID: "7000"}
	for _, child := range children {
		assert.Equal(t, want[child.Destination], child.PreciseAmount.String())
	}
}

func TestSplitTransactionTinyAmountConservesParent(t *testing.T) {
	b, ds, source, destinations := fundedSplitRegression(t)
	txn := &model.Transaction{
		Source: source.BalanceID, PreciseAmount: big.NewInt(2), Precision: 100, Currency: "USD",
		Reference: model.GenerateUUIDWithSuffix("split_tiny"), SkipQueue: true,
		Destinations: []model.Distribution{
			{Identifier: destinations[0].BalanceID, Distribution: "33%"},
			{Identifier: destinations[1].BalanceID, Distribution: "33%"},
			{Identifier: destinations[2].BalanceID, Distribution: "34%"},
		},
	}
	_, err := b.QueueTransaction(context.Background(), txn)
	require.NoError(t, err)
	sourceAfter, destinationsAfter := splitRegressionBalances(t, ds, source, destinations)
	assert.Equal(t, StatusApplied, txn.Status)
	assert.Equal(t, "2", sourceAfter.DebitBalance.String())
	assert.Equal(t, "1", destinationsAfter[0].CreditBalance.String(), "largest remainder, ties in caller order")
	assert.Equal(t, "0", destinationsAfter[1].CreditBalance.String())
	assert.Equal(t, "1", destinationsAfter[2].CreditBalance.String(), "largest remainder goes first")
	children, err := ds.GetTransactionsByParent(context.Background(), txn.TransactionID, 100, 0)
	require.NoError(t, err)
	sum := new(big.Int)
	for _, child := range children {
		assert.GreaterOrEqual(t, child.PreciseAmount.Sign(), 0)
		sum.Add(sum, child.PreciseAmount)
	}
	assert.Equal(t, "2", sum.String(), "persisted children must conserve the parent amount")
}
