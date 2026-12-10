package blnk

import (
	"context"
	"errors"
	"math/big"
	"testing"

	"github.com/blnkfinance/blnk/database/mocks"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestBalanceLineageRejectsIncompleteProviderTotal(t *testing.T) {
	ds := new(mocks.MockDataSource)
	b := &Blnk{datasource: ds}
	main := &model.Balance{BalanceID: "main", TrackFundLineage: true}
	mappings := []model.LineageMapping{
		{Provider: "first", ShadowBalanceID: "shadow1"},
		{Provider: "second", ShadowBalanceID: "shadow2"},
	}
	failure := errors.New("provider balance unavailable")
	ds.On("GetBalanceByID", main.BalanceID, []string(nil), false).Return(main, nil).Once()
	ds.On("GetLineageMappings", mock.Anything, main.BalanceID).Return(mappings, nil).Once()
	ds.On("GetBalanceByIDLite", "shadow1").Return(&model.Balance{DebitBalance: big.NewInt(80), CreditBalance: big.NewInt(10)}, nil).Once()
	ds.On("GetBalanceByIDLite", "shadow2").Return((*model.Balance)(nil), failure).Once()

	lineage, err := b.GetBalanceLineage(context.Background(), main.BalanceID)
	require.ErrorIs(t, err, failure)
	require.Nil(t, lineage)
	ds.AssertExpectations(t)
}

func TestTransactionLineageDistinguishesEmptyShadowsFromReadFailure(t *testing.T) {
	for _, tc := range []struct {
		name    string
		readErr error
	}{
		{"no shadow rows", nil},
		{"failed shadow query", context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ds := new(mocks.MockDataSource)
			b := &Blnk{datasource: ds}
			txn := &model.Transaction{TransactionID: "payment"}
			ds.On("GetTransaction", mock.Anything, txn.TransactionID).Return(txn, nil).Once()
			ds.On("GetTransactionsByShadowFor", mock.Anything, txn.TransactionID).Return([]model.Transaction(nil), tc.readErr).Once()

			lineage, err := b.GetTransactionLineage(context.Background(), txn.TransactionID)
			if tc.readErr != nil {
				require.ErrorIs(t, err, tc.readErr)
				require.Nil(t, lineage)
			} else {
				require.NoError(t, err)
				require.Equal(t, txn.TransactionID, lineage.TransactionID)
				require.Empty(t, lineage.ShadowTransactions)
			}
			ds.AssertExpectations(t)
		})
	}
}
