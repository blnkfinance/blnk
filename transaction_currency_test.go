/*
Copyright 2024 Blnk Finance Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package blnk

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/blnkfinance/blnk/config"
	dbmocks "github.com/blnkfinance/blnk/database/mocks"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func currencyTestBalance(id, currency string) *model.Balance {
	return &model.Balance{BalanceID: id, Currency: currency}
}

func TestCheckTransactionCurrency(t *testing.T) {
	usd := currencyTestBalance("bln_usd", "USD")
	ngn := currencyTestBalance("bln_ngn", "NGN")

	tests := []struct {
		name      string
		status    string
		currency  string
		src, dest *model.Balance
		wantErr   bool
	}{
		{"match", StatusQueued, "USD", usd, currencyTestBalance("bln_usd2", "USD"), false},
		{"source mismatch", StatusQueued, "USD", ngn, usd, true},
		{"destination mismatch", StatusQueued, "USD", usd, ngn, true},
		{"inflight mismatch", StatusInflight, "USD", usd, ngn, true},
		{"commit mismatch", StatusCommit, "USD", usd, ngn, true},
		{"applied mismatch", StatusApplied, "USD", usd, ngn, true},
		{"void is exempt so a hold can always be released", StatusVoid, "USD", usd, ngn, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := checkTransactionUnits(&model.Transaction{Status: tt.status, Currency: tt.currency}, tt.src, tt.dest)
			if tt.wantErr {
				assert.ErrorIs(t, err, model.ErrCurrencyMismatch)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestApplyTransactionToBalancesRejectsCurrencyMismatch(t *testing.T) {
	l := &Blnk{}

	t.Run("apply leaves both balances untouched", func(t *testing.T) {
		source := &model.Balance{BalanceID: "bln_src", Currency: "NGN"}
		destination := &model.Balance{BalanceID: "bln_dst", Currency: "USD"}
		txn := &model.Transaction{Status: StatusApplied, Currency: "USD", Amount: 10, Precision: 100, AllowOverdraft: true}

		err := l.applyTransactionToBalances(context.Background(), []*model.Balance{source, destination}, txn)

		require.ErrorIs(t, err, model.ErrCurrencyMismatch)
		assert.Nil(t, source.Balance)
		assert.Nil(t, destination.Balance)
	})

	t.Run("a matching currency applies", func(t *testing.T) {
		source := &model.Balance{BalanceID: "bln_src", Currency: "USD"}
		destination := &model.Balance{BalanceID: "bln_dst", Currency: "USD"}
		txn := &model.Transaction{Status: StatusApplied, Currency: "USD", Amount: 10, Precision: 100, AllowOverdraft: true}

		require.NoError(t, l.applyTransactionToBalances(context.Background(), []*model.Balance{source, destination}, txn))
		assert.Equal(t, "1000", destination.Balance.String())
	})
}

func TestGetSourceAndDestinationRejectsCurrencyMismatch(t *testing.T) {
	ds := new(dbmocks.MockDataSource)
	l := &Blnk{datasource: ds, config: &config.Configuration{}}

	ds.On("GetBalanceByIDLite", "bln_src").Return(currencyTestBalance("bln_src", "USD"), nil)
	ds.On("GetBalanceByIDLite", "bln_dst").Return(currencyTestBalance("bln_dst", "NGN"), nil)

	_, _, err := l.getSourceAndDestination(context.Background(), &model.Transaction{
		Source: "bln_src", Destination: "bln_dst", Currency: "USD", Status: StatusQueued,
	})
	require.ErrorIs(t, err, model.ErrCurrencyMismatch)
}

func TestValidateTransactionCurrencies(t *testing.T) {
	newBlnk := func() (*Blnk, *dbmocks.MockDataSource) {
		ds := new(dbmocks.MockDataSource)
		ds.On("GetBalanceByIDLite", "bln_usd_a").Return(currencyTestBalance("bln_usd_a", "USD"), nil)
		ds.On("GetBalanceByIDLite", "bln_usd_b").Return(currencyTestBalance("bln_usd_b", "USD"), nil)
		ds.On("GetBalanceByIDLite", "bln_ngn").Return(currencyTestBalance("bln_ngn", "NGN"), nil)
		ds.On("GetBalanceByIDLite", "bln_missing").Return((*model.Balance)(nil), errors.New("balance not found"))
		return &Blnk{datasource: ds}, ds
	}
	ctx := context.Background()

	t.Run("matching balances pass", func(t *testing.T) {
		l, _ := newBlnk()
		assert.NoError(t, l.validateTransactionUnits(ctx, &model.Transaction{Source: "bln_usd_a", Destination: "bln_usd_b", Currency: "USD"}))
	})

	t.Run("source mismatch", func(t *testing.T) {
		l, _ := newBlnk()
		err := l.validateTransactionUnits(ctx, &model.Transaction{Source: "bln_ngn", Destination: "bln_usd_b", Currency: "USD"})
		require.ErrorIs(t, err, model.ErrCurrencyMismatch)
		assert.Contains(t, err.Error(), "source balance bln_ngn")
	})

	t.Run("destination mismatch", func(t *testing.T) {
		l, _ := newBlnk()
		err := l.validateTransactionUnits(ctx, &model.Transaction{Source: "bln_usd_a", Destination: "bln_ngn", Currency: "USD"})
		require.ErrorIs(t, err, model.ErrCurrencyMismatch)
		assert.Contains(t, err.Error(), "destination balance bln_ngn")
	})

	t.Run("an indicator is checked for precision and a missing one matches", func(t *testing.T) {
		l, ds := newBlnk()
		world := currencyTestBalance("bln_world", "NGN")
		world.Precision = 100
		ds.On("GetBalanceByIndicator", "@World", "NGN").Return(world, nil)
		ds.On("GetBalanceByIndicator", "@Fees", "NGN").Return((*model.Balance)(nil), errors.New("not found"))
		txn := &model.Transaction{Source: "@World", Destination: "@Fees", Currency: "NGN", Precision: 100}
		require.NoError(t, l.validateTransactionUnits(ctx, txn))
		txn.Precision = 1000
		require.ErrorIs(t, l.validateTransactionUnits(ctx, txn), model.ErrPrecisionMismatch)
	})

	t.Run("an unreadable balance is left to the normal path", func(t *testing.T) {
		l, _ := newBlnk()
		assert.NoError(t, l.validateTransactionUnits(ctx, &model.Transaction{Source: "bln_missing", Destination: "bln_usd_b", Currency: "USD"}))
	})

	t.Run("every destination of a split is checked", func(t *testing.T) {
		l, _ := newBlnk()
		err := l.validateTransactionUnits(ctx, &model.Transaction{
			Source: "bln_usd_a", Currency: "USD",
			Destinations: []model.Distribution{{Identifier: "bln_usd_b"}, {Identifier: "bln_ngn"}},
		})
		require.ErrorIs(t, err, model.ErrCurrencyMismatch)
	})

	t.Run("every source of a split is checked", func(t *testing.T) {
		l, _ := newBlnk()
		err := l.validateTransactionUnits(ctx, &model.Transaction{
			Destination: "bln_usd_b", Currency: "USD",
			Sources: []model.Distribution{{Identifier: "bln_usd_a"}, {Identifier: "bln_ngn"}},
		})
		require.ErrorIs(t, err, model.ErrCurrencyMismatch)
	})

	t.Run("a batch names the failing item and reads each balance once", func(t *testing.T) {
		l, ds := newBlnk()
		err := l.validateTransactionUnits(ctx,
			&model.Transaction{Source: "bln_usd_a", Destination: "bln_usd_b", Currency: "USD"},
			&model.Transaction{Source: "bln_usd_a", Destination: "bln_usd_b", Currency: "USD"},
			&model.Transaction{Source: "bln_usd_a", Destination: "bln_ngn", Currency: "USD"},
		)
		require.ErrorIs(t, err, model.ErrCurrencyMismatch)
		assert.Contains(t, err.Error(), "transactions[2]")
		ds.AssertNumberOfCalls(t, "GetBalanceByIDLite", 3)
	})
}

// A mismatch will not fix itself on a retry, so recovery rejects the stuck
// transaction instead of leaving it QUEUED to be replayed forever.
func TestProcessStuckTransaction_RejectsOnCurrencyMismatch(t *testing.T) {
	mismatch := fmt.Errorf("failed to apply transaction to balances: %w",
		model.CheckCurrencyMatch("USD", currencyTestBalance("bln_src", "USD"), currencyTestBalance("bln_dst", "NGN")))

	mockDS := &dbmocks.MockDataSource{}
	blnk := &Blnk{datasource: mockDS}
	processor := NewQueuedTransactionRecoveryProcessor(blnk)
	processor.processQueuedTransaction = func(ctx context.Context, txn *model.Transaction, hotLane bool) (transactionExecutionResult, error) {
		return transactionExecutionResult{}, mismatch
	}

	var recorded *model.Transaction
	mockDS.On("RecordTransaction", mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			recorded = args.Get(1).(*model.Transaction)
		}).
		Return(&model.Transaction{}, errors.New("db unavailable")).Once()

	err := processor.processStuckTransaction(context.Background(), positiveStuckTxn())

	require.Error(t, err)
	assert.Contains(t, err.Error(), "db unavailable", "only a failed reject write is returned")
	require.NotNil(t, recorded, "a mismatched transaction is rejected, not left QUEUED")
	assert.Equal(t, StatusRejected, recorded.Status)
	mockDS.AssertNotCalled(t, "UpdateTransactionMetadata", mock.Anything, mock.Anything, mock.Anything)
}
