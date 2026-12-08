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
	"math/big"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type currencyIntegration struct {
	blnk *Blnk
	ds   database.IDataSource
	usdA *model.Balance // funded
	usdB *model.Balance
	ngn  *model.Balance
}

func newCurrencyIntegration(t *testing.T, coalescing bool) *currencyIntegration {
	t.Helper()
	if testing.Short() {
		t.Skip("Skipping currency integration test in short mode")
	}

	cnf := &config.Configuration{
		Redis:      config.RedisConfig{Dns: "localhost:6379"},
		DataSource: config.DataSourceConfig{Dns: "postgres://postgres:password@localhost:5432/blnk?sslmode=disable"},
		Queue: config.QueueConfig{
			WebhookQueue:     "webhook_queue_test",
			IndexQueue:       "index_queue_test",
			TransactionQueue: "transaction_queue_test",
			NumberOfQueues:   1,
		},
		Server: config.ServerConfig{SecretKey: "test-secret"},
		Transaction: config.TransactionConfig{
			BatchSize:        100,
			MaxQueueSize:     1000,
			LockDuration:     30 * time.Second,
			IndexQueuePrefix: "test_index",
			EnableCoalescing: coalescing,
		},
	}
	config.ConfigStore.Store(cnf)

	ds, err := database.NewDataSource(cnf)
	require.NoError(t, err)
	blnk, err := NewBlnk(ds)
	require.NoError(t, err)

	create := func(currency string) *model.Balance {
		balance, err := ds.CreateBalance(model.Balance{Currency: currency, LedgerID: GeneralLedgerID})
		require.NoError(t, err)
		return &balance
	}
	f := &currencyIntegration{blnk: blnk, ds: ds, usdA: create("USD"), usdB: create("USD"), ngn: create("NGN")}

	_, err = blnk.QueueTransaction(context.Background(), &model.Transaction{
		Reference:      "fund_" + model.GenerateUUIDWithSuffix("ref"),
		Source:         "@World",
		Destination:    f.usdA.BalanceID,
		Amount:         500,
		Precision:      100,
		Currency:       "USD",
		AllowOverdraft: true,
		SkipQueue:      true,
	})
	require.NoError(t, err)
	return f
}

func (f *currencyIntegration) balance(t *testing.T, id string) *big.Int {
	t.Helper()
	balance, err := f.ds.GetBalanceByIDLite(id)
	require.NoError(t, err)
	return balance.Balance
}

func (f *currencyIntegration) queuedCopy(source, destination, currency string) *model.Transaction {
	return &model.Transaction{
		TransactionID: model.GenerateUUIDWithSuffix("txn"),
		Reference:     "cur_q_" + model.GenerateUUIDWithSuffix("ref"),
		Source:        source,
		Destination:   destination,
		Amount:        10,
		Precision:     100,
		Currency:      currency,
		Status:        StatusQueued,
	}
}

// The API refuses a mismatch before queueing. These tests cover the worker
// side, which is the safety net for work queued by an older version or
// replayed by queue recovery.
func TestProcessQueuedTransactionRejectsCurrencyMismatch(t *testing.T) {
	for _, coalescing := range []bool{false, true} {
		name := "single path"
		if coalescing {
			name = "coalesced batch path"
		}
		t.Run(name, func(t *testing.T) {
			f := newCurrencyIntegration(t, coalescing)
			ctx := context.Background()

			t.Run("destination mismatch", func(t *testing.T) {
				srcBefore, dstBefore := f.balance(t, f.usdA.BalanceID), f.balance(t, f.ngn.BalanceID)
				txn := f.queuedCopy(f.usdA.BalanceID, f.ngn.BalanceID, "USD")

				_, err := f.blnk.ProcessQueuedTransaction(ctx, txn, false)

				require.ErrorIs(t, err, model.ErrCurrencyMismatch)
				assert.Zero(t, srcBefore.Cmp(f.balance(t, f.usdA.BalanceID)), "source must not move")
				assert.Zero(t, dstBefore.Cmp(f.balance(t, f.ngn.BalanceID)), "destination must not move")
				exists, err := f.ds.TransactionExistsByRef(ctx, txn.Reference)
				require.NoError(t, err)
				assert.False(t, exists)
			})

			t.Run("source mismatch", func(t *testing.T) {
				txn := f.queuedCopy(f.ngn.BalanceID, f.usdB.BalanceID, "USD")
				txn.AllowOverdraft = true

				_, err := f.blnk.ProcessQueuedTransaction(ctx, txn, false)

				require.ErrorIs(t, err, model.ErrCurrencyMismatch)
			})

			t.Run("a matching currency still applies", func(t *testing.T) {
				before := f.balance(t, f.usdB.BalanceID)
				txn := f.queuedCopy(f.usdA.BalanceID, f.usdB.BalanceID, "USD")

				applied, err := f.blnk.ProcessQueuedTransaction(ctx, txn, false)

				require.NoError(t, err)
				assert.Equal(t, StatusApplied, applied.Status)
				assert.Equal(t, 1, f.balance(t, f.usdB.BalanceID).Cmp(before))
			})
		})
	}
}

func TestCurrencyCheckAcrossInflightLifecycle(t *testing.T) {
	f := newCurrencyIntegration(t, false)
	ctx := context.Background()

	hold, err := f.blnk.QueueTransaction(ctx, &model.Transaction{
		Reference:   "hold_" + model.GenerateUUIDWithSuffix("ref"),
		Source:      f.usdA.BalanceID,
		Destination: f.usdB.BalanceID,
		Amount:      20,
		Precision:   100,
		Currency:    "USD",
		Inflight:    true,
		SkipQueue:   true,
	})
	require.NoError(t, err)

	t.Run("commit of a matching hold works", func(t *testing.T) {
		committed, err := f.blnk.CommitInflightTransaction(ctx, hold.TransactionID, big.NewInt(0))
		require.NoError(t, err)
		assert.Equal(t, StatusApplied, committed.Status)
	})

	t.Run("void of a matching hold works", func(t *testing.T) {
		second, err := f.blnk.QueueTransaction(ctx, &model.Transaction{
			Reference:   "hold_" + model.GenerateUUIDWithSuffix("ref"),
			Source:      f.usdA.BalanceID,
			Destination: f.usdB.BalanceID,
			Amount:      5,
			Precision:   100,
			Currency:    "USD",
			Inflight:    true,
			SkipQueue:   true,
		})
		require.NoError(t, err)

		voided, err := f.blnk.VoidInflightTransaction(ctx, second.TransactionID)
		require.NoError(t, err)
		assert.Equal(t, StatusVoid, voided.Status)
	})

	t.Run("refund of a matching transaction works", func(t *testing.T) {
		original, err := f.blnk.QueueTransaction(ctx, &model.Transaction{
			Reference:   "orig_" + model.GenerateUUIDWithSuffix("ref"),
			Source:      f.usdA.BalanceID,
			Destination: f.usdB.BalanceID,
			Amount:      5,
			Precision:   100,
			Currency:    "USD",
			SkipQueue:   true,
		})
		require.NoError(t, err)

		refund, err := f.blnk.RefundTransaction(ctx, original.TransactionID, true)
		require.NoError(t, err)
		assert.Equal(t, "USD", refund.Currency)
	})
}

func TestQueueTransactionRejectsCurrencyMismatchBeforeSaving(t *testing.T) {
	f := newCurrencyIntegration(t, false)
	ctx := context.Background()

	for _, skipQueue := range []bool{false, true} {
		txn := f.queuedCopy(f.usdA.BalanceID, f.ngn.BalanceID, "USD")
		txn.Status = ""
		txn.SkipQueue = skipQueue

		_, err := f.blnk.QueueTransaction(ctx, txn)
		require.ErrorIs(t, err, model.ErrCurrencyMismatch, "skip_queue=%v", skipQueue)

		exists, err := f.ds.TransactionExistsByRef(ctx, txn.Reference)
		require.NoError(t, err)
		assert.False(t, exists, "skip_queue=%v: nothing may be saved for a rejected request", skipQueue)
	}
}

func (f *currencyIntegration) indicatorExists(t *testing.T, indicator, currency string) bool {
	t.Helper()
	_, err := f.ds.GetBalanceByIndicator(indicator, currency)
	return err == nil
}

// Bugbot on #489: resolving an @indicator creates its balance. A request that
// is then rejected for a currency mismatch must not leave that balance behind.
func TestCurrencyMismatchCreatesNoIndicatorBalance(t *testing.T) {
	f := newCurrencyIntegration(t, false)
	ctx := context.Background()

	for _, skipQueue := range []bool{false, true} {
		for _, side := range []string{"source", "destination"} {
			name := "queued"
			if skipQueue {
				name = "skip_queue"
			}
			t.Run(name+"/"+side+" indicator", func(t *testing.T) {
				indicator := "@cur_" + model.GenerateUUIDWithSuffix("ind")
				txn := f.queuedCopy(indicator, f.ngn.BalanceID, "USD")
				if side == "destination" {
					txn = f.queuedCopy(f.ngn.BalanceID, indicator, "USD")
				}
				txn.Status = ""
				txn.SkipQueue = skipQueue
				txn.AllowOverdraft = true

				_, err := f.blnk.QueueTransaction(ctx, txn)
				require.ErrorIs(t, err, model.ErrCurrencyMismatch)

				assert.False(t, f.indicatorExists(t, indicator, "USD"), "a rejected request must not create the indicator balance")
				exists, err := f.ds.TransactionExistsByRef(ctx, txn.Reference)
				require.NoError(t, err)
				assert.False(t, exists, "nothing may be saved for a rejected request")
			})
		}
	}

	t.Run("a matching indicator is still created and used", func(t *testing.T) {
		indicator := "@cur_" + model.GenerateUUIDWithSuffix("ind")
		txn := f.queuedCopy(indicator, f.usdA.BalanceID, "USD")
		txn.Status = ""
		txn.SkipQueue = true
		txn.AllowOverdraft = true

		_, err := f.blnk.QueueTransaction(ctx, txn)
		require.NoError(t, err)
		assert.True(t, f.indicatorExists(t, indicator, "USD"))
	})
}
