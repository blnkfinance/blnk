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
	"database/sql"
	"math/big"
	"sync"
	"testing"

	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newBalance creates a USD balance that has never been posted to.
func (f *currencyIntegration) newBalance(t *testing.T) string {
	t.Helper()
	balance, err := f.ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: GeneralLedgerID})
	require.NoError(t, err)
	return balance.BalanceID
}

func (f *currencyIntegration) txn(source, destination string, amount, precision float64) *model.Transaction {
	return &model.Transaction{
		Reference: "prec_" + model.GenerateUUIDWithSuffix("ref"), Source: source, Destination: destination,
		Amount: amount, Precision: precision, Currency: "USD", AllowOverdraft: true, SkipQueue: true,
	}
}

func (f *currencyIntegration) post(source, destination string, amount, precision float64) error {
	_, err := f.blnk.QueueTransaction(context.Background(), f.txn(source, destination, amount, precision))
	return err
}

func (f *currencyIntegration) assertBalance(t *testing.T, id string, amount int64, precision float64) {
	t.Helper()
	balance, err := f.ds.GetBalanceByIDLite(id)
	require.NoError(t, err)
	assert.Equal(t, big.NewInt(amount).String(), balance.Balance.String())
	assert.Equal(t, precision, balance.Precision)
}

func precisionTestDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("postgres", "postgres://postgres:password@localhost:5432/blnk?sslmode=disable")
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestBalancePrecisionIsSetByFirstPosting(t *testing.T) {
	f := newCurrencyIntegration(t, false)
	a, b, c := f.newBalance(t), f.newBalance(t), f.newBalance(t)
	f.assertBalance(t, b, 0, 0)

	require.NoError(t, f.post(a, b, 10, 100))
	f.assertBalance(t, b, 1000, 100)

	require.ErrorIs(t, f.post(a, b, 10, 1000), model.ErrPrecisionMismatch)
	require.ErrorIs(t, f.post(a, b, 10, 0), model.ErrPrecisionMismatch, "omitted means 1")
	require.ErrorIs(t, f.post(b, c, 1, 1000), model.ErrPrecisionMismatch, "source")
	f.assertBalance(t, a, -1000, 100)
	f.assertBalance(t, b, 1000, 100)
	f.assertBalance(t, c, 0, 0) // A refused posting sets nothing.

	require.NoError(t, f.post(a, b, 10.50, 100))
	f.assertBalance(t, b, 2050, 100)
}

func TestInexactAmountIsRefusedBeforeSaving(t *testing.T) {
	f := newCurrencyIntegration(t, false)
	ctx := context.Background()
	a, b := f.newBalance(t), f.newBalance(t)
	for _, tc := range []struct{ amount, precision float64 }{{10.50, 0}, {10.50, 1}, {10.125, 100}} {
		for _, skipQueue := range []bool{true, false} {
			txn := f.txn(a, b, tc.amount, tc.precision)
			txn.SkipQueue = skipQueue
			_, err := f.blnk.QueueTransaction(ctx, txn)
			require.ErrorIs(t, err, model.ErrInexactAmount)
			exists, err := f.ds.TransactionExistsByRef(ctx, txn.Reference)
			require.NoError(t, err)
			assert.False(t, exists)
		}
		_, err := f.blnk.PreviewTransaction(ctx, f.txn(a, b, tc.amount, tc.precision))
		require.ErrorIs(t, err, model.ErrInexactAmount, "a dry run answers as the post does")
		_, err = f.blnk.PreviewBulkTransactions(ctx, &model.BulkTransactionRequest{SkipQueue: true,
			Transactions: []*model.Transaction{f.txn(a, b, tc.amount, tc.precision)}})
		require.ErrorIs(t, err, model.ErrInexactAmount)
	}
	f.assertBalance(t, b, 0, 0)

	require.NoError(t, f.post(a, b, 0.00000001, 1e8))
	f.assertBalance(t, b, 1, 1e8)
}

func TestIndicatorPrecision(t *testing.T) {
	f := newCurrencyIntegration(t, false)
	indicator := "@prec_" + model.GenerateUUIDWithSuffix("ind")
	require.NoError(t, f.post(indicator, f.newBalance(t), 10, 100))
	require.ErrorIs(t, f.post(indicator, f.newBalance(t), 10, 1000), model.ErrPrecisionMismatch)

	// The same indicator in another currency is a separate balance.
	other := f.txn(indicator, "@prec_"+model.GenerateUUIDWithSuffix("ind"), 1, 1e8)
	other.Currency = "BTC"
	_, err := f.blnk.QueueTransaction(context.Background(), other)
	require.NoError(t, err)

	missing := "@prec_" + model.GenerateUUIDWithSuffix("ind")
	require.ErrorIs(t, f.post(missing, f.usdA.BalanceID, 10, 1000), model.ErrPrecisionMismatch)
	assert.False(t, f.indicatorExists(t, missing, "USD"), "a refused request creates no balance")
}

func TestQueuedPrecisionMismatch(t *testing.T) {
	for _, coalescing := range []bool{false, true} {
		f := newCurrencyIntegration(t, coalescing)
		ctx := context.Background()
		a, b := f.newBalance(t), f.newBalance(t)

		// Both are accepted while the balances have no precision yet. The
		// worker applies the first and refuses the second, single or batched.
		copies := make([]*model.Transaction, 2)
		for i, precision := range []float64{100, 1000} {
			txn := f.txn(a, b, 10, precision)
			txn.SkipQueue = false
			queued, err := f.blnk.QueueTransaction(ctx, txn)
			require.NoError(t, err)
			stored, err := f.ds.GetTransaction(ctx, queued.TransactionID)
			require.NoError(t, err)
			copies[i] = createQueueCopy(stored, stored.Reference)
			restoreTransactionFlagsFromMetadata(copies[i])
		}
		_, err := f.blnk.ProcessQueuedTransaction(ctx, copies[0], false)
		require.NoError(t, err)
		_, err = f.blnk.ProcessQueuedTransaction(ctx, copies[1], false)
		require.ErrorIs(t, err, model.ErrPrecisionMismatch)
		f.assertBalance(t, b, 1000, 100)

		// Recovery rejects it on the first attempt, as the worker does.
		stuck, err := f.ds.GetTransaction(ctx, copies[1].ParentTransaction)
		require.NoError(t, err)
		require.NoError(t, NewQueuedTransactionRecoveryProcessor(f.blnk).processStuckTransaction(ctx, stuck))
		var status string
		require.NoError(t, precisionTestDB(t).QueryRow("SELECT status FROM blnk.transactions WHERE parent_transaction = $1", stuck.TransactionID).Scan(&status))
		assert.Equal(t, StatusRejected, status)
		f.assertBalance(t, b, 1000, 100)

		// The accept path cached both balances before they had a precision. It
		// must still refuse the next mismatch up front.
		late := f.txn(a, b, 10, 1000)
		late.SkipQueue = false
		_, err = f.blnk.QueueTransaction(ctx, late)
		require.ErrorIs(t, err, model.ErrPrecisionMismatch)
	}
}

func TestSplitAndAtomicBulkPrecisionMismatchMovesNothing(t *testing.T) {
	f := newCurrencyIntegration(t, false)
	ctx := context.Background()
	fee := "@prec_" + model.GenerateUUIDWithSuffix("ind")
	require.NoError(t, f.post(f.newBalance(t), fee, 1, 1000))
	a, b := f.newBalance(t), f.newBalance(t)

	split := f.txn(a, "", 10, 100)
	split.Destinations = []model.Distribution{{Identifier: b, Distribution: "90%"}, {Identifier: fee, Distribution: "left"}}
	_, err := f.blnk.QueueTransaction(ctx, split)
	require.ErrorIs(t, err, model.ErrPrecisionMismatch)
	f.assertBalance(t, b, 0, 0)

	_, err = f.blnk.CreateBulkTransactions(ctx, &model.BulkTransactionRequest{Atomic: true, SkipQueue: true,
		Transactions: []*model.Transaction{f.txn(a, b, 10, 100), f.txn(a, fee, 10, 100)}})
	require.ErrorIs(t, err, model.ErrPrecisionMismatch)
	f.assertBalance(t, b, 0, 0)

	// Items that disagree on a new balance: the batch refuses the mismatch and
	// saves nothing, so the balance stays unset.
	_, err = f.blnk.CreateBulkTransactions(ctx, &model.BulkTransactionRequest{Atomic: true, SkipQueue: true,
		Transactions: []*model.Transaction{f.txn(a, b, 10, 100), f.txn(a, b, 10, 1000)}})
	require.ErrorIs(t, err, model.ErrPrecisionMismatch)
	f.assertBalance(t, b, 0, 0)

	split = f.txn(a, "", 10.01, 100)
	split.Destinations = []model.Distribution{{Identifier: b, Distribution: "50%"}, {Identifier: f.newBalance(t), Distribution: "left"}}
	_, err = f.blnk.QueueTransaction(ctx, split)
	require.NoError(t, err)
	f.assertBalance(t, a, -1001, 100)

	// A split saves its precision on the @indicators it creates.
	created := "@prec_" + model.GenerateUUIDWithSuffix("ind")
	split = f.txn(a, "", 1, 100)
	split.Destinations = []model.Distribution{{Identifier: b, Distribution: "50%"}, {Identifier: created, Distribution: "left"}}
	_, err = f.blnk.QueueTransaction(ctx, split)
	require.NoError(t, err)
	require.ErrorIs(t, f.post(a, created, 1, 1000), model.ErrPrecisionMismatch)
}

func TestPrecisionAcrossHoldAndRefund(t *testing.T) {
	f := newCurrencyIntegration(t, false)
	ctx := context.Background()
	a, b := f.newBalance(t), f.newBalance(t)

	hold := f.txn(a, b, 20.50, 100)
	hold.Inflight = true
	held, err := f.blnk.QueueTransaction(ctx, hold)
	require.NoError(t, err)
	f.assertBalance(t, b, 0, 100) // A hold sets the precision too.
	require.ErrorIs(t, f.post(a, b, 1, 1000), model.ErrPrecisionMismatch)

	_, err = f.blnk.CommitInflightTransaction(ctx, held.TransactionID, big.NewInt(1050))
	require.NoError(t, err)
	_, err = f.blnk.VoidInflightTransaction(ctx, held.TransactionID)
	require.NoError(t, err)
	f.assertBalance(t, b, 1050, 100)

	paid, err := f.blnk.QueueTransaction(ctx, f.txn(a, b, 5.25, 100))
	require.NoError(t, err)
	_, err = f.blnk.RefundTransaction(ctx, paid.TransactionID, true)
	require.NoError(t, err)
	f.assertBalance(t, b, 1050, 100)
}

// A balance posted to before the precision column existed has NULL there. It
// takes the precision of its earlier postings, not of the next request.
func TestExistingBalanceKeepsItsHistoricalPrecision(t *testing.T) {
	f := newCurrencyIntegration(t, false)
	db := precisionTestDB(t)
	a, b := f.newBalance(t), f.newBalance(t)
	require.NoError(t, f.post(a, b, 10, 100))
	_, err := db.Exec("UPDATE blnk.balances SET precision = NULL WHERE balance_id IN ($1, $2)", a, b)
	require.NoError(t, err)

	f.assertBalance(t, a, -1000, 100)
	require.ErrorIs(t, f.post(a, b, 10, 1000), model.ErrPrecisionMismatch)
	batch, err := f.ds.GetBalancesByIDsLite(context.Background(), []string{a, b})
	require.NoError(t, err)
	assert.Equal(t, 100.0, batch[a].Precision)
	full, err := f.ds.GetBalanceByID(b, []string{"ledger"}, false)
	require.NoError(t, err)
	assert.Equal(t, 100.0, full.Precision)

	require.NoError(t, f.post(a, b, 10, 100))
	var stored int64
	require.NoError(t, db.QueryRow("SELECT precision FROM blnk.balances WHERE balance_id = $1", b).Scan(&stored))
	assert.Equal(t, int64(100), stored)
	f.assertBalance(t, b, 2000, 100)

	// Committing a hold placed before the column existed saves it too.
	hold := f.txn(a, b, 5, 100)
	hold.Inflight = true
	held, err := f.blnk.QueueTransaction(context.Background(), hold)
	require.NoError(t, err)
	_, err = db.Exec("UPDATE blnk.balances SET precision = NULL WHERE balance_id IN ($1, $2)", a, b)
	require.NoError(t, err)
	_, err = f.blnk.CommitInflightTransaction(context.Background(), held.TransactionID, big.NewInt(500))
	require.NoError(t, err)
	require.NoError(t, db.QueryRow("SELECT precision FROM blnk.balances WHERE balance_id = $1", b).Scan(&stored))
	assert.Equal(t, int64(100), stored)
	f.assertBalance(t, b, 2500, 100)
}

func TestConcurrentFirstPostingsAgreeOnOnePrecision(t *testing.T) {
	f := newCurrencyIntegration(t, false)
	for round := 0; round < 10; round++ {
		b := f.newBalance(t)
		var mu sync.Mutex
		applied := map[float64]int64{}
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := 0; i < 16; i++ {
			precision := []float64{100, 1000}[i%2]
			source := f.newBalance(t)
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				if f.post(source, b, 10, precision) == nil {
					mu.Lock()
					applied[precision]++
					mu.Unlock()
				}
			}()
		}
		close(start)
		wg.Wait()

		require.Len(t, applied, 1, "exactly one precision may win")
		for precision, count := range applied {
			f.assertBalance(t, b, count*10*int64(precision), precision)
		}
	}
}
