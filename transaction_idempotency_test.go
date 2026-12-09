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
	"math/big"
	"sync"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/internal/apierror"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type idempotencyFixture struct {
	blnk *Blnk
	ds   database.IDataSource
	src  *model.Balance // funded
	dst  *model.Balance
}

func newIdempotencyFixture(t *testing.T, mutate func(*config.Configuration)) *idempotencyFixture {
	t.Helper()
	if testing.Short() {
		t.Skip("Skipping idempotency integration test in short mode")
	}

	cnf := &config.Configuration{
		Redis:      config.RedisConfig{Dns: "localhost:6379"},
		DataSource: config.DataSourceConfig{Dns: "postgres://postgres:password@localhost:5432/blnk?sslmode=disable"},
		Queue: config.QueueConfig{
			WebhookQueue:     "webhook_queue_test",
			IndexQueue:       "index_queue_test",
			TransactionQueue: "transaction_queue_test_idempotency",
			NumberOfQueues:   1,
		},
		Server: config.ServerConfig{SecretKey: "test-secret"},
		Transaction: config.TransactionConfig{
			BatchSize:        100,
			MaxQueueSize:     1000,
			LockDuration:     30 * time.Second,
			LockWaitTimeout:  10 * time.Second,
			IndexQueuePrefix: "test_index",
		},
	}
	if mutate != nil {
		mutate(cnf)
	}
	config.ConfigStore.Store(cnf)

	ds, err := database.NewDataSource(cnf)
	require.NoError(t, err)
	b, err := NewBlnk(ds)
	require.NoError(t, err)

	create := func() *model.Balance {
		balance, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: GeneralLedgerID})
		require.NoError(t, err)
		return &balance
	}
	f := &idempotencyFixture{blnk: b, ds: ds, src: create(), dst: create()}

	_, err = b.QueueTransaction(context.Background(), &model.Transaction{
		Reference:      "fund_" + model.GenerateUUIDWithSuffix("ref"),
		Source:         "@World",
		Destination:    f.src.BalanceID,
		Amount:         1000,
		Precision:      100,
		Currency:       "USD",
		AllowOverdraft: true,
		SkipQueue:      true,
	})
	require.NoError(t, err)
	return f
}

func (f *idempotencyFixture) transfer(reference string, skipQueue bool) *model.Transaction {
	return &model.Transaction{
		Reference:   reference,
		Source:      f.src.BalanceID,
		Destination: f.dst.BalanceID,
		Amount:      10,
		Precision:   100,
		Currency:    "USD",
		Description: "idempotency",
		SkipQueue:   skipQueue,
		MetaData:    map[string]interface{}{"note": "first"},
	}
}

func (f *idempotencyFixture) balance(t *testing.T, id string) *big.Int {
	t.Helper()
	balance, err := f.ds.GetBalanceByIDLite(id)
	require.NoError(t, err)
	return balance.Balance
}

func requireIdempotencyConflict(t *testing.T, err error, fields ...string) {
	t.Helper()
	require.Error(t, err)
	var apiErr apierror.APIError
	require.True(t, errors.As(err, &apiErr), "want an APIError, got %v", err)
	require.Equal(t, apierror.ErrTxnIdempotencyConflict, apiErr.Code, apiErr.Message)
	if len(fields) == 0 {
		return
	}
	details, ok := apiErr.Details.(map[string]interface{})
	require.True(t, ok)
	diffs, ok := details["differences"].([]IdempotencyDifference)
	require.True(t, ok)
	got := make([]string, 0, len(diffs))
	for _, d := range diffs {
		got = append(got, d.Field)
	}
	for _, field := range fields {
		assert.Contains(t, got, field, apiErr.Message)
	}
}

func TestIdempotentReplay_SameTransfer(t *testing.T) {
	for _, skipQueue := range []bool{true, false} {
		name := "queued"
		wantStatus := StatusQueued
		if skipQueue {
			name = "skip_queue"
			wantStatus = StatusApplied
		}
		t.Run(name, func(t *testing.T) {
			f := newIdempotencyFixture(t, nil)
			ctx := context.Background()
			reference := model.GenerateUUIDWithSuffix("idem")

			first, replayed, err := f.blnk.QueueTransactionIdempotent(ctx, f.transfer(reference, skipQueue), FullIdempotencyAccess)
			require.NoError(t, err)
			assert.False(t, replayed)
			assert.Equal(t, wantStatus, first.Status)
			after := f.balance(t, f.dst.BalanceID)

			// Description and metadata are cosmetic: still a replay.
			retry := f.transfer(reference, skipQueue)
			retry.Description = "retried"
			retry.MetaData = map[string]interface{}{"note": "second"}
			second, replayed, err := f.blnk.QueueTransactionIdempotent(ctx, retry, FullIdempotencyAccess)
			require.NoError(t, err)
			assert.True(t, replayed)
			assert.Equal(t, first.TransactionID, second.TransactionID)
			assert.Equal(t, wantStatus, second.Status)
			assert.Equal(t, reference, second.Reference)
			assert.Equal(t, 0, first.PreciseAmount.Cmp(second.PreciseAmount))
			assert.Equal(t, f.src.BalanceID, second.Source)
			assert.Equal(t, f.dst.BalanceID, second.Destination)
			assert.Equal(t, "first", second.MetaData["note"], "the replay is the recorded transaction")
			assert.Equal(t, 0, after.Cmp(f.balance(t, f.dst.BalanceID)), "a replay moves no money")
		})
	}
}

func TestIdempotentReplay_SkipQueueRetryOfQueuedTransaction(t *testing.T) {
	f := newIdempotencyFixture(t, nil)
	ctx := context.Background()
	reference := model.GenerateUUIDWithSuffix("idem")

	first, _, err := f.blnk.QueueTransactionIdempotent(ctx, f.transfer(reference, false), FullIdempotencyAccess)
	require.NoError(t, err)

	second, replayed, err := f.blnk.QueueTransactionIdempotent(ctx, f.transfer(reference, true), FullIdempotencyAccess)
	require.NoError(t, err)
	assert.True(t, replayed, "skip_queue is not part of the money movement")
	assert.Equal(t, first.TransactionID, second.TransactionID)
	assert.Equal(t, StatusQueued, second.Status, "a still-queued transaction replays its queued state")
}

func TestIdempotentReplay_IndicatorMatchesResolvedBalance(t *testing.T) {
	f := newIdempotencyFixture(t, nil)
	ctx := context.Background()
	reference := model.GenerateUUIDWithSuffix("idem")
	indicator := "@idem_" + model.GenerateUUIDWithSuffix("ind")

	request := func() *model.Transaction {
		txn := f.transfer(reference, true)
		txn.Source = indicator
		txn.AllowOverdraft = true
		return txn
	}
	first, _, err := f.blnk.QueueTransactionIdempotent(ctx, request(), FullIdempotencyAccess)
	require.NoError(t, err)

	second, replayed, err := f.blnk.QueueTransactionIdempotent(ctx, request(), FullIdempotencyAccess)
	require.NoError(t, err)
	assert.True(t, replayed)
	assert.Equal(t, first.TransactionID, second.TransactionID)

	other := request()
	other.Source = "@idem_other_" + model.GenerateUUIDWithSuffix("ind")
	_, _, err = f.blnk.QueueTransactionIdempotent(ctx, other, FullIdempotencyAccess)
	requireIdempotencyConflict(t, err, "source")
}

func TestIdempotencyConflict_DifferentMoneyMovement(t *testing.T) {
	f := newIdempotencyFixture(t, nil)
	ctx := context.Background()
	reference := model.GenerateUUIDWithSuffix("idem")
	_, _, err := f.blnk.QueueTransactionIdempotent(ctx, f.transfer(reference, true), FullIdempotencyAccess)
	require.NoError(t, err)
	before := f.balance(t, f.dst.BalanceID)

	cases := []struct {
		name   string
		change func(*model.Transaction)
		field  string
	}{
		{"amount", func(txn *model.Transaction) { txn.Amount = 11 }, "precise_amount"},
		{"precise amount", func(txn *model.Transaction) { txn.PreciseAmount = big.NewInt(1001) }, "precise_amount"},
		{"precision", func(txn *model.Transaction) { txn.Precision = 1000; txn.Amount = 1 }, "precision"},
		{"currency", func(txn *model.Transaction) { txn.Currency = "EUR" }, "currency"},
		{"destination", func(txn *model.Transaction) { txn.Destination = f.src.BalanceID; txn.Source = f.dst.BalanceID }, "destination"},
		{"inflight", func(txn *model.Transaction) { txn.Inflight = true }, "inflight"},
		{"overdraft", func(txn *model.Transaction) { txn.AllowOverdraft = true }, "allow_overdraft"},
		{"effective date", func(txn *model.Transaction) {
			date := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
			txn.EffectiveDate = &date
		}, "effective_date"},
		{"lineage", func(txn *model.Transaction) { txn.MetaData[LineageProviderKey] = "stripe" }, "meta_data." + LineageProviderKey},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			retry := f.transfer(reference, true)
			tc.change(retry)
			_, replayed, err := f.blnk.QueueTransactionIdempotent(ctx, retry, FullIdempotencyAccess)
			assert.False(t, replayed)
			requireIdempotencyConflict(t, err, tc.field)
		})
	}
	assert.Equal(t, 0, before.Cmp(f.balance(t, f.dst.BalanceID)), "a conflict moves no money")
}

func TestIdempotencyConflict_EngineDerivedReference(t *testing.T) {
	f := newIdempotencyFixture(t, nil)
	ctx := context.Background()
	reference := model.GenerateUUIDWithSuffix("idem")
	_, _, err := f.blnk.QueueTransactionIdempotent(ctx, f.transfer(reference, false), FullIdempotencyAccess)
	require.NoError(t, err)

	// The queue copy takes <ref>_q once the worker books it. A client request
	// for that reference never replays an engine-derived row.
	byRef, err := f.ds.GetTransactionByRef(ctx, reference)
	require.NoError(t, err)
	parent, err := f.ds.GetTransaction(ctx, byRef.TransactionID)
	require.NoError(t, err)
	child := createQueueCopy(parent, reference)
	child.Status = StatusApplied
	child.Hash = child.HashTxn()
	child.PreciseAmount = model.ApplyPrecision(child)
	_, err = f.ds.RecordTransaction(ctx, child)
	require.NoError(t, err)

	_, _, err = f.blnk.QueueTransactionIdempotent(ctx, f.transfer(reference+"_q", true), FullIdempotencyAccess)
	requireIdempotencyConflict(t, err, "reference")
}

func TestIdempotentReplay_ConcurrentDuplicates(t *testing.T) {
	for _, skipQueue := range []bool{true, false} {
		name := "queued"
		if skipQueue {
			name = "skip_queue"
		}
		t.Run(name, func(t *testing.T) {
			f := newIdempotencyFixture(t, nil)
			ctx := context.Background()
			reference := model.GenerateUUIDWithSuffix("idem")
			before := f.balance(t, f.dst.BalanceID)

			const workers = 8
			var wg sync.WaitGroup
			ids := make([]string, workers)
			replays := make([]bool, workers)
			errs := make([]error, workers)
			start := make(chan struct{})
			for i := 0; i < workers; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					<-start
					txn, replayed, err := f.blnk.QueueTransactionIdempotent(ctx, f.transfer(reference, skipQueue), FullIdempotencyAccess)
					errs[i], replays[i] = err, replayed
					if txn != nil {
						ids[i] = txn.TransactionID
					}
				}(i)
			}
			close(start)
			wg.Wait()

			created := 0
			for i := 0; i < workers; i++ {
				require.NoError(t, errs[i])
				assert.Equal(t, ids[0], ids[i], "every request answers with the one transaction")
				if !replays[i] {
					created++
				}
			}
			assert.Equal(t, 1, created, "exactly one request creates the transaction")

			stored, err := f.ds.GetTransactionByRef(ctx, reference)
			require.NoError(t, err)
			assert.Equal(t, ids[0], stored.TransactionID)
			if skipQueue {
				moved := new(big.Int).Sub(f.balance(t, f.dst.BalanceID), before)
				assert.Equal(t, "1000", moved.String(), "the money moves once")
			}
		})
	}
}

func TestIdempotentReplay_InflightThenCommitAndVoidRetries(t *testing.T) {
	f := newIdempotencyFixture(t, nil)
	ctx := context.Background()

	hold := func(reference string) *model.Transaction {
		txn := f.transfer(reference, true)
		txn.Inflight = true
		return txn
	}

	for _, action := range []string{InflightActionCommit, InflightActionVoid} {
		t.Run(action, func(t *testing.T) {
			reference := model.GenerateUUIDWithSuffix("idem_hold")
			first, _, err := f.blnk.QueueTransactionIdempotent(ctx, hold(reference), FullIdempotencyAccess)
			require.NoError(t, err)
			require.Equal(t, StatusInflight, first.Status)

			second, replayed, err := f.blnk.QueueTransactionIdempotent(ctx, hold(reference), FullIdempotencyAccess)
			require.NoError(t, err)
			assert.True(t, replayed)
			assert.Equal(t, first.TransactionID, second.TransactionID)
			assert.True(t, second.Inflight)
			assert.Equal(t, StatusInflight, second.Status)

			worker := f.blnk.InflightWorkerWithOptions(action, "act_"+reference, InflightActionOptions{})
			settled, err := f.blnk.ProcessTransactionInBatches(ctx, second.TransactionID, nil, 1, false, f.blnk.GetInflightTransactionsByParentID, worker)
			require.NoError(t, err)
			require.Len(t, settled, 1)

			// Retrying the same action with the same action reference replays
			// its child instead of settling twice.
			worker = f.blnk.InflightWorkerWithOptions(action, "act_"+reference, InflightActionOptions{})
			again, err := f.blnk.ProcessTransactionInBatches(ctx, second.TransactionID, nil, 1, false, f.blnk.GetInflightTransactionsByParentID, worker)
			require.NoError(t, err)
			require.Len(t, again, 1)
			assert.Equal(t, settled[0].TransactionID, again[0].TransactionID)

			// Retrying the create after the hold is settled still replays the
			// hold; it does not open a new one.
			third, replayed, err := f.blnk.QueueTransactionIdempotent(ctx, hold(reference), FullIdempotencyAccess)
			require.NoError(t, err)
			assert.True(t, replayed)
			assert.Equal(t, first.TransactionID, third.TransactionID)
		})
	}
}

func (f *idempotencyFixture) split(reference string, skipQueue bool, second string) *model.Transaction {
	return &model.Transaction{
		Reference: reference,
		Source:    f.src.BalanceID,
		Amount:    10,
		Precision: 100,
		Currency:  "USD",
		SkipQueue: skipQueue,
		Destinations: []model.Distribution{
			{Identifier: f.dst.BalanceID, Distribution: "60%"},
			{Identifier: second, Distribution: "left"},
		},
	}
}

func TestIdempotentReplay_SplitTransaction(t *testing.T) {
	for _, skipQueue := range []bool{true, false} {
		name := "queued"
		if skipQueue {
			name = "skip_queue"
		}
		t.Run(name, func(t *testing.T) {
			f := newIdempotencyFixture(t, nil)
			ctx := context.Background()
			other, err := f.ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: GeneralLedgerID})
			require.NoError(t, err)
			reference := model.GenerateUUIDWithSuffix("idem_split")

			first, replayed, err := f.blnk.QueueTransactionIdempotent(ctx, f.split(reference, skipQueue, other.BalanceID), FullIdempotencyAccess)
			require.NoError(t, err)
			require.False(t, replayed)
			after := f.balance(t, f.dst.BalanceID)

			second, replayed, err := f.blnk.QueueTransactionIdempotent(ctx, f.split(reference, skipQueue, other.BalanceID), FullIdempotencyAccess)
			require.NoError(t, err)
			assert.True(t, replayed)
			assert.Equal(t, first.TransactionID, second.TransactionID)
			assert.Equal(t, first.Status, second.Status)
			require.Len(t, second.Destinations, 2)
			for i := range first.Destinations {
				assert.Equal(t, first.Destinations[i].TransactionID, second.Destinations[i].TransactionID)
			}
			assert.Equal(t, 0, after.Cmp(f.balance(t, f.dst.BalanceID)))

			changed := f.split(reference, skipQueue, other.BalanceID)
			changed.Destinations[0].Distribution = "50%"
			_, _, err = f.blnk.QueueTransactionIdempotent(ctx, changed, FullIdempotencyAccess)
			requireIdempotencyConflict(t, err, "legs[0].precise_amount", "legs[1].precise_amount")

			plain := f.transfer(reference, skipQueue)
			_, _, err = f.blnk.QueueTransactionIdempotent(ctx, plain, FullIdempotencyAccess)
			// The plain reference itself is unused, so a plain transfer is a
			// new transaction, exactly as before.
			require.NoError(t, err)
		})
	}
}

func (f *idempotencyFixture) bulk(prefix string, skipQueue, async bool) *model.BulkTransactionRequest {
	items := make([]*model.Transaction, 3)
	for i := range items {
		items[i] = &model.Transaction{
			Reference:   prefix + "_" + string(rune('a'+i)),
			Source:      f.src.BalanceID,
			Destination: f.dst.BalanceID,
			Amount:      float64(i + 1),
			Precision:   100,
			Currency:    "USD",
		}
	}
	return &model.BulkTransactionRequest{Transactions: items, SkipQueue: skipQueue, RunAsync: async, Atomic: true}
}

func TestIdempotentReplay_BulkRetry(t *testing.T) {
	for _, skipQueue := range []bool{true, false} {
		name := "queued"
		if skipQueue {
			name = "skip_queue"
		}
		t.Run(name, func(t *testing.T) {
			f := newIdempotencyFixture(t, nil)
			ctx := context.Background()
			prefix := model.GenerateUUIDWithSuffix("idem_bulk")

			first, replayed, err := f.blnk.CreateBulkTransactionsIdempotent(ctx, f.bulk(prefix, skipQueue, false), FullIdempotencyAccess)
			require.NoError(t, err)
			require.False(t, replayed)
			after := f.balance(t, f.dst.BalanceID)

			second, replayed, err := f.blnk.CreateBulkTransactionsIdempotent(ctx, f.bulk(prefix, skipQueue, false), FullIdempotencyAccess)
			require.NoError(t, err)
			assert.True(t, replayed)
			assert.Equal(t, first.BatchID, second.BatchID)
			assert.Equal(t, first.Status, second.Status)
			assert.Equal(t, first.TransactionCount, second.TransactionCount)
			assert.Equal(t, 0, after.Cmp(f.balance(t, f.dst.BalanceID)))

			changed := f.bulk(prefix, skipQueue, false)
			changed.Transactions[1].Amount = 20
			_, _, err = f.blnk.CreateBulkTransactionsIdempotent(ctx, changed, FullIdempotencyAccess)
			requireIdempotencyConflict(t, err, "transactions[1].precise_amount")

			// A request that shares only some references is not a retry.
			partial := f.bulk(prefix, skipQueue, false)
			partial.Transactions[2].Reference = model.GenerateUUIDWithSuffix("idem_bulk_new")
			_, _, err = f.blnk.CreateBulkTransactionsIdempotent(ctx, partial, FullIdempotencyAccess)
			requireIdempotencyConflict(t, err)
		})
	}
}

func TestIdempotentReplay_BulkAsyncRetry(t *testing.T) {
	f := newIdempotencyFixture(t, nil)
	ctx := context.Background()
	prefix := model.GenerateUUIDWithSuffix("idem_bulk_async")

	first, replayed, err := f.blnk.CreateBulkTransactionsIdempotent(ctx, f.bulk(prefix, true, true), FullIdempotencyAccess)
	require.NoError(t, err)
	require.False(t, replayed)
	assert.Equal(t, "processing", first.Status)

	// Straight away: the claim points the retry at the running batch.
	second, replayed, err := f.blnk.CreateBulkTransactionsIdempotent(ctx, f.bulk(prefix, true, true), FullIdempotencyAccess)
	require.NoError(t, err)
	assert.True(t, replayed)
	assert.Equal(t, first.BatchID, second.BatchID)

	// Once the batch has landed, a sync retry gets the same batch.
	require.Eventually(t, func() bool {
		_, err := f.ds.GetTransactionByRef(ctx, prefix+"_c")
		return err == nil
	}, 10*time.Second, 50*time.Millisecond)
	third, replayed, err := f.blnk.CreateBulkTransactionsIdempotent(ctx, f.bulk(prefix, true, false), FullIdempotencyAccess)
	require.NoError(t, err)
	assert.True(t, replayed)
	assert.Equal(t, first.BatchID, third.BatchID)
}

func TestIdempotentReplay_ConcurrentBulk(t *testing.T) {
	f := newIdempotencyFixture(t, nil)
	ctx := context.Background()
	prefix := model.GenerateUUIDWithSuffix("idem_bulk_race")
	before := f.balance(t, f.dst.BalanceID)

	const workers = 4
	var wg sync.WaitGroup
	batches := make([]string, workers)
	replays := make([]bool, workers)
	errs := make([]error, workers)
	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			result, replayed, err := f.blnk.CreateBulkTransactionsIdempotent(ctx, f.bulk(prefix, true, false), FullIdempotencyAccess)
			errs[i], replays[i] = err, replayed
			if result != nil {
				batches[i] = result.BatchID
			}
		}(i)
	}
	close(start)
	wg.Wait()

	created := 0
	for i := 0; i < workers; i++ {
		require.NoError(t, errs[i])
		assert.Equal(t, batches[0], batches[i])
		if !replays[i] {
			created++
		}
	}
	assert.Equal(t, 1, created)
	moved := new(big.Int).Sub(f.balance(t, f.dst.BalanceID), before)
	assert.Equal(t, "600", moved.String(), "each item is booked once")
}

func TestIdempotentReplay_Disabled(t *testing.T) {
	f := newIdempotencyFixture(t, func(cnf *config.Configuration) {
		cnf.Transaction.DisableIdempotentReplay = true
	})
	ctx := context.Background()
	reference := model.GenerateUUIDWithSuffix("idem_off")

	_, _, err := f.blnk.QueueTransactionIdempotent(ctx, f.transfer(reference, true), FullIdempotencyAccess)
	require.NoError(t, err)
	_, replayed, err := f.blnk.QueueTransactionIdempotent(ctx, f.transfer(reference, true), FullIdempotencyAccess)
	assert.False(t, replayed)
	require.Error(t, err)
	assert.True(t, IsDuplicateReferenceError(err), err.Error())
}

func TestIdempotentReplay_InternalCallersStayStrict(t *testing.T) {
	f := newIdempotencyFixture(t, nil)
	ctx := context.Background()
	reference := model.GenerateUUIDWithSuffix("idem_strict")

	_, err := f.blnk.QueueTransaction(ctx, f.transfer(reference, true))
	require.NoError(t, err)
	_, err = f.blnk.QueueTransaction(ctx, f.transfer(reference, true))
	require.Error(t, err)
	assert.True(t, IsDuplicateReferenceError(err), "QueueTransaction itself keeps refusing a used reference")
}

func TestIdempotentReplay_OnlyForCallersThatMayReadTheOriginal(t *testing.T) {
	f := newIdempotencyFixture(t, nil)
	ctx := context.Background()
	reference := model.GenerateUUIDWithSuffix("idem_owner")

	owned := func() *model.Transaction {
		txn := f.transfer(reference, true)
		txn.MetaData[idempotencyOwnerKey] = "api_key_a"
		return txn
	}
	first, _, err := f.blnk.QueueTransactionIdempotent(ctx, owned(), IdempotencyAccess{Owner: "api_key_a"})
	require.NoError(t, err)

	// The key that created it gets it back.
	replay, replayed, err := f.blnk.QueueTransactionIdempotent(ctx, owned(), IdempotencyAccess{Owner: "api_key_a"})
	require.NoError(t, err)
	assert.True(t, replayed)
	assert.Equal(t, first.TransactionID, replay.TransactionID)

	// Another key without read access learns only that the reference is used,
	// for the same payload and for a different one.
	other := owned()
	other.MetaData[idempotencyOwnerKey] = "api_key_b"
	for _, amount := range []float64{10, 99} {
		other.Amount = amount
		txn, replayed, err := f.blnk.QueueTransactionIdempotent(ctx, cloneIdempotencyRequest(other), IdempotencyAccess{Owner: "api_key_b"})
		assert.Nil(t, txn)
		assert.False(t, replayed)
		var apiErr apierror.APIError
		require.True(t, errors.As(err, &apiErr), "want an APIError, got %v", err)
		assert.Equal(t, apierror.ErrTxnDuplicateReference, apiErr.Code)
		assert.Nil(t, apiErr.Details, "nothing about the stored transaction is disclosed")
	}

	// A key that may read every transaction gets the replay.
	other.Amount = 10
	replay, replayed, err = f.blnk.QueueTransactionIdempotent(ctx, other, IdempotencyAccess{Owner: "api_key_b", ReadAll: true})
	require.NoError(t, err)
	assert.True(t, replayed)
	assert.Equal(t, first.TransactionID, replay.TransactionID)
}

func TestIdempotentReplay_BulkNeedsReadAccess(t *testing.T) {
	f := newIdempotencyFixture(t, nil)
	ctx := context.Background()
	prefix := model.GenerateUUIDWithSuffix("idem_bulk_owner")

	_, _, err := f.blnk.CreateBulkTransactionsIdempotent(ctx, f.bulk(prefix, true, false), IdempotencyAccess{Owner: "api_key_a"})
	require.NoError(t, err)

	result, replayed, err := f.blnk.CreateBulkTransactionsIdempotent(ctx, f.bulk(prefix, true, false), IdempotencyAccess{Owner: "api_key_a"})
	require.Error(t, err)
	assert.False(t, replayed)
	assert.True(t, IsDuplicateReferenceError(err), err.Error())
	if result != nil {
		assert.Equal(t, "failed", result.Status)
	}
}
