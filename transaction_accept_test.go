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
	"sync"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeBatchRecorder records the batches it is given. The first call blocks
// until release is closed, so later saves pile up behind it.
type fakeBatchRecorder struct {
	mu      sync.Mutex
	batches [][]string
	release chan struct{}
	failRef string
}

func (f *fakeBatchRecorder) RecordTransactions(_ context.Context, txns []*model.Transaction) []error {
	f.mu.Lock()
	first := len(f.batches) == 0
	refs := make([]string, len(txns))
	for i, t := range txns {
		refs[i] = t.Reference
	}
	f.batches = append(f.batches, refs)
	f.mu.Unlock()
	if first && f.release != nil {
		<-f.release
	}
	errs := make([]error, len(txns))
	for i, t := range txns {
		if t.Reference == f.failRef {
			errs[i] = errors.New("duplicate " + t.Reference)
		}
	}
	return errs
}

func TestQueuedSaveBatcherGroupsConcurrentSaves(t *testing.T) {
	rec := &fakeBatchRecorder{release: make(chan struct{}), failRef: "ref-7"}
	b := &queuedSaveBatcher{maxBatch: 50, maxFlushers: 1}

	const n = 40
	errs := make([]error, n)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		errs[0] = b.save(context.Background(), rec, &model.Transaction{Reference: "ref-0"})
	}()
	require.Eventually(t, func() bool {
		rec.mu.Lock()
		defer rec.mu.Unlock()
		return len(rec.batches) == 1
	}, time.Second, time.Millisecond)

	// These arrive while the first flush runs, so they form one batch.
	for i := 1; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs[i] = b.save(context.Background(), rec, &model.Transaction{Reference: fmt.Sprintf("ref-%d", i)})
		}(i)
	}
	require.Eventually(t, func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		return len(b.pending) == n-1
	}, time.Second, time.Millisecond)
	close(rec.release)
	wg.Wait()

	require.Len(t, rec.batches, 2, "the waiting saves share one statement")
	assert.Len(t, rec.batches[1], n-1)
	for i, err := range errs {
		if i == 7 {
			assert.EqualError(t, err, "duplicate ref-7", "each caller gets its own row's error")
		} else {
			assert.NoError(t, err)
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	assert.Zero(t, b.flushers, "flushers exit when nothing is pending")
}

func TestQueuedSaveBatcherCapsBatchSize(t *testing.T) {
	rec := &fakeBatchRecorder{release: make(chan struct{})}
	b := &queuedSaveBatcher{maxBatch: 3, maxFlushers: 1}

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			assert.NoError(t, b.save(context.Background(), rec, &model.Transaction{Reference: fmt.Sprintf("r%d", i)}))
		}(i)
	}
	require.Eventually(t, func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		rec.mu.Lock()
		defer rec.mu.Unlock()
		return len(rec.batches) == 1 && len(b.pending)+len(rec.batches[0]) == 10
	}, time.Second, time.Millisecond)
	close(rec.release)
	wg.Wait()

	total := 0
	for _, batch := range rec.batches {
		assert.LessOrEqual(t, len(batch), 3)
		total += len(batch)
	}
	assert.Equal(t, 10, total)
}

func TestQueuedSaveSettings(t *testing.T) {
	c, s, f := queuedSaveSettings(nil)
	assert.Equal(t, []int{defaultQueuedSaveConcurrency, defaultQueuedSaveBatchSize, defaultQueuedSaveFlushers}, []int{c, s, f})

	cfg := &config.Configuration{}
	cfg.Transaction.QueuedSaveConcurrency = 64
	cfg.Transaction.QueuedSaveBatchSize = 1
	cfg.Transaction.QueuedSaveFlushers = 8
	c, s, f = queuedSaveSettings(cfg)
	assert.Equal(t, []int{64, 1, 8}, []int{c, s, f})
}

func TestAcceptBalanceCache(t *testing.T) {
	var c acceptBalanceCache
	_, ok := c.get("@alice", "USD")
	assert.False(t, ok)

	c.put("@alice", &model.Balance{BalanceID: "bln_1", Indicator: "@alice", Currency: "USD", LedgerID: "ldg"})
	got, ok := c.get("@alice", "USD")
	require.True(t, ok)
	assert.Equal(t, "bln_1", got.BalanceID)
	_, ok = c.get("@alice", "EUR")
	assert.False(t, ok, "an indicator resolves per currency")
	byID, ok := c.get("bln_1", "")
	require.True(t, ok)
	assert.Equal(t, "USD", byID.Currency)
	assert.Nil(t, byID.Balance, "amounts are never cached")

	c.forget("bln_1")
	_, ok = c.get("@alice", "USD")
	assert.False(t, ok)
	_, ok = c.get("bln_1", "")
	assert.False(t, ok)
}

func TestIsMissingBalanceError(t *testing.T) {
	assert.False(t, isMissingBalanceError(nil))
	assert.False(t, isMissingBalanceError(errors.New("boom")))
}

// fakeIndicatorCreator records the key sets it is given. The first call
// blocks until release is closed, so later requests pile up behind it. A key
// named "@bad" fails the whole statement.
type fakeIndicatorCreator struct {
	mu      sync.Mutex
	calls   [][]database.IndicatorKey
	release chan struct{}
}

func (f *fakeIndicatorCreator) CreateIndicatorBalancesForKeys(_ context.Context, keys []database.IndicatorKey, _ string) (map[database.IndicatorKey]*model.Balance, error) {
	f.mu.Lock()
	first := len(f.calls) == 0
	f.calls = append(f.calls, keys)
	f.mu.Unlock()
	if first && f.release != nil {
		<-f.release
	}
	out := make(map[database.IndicatorKey]*model.Balance)
	for _, k := range keys {
		if k.Indicator == "@bad" {
			return nil, errors.New("bad indicator")
		}
		out[k] = &model.Balance{BalanceID: "bln_" + k.Indicator, Indicator: k.Indicator, Currency: k.Currency}
	}
	return out, nil
}

func TestIndicatorCreateBatcherGroupsAndIsolatesFailures(t *testing.T) {
	creator := &fakeIndicatorCreator{release: make(chan struct{})}
	var createdMu sync.Mutex
	createdCount := map[string]int{}
	b := &indicatorCreateBatcher{maxBatch: 50, maxFlushers: 1, onCreated: func(bal *model.Balance) {
		createdMu.Lock()
		createdCount[bal.Indicator]++
		createdMu.Unlock()
	}}

	type result struct {
		created map[database.IndicatorKey]*model.Balance
		err     error
	}
	first := make(chan result, 1)
	go func() {
		c, err := b.create(context.Background(), creator, []database.IndicatorKey{{Indicator: "@first", Currency: "USD"}})
		first <- result{c, err}
	}()
	require.Eventually(t, func() bool {
		creator.mu.Lock()
		defer creator.mu.Unlock()
		return len(creator.calls) == 1
	}, time.Second, time.Millisecond)

	names := []string{"@a", "@b", "@bad", "@c"}
	results := make([]result, len(names))
	var wg sync.WaitGroup
	for i, name := range names {
		wg.Add(1)
		go func(i int, name string) {
			defer wg.Done()
			c, err := b.create(context.Background(), creator, []database.IndicatorKey{{Indicator: name, Currency: "USD"}, {Indicator: name + "-dst", Currency: "USD"}})
			results[i] = result{c, err}
		}(i, name)
	}
	require.Eventually(t, func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		return len(b.pending) == len(names)
	}, time.Second, time.Millisecond)
	close(creator.release)
	wg.Wait()
	r := <-first
	require.NoError(t, r.err)

	for i, name := range names {
		if name == "@bad" {
			assert.Error(t, results[i].err)
			continue
		}
		require.NoError(t, results[i].err, name)
		assert.Equal(t, "bln_"+name, results[i].created[database.IndicatorKey{Indicator: name, Currency: "USD"}].BalanceID)
		assert.Equal(t, 1, createdCount[name], name)
	}
	creator.mu.Lock()
	defer creator.mu.Unlock()
	// One call for @first, one shared call for the four that queued behind
	// it (which fails on @bad), then one call each for the retry.
	require.Len(t, creator.calls, 2+len(names))
	assert.Len(t, creator.calls[1], 2*len(names))
}

type fakeReferenceLookup struct {
	mu      sync.Mutex
	calls   [][]string
	release chan struct{}
	known   map[string]string
}

func (f *fakeReferenceLookup) TransactionIDsByReference(_ context.Context, refs []string) (map[string]string, error) {
	f.mu.Lock()
	first := len(f.calls) == 0
	f.calls = append(f.calls, refs)
	f.mu.Unlock()
	if first && f.release != nil {
		<-f.release
	}
	out := map[string]string{}
	for _, r := range refs {
		if id, ok := f.known[r]; ok {
			out[r] = id
		}
	}
	return out, nil
}

// Lookups that wait behind a running one share the next query, and a
// reference asked twice in that batch is looked up once.
func TestReferenceLookupBatcherGroupsAndDedupes(t *testing.T) {
	src := &fakeReferenceLookup{release: make(chan struct{}), known: map[string]string{"ref-known": "txn_1"}}
	b := &referenceLookupBatcher{maxBatch: 50, maxFlushers: 1}
	firstDone := make(chan struct{})
	go func() {
		_, _, _ = b.lookup(context.Background(), src, "ref-first")
		close(firstDone)
	}()
	require.Eventually(t, func() bool {
		src.mu.Lock()
		defer src.mu.Unlock()
		return len(src.calls) == 1
	}, time.Second, time.Millisecond)

	refs := []string{"ref-known", "ref-new", "ref-known"}
	type res struct {
		id    string
		found bool
	}
	got := make([]res, len(refs))
	var wg sync.WaitGroup
	for i, r := range refs {
		wg.Add(1)
		go func(i int, r string) {
			defer wg.Done()
			id, found, err := b.lookup(context.Background(), src, r)
			require.NoError(t, err)
			got[i] = res{id, found}
		}(i, r)
	}
	require.Eventually(t, func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		return len(b.pending) == len(refs)
	}, time.Second, time.Millisecond)
	close(src.release)
	wg.Wait()
	<-firstDone

	assert.Equal(t, res{"txn_1", true}, got[0])
	assert.Equal(t, res{"", false}, got[1])
	assert.Equal(t, res{"txn_1", true}, got[2])
	src.mu.Lock()
	defer src.mu.Unlock()
	require.Len(t, src.calls, 2)
	assert.ElementsMatch(t, []string{"ref-known", "ref-new"}, src.calls[1])
}

// One entry backs both maps; forgetting a balance drops every indicator key
// that points at it and leaves other balances alone.
func TestAcceptBalanceCacheForgetUsesReverseIndex(t *testing.T) {
	var c acceptBalanceCache
	c.put("@alice", &model.Balance{BalanceID: "bln_1", Indicator: "@alice", Currency: "USD"})
	c.put("bln_1", &model.Balance{BalanceID: "bln_1", Indicator: "@alice", Currency: "USD"})
	c.put("@bob", &model.Balance{BalanceID: "bln_2", Indicator: "@bob", Currency: "USD"})
	assert.Same(t, c.byID["bln_1"], c.byIndicator[acceptIndicatorKey("@alice", "USD")])
	assert.Len(t, c.byID["bln_1"].indicatorKeys, 1)

	// The indicator now points at a new balance: the old entry lets go of it.
	c.put("@alice", &model.Balance{BalanceID: "bln_3", Indicator: "@alice", Currency: "USD"})
	assert.Empty(t, c.byID["bln_1"].indicatorKeys)
	c.forget("bln_1")
	got, ok := c.get("@alice", "USD")
	require.True(t, ok)
	assert.Equal(t, "bln_3", got.BalanceID)

	c.forget("bln_3")
	_, ok = c.get("@alice", "USD")
	assert.False(t, ok)
	_, ok = c.get("@bob", "USD")
	assert.True(t, ok)
}

// A save whose ctx ends while its row still waits in pending is withdrawn:
// it gets ctx's error and the row is never written.
func TestQueuedSaveBatcherCancelBeforePickWithdrawsRow(t *testing.T) {
	rec := &fakeBatchRecorder{release: make(chan struct{})}
	b := &queuedSaveBatcher{maxBatch: 50, maxFlushers: 1}
	firstDone := make(chan error, 1)
	go func() { firstDone <- b.save(context.Background(), rec, &model.Transaction{Reference: "ref-first"}) }()
	require.Eventually(t, func() bool {
		rec.mu.Lock()
		defer rec.mu.Unlock()
		return len(rec.batches) == 1
	}, time.Second, time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- b.save(ctx, rec, &model.Transaction{Reference: "ref-cancelled"}) }()
	require.Eventually(t, func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		return len(b.pending) == 1
	}, time.Second, time.Millisecond)
	cancel()
	select {
	case err := <-done:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("cancelled save did not return")
	}
	b.mu.Lock()
	assert.Empty(t, b.pending, "the cancelled row is taken out of pending")
	b.mu.Unlock()

	close(rec.release)
	require.NoError(t, <-firstDone)
	time.Sleep(20 * time.Millisecond)
	rec.mu.Lock()
	defer rec.mu.Unlock()
	assert.Equal(t, [][]string{{"ref-first"}}, rec.batches, "the withdrawn row is never written")
}

// A save whose ctx ends after a flush took its row waits for that flush and
// reports its outcome: the row may commit, so the caller must not be told it
// failed.
func TestQueuedSaveBatcherCancelAfterPickWaitsForOutcome(t *testing.T) {
	rec := &fakeBatchRecorder{release: make(chan struct{})}
	b := &queuedSaveBatcher{maxBatch: 50, maxFlushers: 1}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- b.save(ctx, rec, &model.Transaction{Reference: "ref-inflight"}) }()
	require.Eventually(t, func() bool {
		rec.mu.Lock()
		defer rec.mu.Unlock()
		return len(rec.batches) == 1
	}, time.Second, time.Millisecond)
	cancel()
	select {
	case err := <-done:
		t.Fatalf("save returned %v before its flush finished", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(rec.release)
	select {
	case err := <-done:
		assert.NoError(t, err, "the committed row is reported as saved")
	case <-time.After(time.Second):
		t.Fatal("save did not return after its flush")
	}
}

func TestIndicatorCreateBatcherHonoursCtx(t *testing.T) {
	t.Run("withdrawn before pick", func(t *testing.T) {
		creator := &fakeIndicatorCreator{release: make(chan struct{})}
		b := &indicatorCreateBatcher{maxBatch: 50, maxFlushers: 1}
		firstDone := make(chan error, 1)
		go func() {
			_, err := b.create(context.Background(), creator, []database.IndicatorKey{{Indicator: "@first", Currency: "USD"}})
			firstDone <- err
		}()
		require.Eventually(t, func() bool {
			creator.mu.Lock()
			defer creator.mu.Unlock()
			return len(creator.calls) == 1
		}, time.Second, time.Millisecond)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			_, err := b.create(ctx, creator, []database.IndicatorKey{{Indicator: "@cancelled", Currency: "USD"}})
			done <- err
		}()
		require.Eventually(t, func() bool {
			b.mu.Lock()
			defer b.mu.Unlock()
			return len(b.pending) == 1
		}, time.Second, time.Millisecond)
		cancel()
		assert.ErrorIs(t, <-done, context.Canceled)
		close(creator.release)
		require.NoError(t, <-firstDone)
		time.Sleep(20 * time.Millisecond)
		creator.mu.Lock()
		defer creator.mu.Unlock()
		assert.Len(t, creator.calls, 1, "the withdrawn keys are never created")
	})
	t.Run("in flight waits", func(t *testing.T) {
		creator := &fakeIndicatorCreator{release: make(chan struct{})}
		b := &indicatorCreateBatcher{maxBatch: 50, maxFlushers: 1}
		ctx, cancel := context.WithCancel(context.Background())
		type out struct {
			created map[database.IndicatorKey]*model.Balance
			err     error
		}
		done := make(chan out, 1)
		go func() {
			c, err := b.create(ctx, creator, []database.IndicatorKey{{Indicator: "@inflight", Currency: "USD"}})
			done <- out{c, err}
		}()
		require.Eventually(t, func() bool {
			creator.mu.Lock()
			defer creator.mu.Unlock()
			return len(creator.calls) == 1
		}, time.Second, time.Millisecond)
		cancel()
		select {
		case o := <-done:
			t.Fatalf("create returned %v before its flush finished", o.err)
		case <-time.After(50 * time.Millisecond):
		}
		close(creator.release)
		o := <-done
		require.NoError(t, o.err)
		assert.Contains(t, o.created, database.IndicatorKey{Indicator: "@inflight", Currency: "USD"})
	})
}
