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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// gatedFlush records each batch it flushes and holds every flush until the
// test opens the gate, so requests can pile up behind it.
type gatedFlush struct {
	mu      sync.Mutex
	batches [][]int
	gate    chan struct{}
	running atomic.Int32
	peak    atomic.Int32
}

func newGatedFlush() *gatedFlush { return &gatedFlush{gate: make(chan struct{})} }

func (g *gatedFlush) flush(_ context.Context, reqs []int) []int {
	now := g.running.Add(1)
	for {
		peak := g.peak.Load()
		if now <= peak || g.peak.CompareAndSwap(peak, now) {
			break
		}
	}
	g.mu.Lock()
	g.batches = append(g.batches, append([]int(nil), reqs...))
	g.mu.Unlock()
	<-g.gate
	g.running.Add(-1)
	out := make([]int, len(reqs))
	for i, r := range reqs {
		out[i] = r * 10
	}
	return out
}

func (g *gatedFlush) flushCount() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.batches)
}

func (g *gatedFlush) firstBatchLen() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.batches) == 0 {
		return 0
	}
	return len(g.batches[0])
}

func pendingLen[Req, Res any](b *batcher[Req, Res]) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.pending)
}

func TestBatcherTakesUpToMaxBatch(t *testing.T) {
	g := newGatedFlush()
	b := &batcher[int, int]{maxBatch: 3, maxFlushers: 1}
	const n = 10
	results := make([]int, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			res, err := b.do(context.Background(), i, g.flush)
			assert.NoError(t, err)
			results[i] = res
		}(i)
	}
	// One flush is held; the rest wait in pending.
	require.Eventually(t, func() bool {
		return g.firstBatchLen() > 0 && g.flushCount() == 1 && pendingLen(b)+g.firstBatchLen() == n
	}, time.Second, time.Millisecond)
	close(g.gate)
	wg.Wait()

	g.mu.Lock()
	defer g.mu.Unlock()
	total := 0
	for _, batch := range g.batches {
		assert.LessOrEqual(t, len(batch), 3)
		total += len(batch)
	}
	assert.Equal(t, n, total)
	for i, res := range results {
		assert.Equal(t, i*10, res, "each caller gets the result of its own request")
	}
	b.mu.Lock()
	assert.Zero(t, b.flushers, "flushers exit when nothing is pending")
	b.mu.Unlock()
}

func TestBatcherWithdrawsRequestCancelledBeforePick(t *testing.T) {
	g := newGatedFlush()
	b := &batcher[int, int]{maxBatch: 10, maxFlushers: 1}
	firstDone := make(chan int, 1)
	go func() {
		res, _ := b.do(context.Background(), 1, g.flush)
		firstDone <- res
	}()
	require.Eventually(t, func() bool { return g.flushCount() == 1 }, time.Second, time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := b.do(ctx, 2, g.flush)
		done <- err
	}()
	require.Eventually(t, func() bool { return pendingLen(b) == 1 }, time.Second, time.Millisecond)
	cancel()
	select {
	case err := <-done:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("cancelled request did not return")
	}
	assert.Zero(t, pendingLen(b), "the cancelled request is taken out of pending")

	close(g.gate)
	assert.Equal(t, 10, <-firstDone)
	time.Sleep(20 * time.Millisecond)
	assert.Equal(t, 1, g.flushCount(), "the withdrawn request is never flushed")
}

func TestBatcherWaitsForRequestCancelledAfterPick(t *testing.T) {
	g := newGatedFlush()
	b := &batcher[int, int]{maxBatch: 10, maxFlushers: 1}
	ctx, cancel := context.WithCancel(context.Background())
	type out struct {
		res int
		err error
	}
	done := make(chan out, 1)
	go func() {
		res, err := b.do(ctx, 4, g.flush)
		done <- out{res, err}
	}()
	require.Eventually(t, func() bool { return g.flushCount() == 1 }, time.Second, time.Millisecond)
	cancel()
	select {
	case o := <-done:
		t.Fatalf("do returned %v before its flush finished", o)
	case <-time.After(50 * time.Millisecond):
	}
	close(g.gate)
	select {
	case o := <-done:
		assert.NoError(t, o.err, "the flushed request reports its outcome, not ctx's error")
		assert.Equal(t, 40, o.res)
	case <-time.After(time.Second):
		t.Fatal("do did not return after its flush")
	}
}

func TestBatcherLeaveOnCancelReturnsEvenAfterPick(t *testing.T) {
	g := newGatedFlush()
	b := &batcher[int, int]{maxBatch: 10, maxFlushers: 1, leaveOnCancel: true}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := b.do(ctx, 4, g.flush)
		done <- err
	}()
	require.Eventually(t, func() bool { return g.flushCount() == 1 }, time.Second, time.Millisecond)
	cancel()
	select {
	case err := <-done:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("a read-only request should leave at once")
	}
	close(g.gate)
}

func TestBatcherRespectsMaxFlushers(t *testing.T) {
	g := newGatedFlush()
	b := &batcher[int, int]{maxBatch: 1, maxFlushers: 2}
	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := b.do(context.Background(), i, g.flush)
			assert.NoError(t, err)
		}(i)
	}
	// Two flushers each hold one request; the other three wait.
	require.Eventually(t, func() bool { return g.running.Load() == 2 && pendingLen(b) == 3 }, time.Second, time.Millisecond)
	time.Sleep(20 * time.Millisecond)
	assert.EqualValues(t, 2, g.running.Load(), "no third flusher starts")
	close(g.gate)
	wg.Wait()
	assert.EqualValues(t, 2, g.peak.Load())
	assert.Equal(t, 5, g.flushCount())
}

func TestBatcherFlushTimeout(t *testing.T) {
	b := &batcher[int, error]{maxBatch: 10, maxFlushers: 1, flushTimeout: 30 * time.Millisecond}
	started := time.Now()
	res, err := b.do(context.Background(), 1, func(ctx context.Context, reqs []int) []error {
		<-ctx.Done()
		return []error{ctx.Err()}
	})
	require.NoError(t, err)
	assert.ErrorIs(t, res, context.DeadlineExceeded, "the flush's ctx ends at the flush timeout")
	assert.Less(t, time.Since(started), 2*time.Second)
}

// The flush runs on its own context, so a caller whose ctx is already done
// does not cancel it, and a short result list leaves the rest zero.
func TestBatcherFlushIgnoresCallerCtxAndFillsMissingResults(t *testing.T) {
	b := &batcher[int, int]{maxBatch: 10, maxFlushers: 1}
	var flushCtxErr error
	res, err := b.do(context.Background(), 1, func(ctx context.Context, reqs []int) []int {
		flushCtxErr = ctx.Err()
		return nil
	})
	require.NoError(t, err)
	assert.NoError(t, flushCtxErr)
	assert.Zero(t, res)
}
