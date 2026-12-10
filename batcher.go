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
	"time"
)

// batcher is the group commit behind the accept path (queuedSaveBatcher,
// indicatorCreateBatcher and referenceLookupBatcher are thin adapters over
// it). A caller adds its request to pending and waits. Up to maxFlushers
// goroutines take up to maxBatch pending requests at a time and hand them to
// a flush function; a flusher exits when nothing is pending, so an idle
// server runs none. There is no timer: requests that arrive while a flush is
// running form the next batch, so a lone request is flushed at once and
// batches grow only with load.
//
// The flush function returns one result per request, in order; a missing
// result is the zero Res. It runs with context.Background and a
// flushTimeout, never with a caller's ctx, so one caller leaving cannot cancel
// the work of the others. The flush function is the one passed by the call
// that started the flusher.
type batcher[Req, Res any] struct {
	maxBatch    int
	maxFlushers int
	// flushTimeout bounds one flush; zero means queuedSaveFlushTimeout.
	flushTimeout time.Duration
	// leaveOnCancel is for requests that only read: a caller whose ctx ends
	// returns at once, even when its request is already in a flush. Without
	// it, such a caller waits for the flush, because its request may commit.
	leaveOnCancel bool

	mu       sync.Mutex
	pending  []*batchItem[Req, Res]
	flushers int
}

type batchItem[Req, Res any] struct {
	req  Req
	done chan Res
	// picked is set, under mu, once a flusher has taken the item.
	picked bool
}

// batchFlushFunc flushes one batch and returns one result per request.
type batchFlushFunc[Req, Res any] func(ctx context.Context, reqs []Req) []Res

// queuedSaveFlushTimeout bounds one flush's database call, so a caller that
// waits for an in-flight request cannot be held forever by a hung database.
const queuedSaveFlushTimeout = 30 * time.Second

// do adds req to pending and waits for its result.
//
// When ctx ends first: a request no flusher has taken yet is removed from
// pending and ctx's error is returned, so it is never flushed. A request
// already in a flush may still commit, so do waits for that outcome (bounded
// by the flush timeout) and returns it; a caller is never told its request
// failed when it is then saved. With leaveOnCancel the caller returns ctx's
// error at once instead. The error do returns is only ever ctx's; a
// request's own failure is part of Res.
func (b *batcher[Req, Res]) do(ctx context.Context, req Req, flush batchFlushFunc[Req, Res]) (Res, error) {
	item := &batchItem[Req, Res]{req: req, done: make(chan Res, 1)}
	b.mu.Lock()
	b.pending = append(b.pending, item)
	startFlusher := b.flushers < b.maxFlushers
	if startFlusher {
		b.flushers++
	}
	b.mu.Unlock()
	if startFlusher {
		go b.run(flush)
	}
	select {
	case res := <-item.done:
		return res, nil
	case <-ctx.Done():
	}
	b.mu.Lock()
	picked := item.picked
	if !picked {
		for i, p := range b.pending {
			if p == item {
				b.pending = append(b.pending[:i], b.pending[i+1:]...)
				break
			}
		}
	}
	b.mu.Unlock()
	if !picked || b.leaveOnCancel {
		var none Res
		return none, ctx.Err()
	}
	return <-item.done, nil
}

// run is one flusher: it flushes batches until nothing is pending.
func (b *batcher[Req, Res]) run(flush batchFlushFunc[Req, Res]) {
	timeout := b.flushTimeout
	if timeout <= 0 {
		timeout = queuedSaveFlushTimeout
	}
	for {
		b.mu.Lock()
		if len(b.pending) == 0 {
			b.flushers--
			b.mu.Unlock()
			return
		}
		n := min(len(b.pending), max(b.maxBatch, 1))
		batch := make([]*batchItem[Req, Res], n)
		copy(batch, b.pending)
		for _, item := range batch {
			item.picked = true
		}
		b.pending = append(b.pending[:0], b.pending[n:]...)
		b.mu.Unlock()

		reqs := make([]Req, n)
		for i, item := range batch {
			reqs[i] = item.req
		}
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		results := flush(ctx, reqs)
		cancel()
		for i, item := range batch {
			var res Res
			if i < len(results) {
				res = results[i]
			}
			item.done <- res
		}
	}
}
