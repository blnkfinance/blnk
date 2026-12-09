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

	"go.opentelemetry.io/otel/attribute"
)

// transactionReferenceBatchLookup is implemented by a datasource that can look
// many references up in one query (database.Datasource).
type transactionReferenceBatchLookup interface {
	TransactionIDsByReference(ctx context.Context, references []string) (map[string]string, error)
}

// referenceLookupBatcher shares the reference lookup of concurrent requests:
// the references waiting while a lookup runs are looked up together with one
// WHERE reference = ANY($1) query. Like the other accept-path batchers it has
// no timer, so a lone request is looked up at once. The same reference asked
// twice in one batch is looked up once and both callers get the answer.
type referenceLookupBatcher struct {
	maxBatch    int
	maxFlushers int

	mu       sync.Mutex
	pending  []referenceLookupRequest
	flushers int
}

type referenceLookupRequest struct {
	reference string
	done      chan referenceLookupResult
}

type referenceLookupResult struct {
	id    string
	found bool
	err   error
}

func (b *referenceLookupBatcher) lookup(ctx context.Context, source transactionReferenceBatchLookup, reference string) (string, bool, error) {
	req := referenceLookupRequest{reference: reference, done: make(chan referenceLookupResult, 1)}
	b.mu.Lock()
	b.pending = append(b.pending, req)
	startFlusher := b.flushers < b.maxFlushers
	if startFlusher {
		b.flushers++
	}
	b.mu.Unlock()
	if startFlusher {
		go b.flush(source)
	}
	// A lookup only reads, so a caller whose ctx ends can leave; the flusher
	// writes into the buffered channel and nobody reads it.
	select {
	case res := <-req.done:
		return res.id, res.found, res.err
	case <-ctx.Done():
		return "", false, ctx.Err()
	}
}

func (b *referenceLookupBatcher) flush(source transactionReferenceBatchLookup) {
	for {
		b.mu.Lock()
		if len(b.pending) == 0 {
			b.flushers--
			b.mu.Unlock()
			return
		}
		n := len(b.pending)
		if n > b.maxBatch {
			n = b.maxBatch
		}
		batch := make([]referenceLookupRequest, n)
		copy(batch, b.pending)
		b.pending = append(b.pending[:0], b.pending[n:]...)
		b.mu.Unlock()

		seen := make(map[string]bool, n)
		references := make([]string, 0, n)
		for _, req := range batch {
			if !seen[req.reference] {
				seen[req.reference] = true
				references = append(references, req.reference)
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), queuedSaveFlushTimeout)
		ctx, span := tracer.Start(ctx, "LookUpReferenceBatch")
		span.SetAttributes(attribute.Int("batch.size", len(references)))
		ids, err := source.TransactionIDsByReference(ctx, references)
		span.End()
		cancel()
		for _, req := range batch {
			id, found := ids[req.reference]
			req.done <- referenceLookupResult{id: id, found: found, err: err}
		}
	}
}

// batchedReferenceLookup looks a reference up through referenceLookupBatcher.
// ok is false when the datasource cannot batch or batching is off; the caller
// then uses its usual single lookup.
func (l *Blnk) batchedReferenceLookup(ctx context.Context, reference string) (id string, found, ok bool, err error) {
	l.acceptInit.Do(l.initAcceptPath)
	source, can := l.datasource.(transactionReferenceBatchLookup)
	if !can || l.referenceLookups.maxBatch <= 1 {
		return "", false, false, nil
	}
	id, found, err = l.referenceLookups.lookup(ctx, source, reference)
	if err != nil {
		if ctx.Err() != nil {
			return "", false, false, ctx.Err()
		}
		// Let the single lookup report its own error.
		return "", false, false, nil
	}
	return id, found, true, nil
}
