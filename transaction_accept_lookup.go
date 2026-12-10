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

	"go.opentelemetry.io/otel/attribute"
)

// transactionReferenceBatchLookup is implemented by a datasource that can look
// many references up in one query (database.Datasource).
type transactionReferenceBatchLookup interface {
	TransactionIDsByReference(ctx context.Context, references []string) (map[string]string, error)
}

// referenceLookupBatcher shares the reference lookup of concurrent requests
// (see batcher): the references waiting while a lookup runs are looked up
// together with one WHERE reference = ANY($1) query. The same reference asked
// twice in one batch is looked up once and both callers get the answer. A
// lookup only reads, so a caller whose ctx ends leaves at once.
type referenceLookupBatcher struct {
	batcher[string, referenceLookupResult]
}

type referenceLookupResult struct {
	id    string
	found bool
	err   error
}

func newReferenceLookupBatcher(maxBatch, maxFlushers int) *referenceLookupBatcher {
	b := &referenceLookupBatcher{}
	b.maxBatch, b.maxFlushers, b.leaveOnCancel = maxBatch, maxFlushers, true
	return b
}

func (b *referenceLookupBatcher) lookup(ctx context.Context, source transactionReferenceBatchLookup, reference string) (string, bool, error) {
	res, ctxErr := b.do(ctx, reference, func(ctx context.Context, refs []string) []referenceLookupResult {
		seen := make(map[string]bool, len(refs))
		unique := make([]string, 0, len(refs))
		for _, ref := range refs {
			if !seen[ref] {
				seen[ref] = true
				unique = append(unique, ref)
			}
		}
		ctx, span := tracer.Start(ctx, "LookUpReferenceBatch")
		span.SetAttributes(attribute.Int("batch.size", len(unique)))
		ids, err := source.TransactionIDsByReference(ctx, unique)
		span.End()
		results := make([]referenceLookupResult, len(refs))
		for i, ref := range refs {
			id, found := ids[ref]
			results[i] = referenceLookupResult{id: id, found: found, err: err}
		}
		return results
	})
	if ctxErr != nil {
		return "", false, ctxErr
	}
	return res.id, res.found, res.err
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
