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

	"github.com/blnkfinance/blnk/model"
)

const (
	// queuedBatchAppliedTTL is how long a parent applied by a batch in this process is
	// remembered, so its own queue task can be acknowledged without a database round trip.
	queuedBatchAppliedTTL = 10 * time.Minute
	// queuedBatchAppliedMax bounds the number of remembered parents.
	queuedBatchAppliedMax = 200000
	// queuedBatchMaxWait bounds how long a queue task waits for an in-flight batch in this
	// process that already contains it before it carries on along the normal path.
	queuedBatchMaxWait = 30 * time.Second
)

// queuedBatchTracker records, inside one worker process, which queued originals are part of
// a coalesced batch that is being built or persisted right now and which ones a batch has
// committed. It only ever answers "applied" for parents whose batch commit succeeded in this
// process, so a miss always falls back to the database check; it never decides that a
// transaction still needs applying.
type queuedBatchTracker struct {
	mu       sync.Mutex
	inflight map[string]chan struct{}
	applied  map[string]time.Time
	order    []string
	now      func() time.Time
}

func newQueuedBatchTracker() *queuedBatchTracker {
	return &queuedBatchTracker{
		inflight: make(map[string]chan struct{}),
		applied:  make(map[string]time.Time),
		now:      time.Now,
	}
}

// queuedBatchClaim is the set of parents one batch leader registered as in flight.
type queuedBatchClaim struct {
	tracker *queuedBatchTracker
	owned   map[string]chan struct{}
	once    sync.Once
}

// claim registers the given parents as part of an in-flight batch. Parents another batch in
// this process already claimed are left to that batch.
func (t *queuedBatchTracker) claim(parents []string) *queuedBatchClaim {
	if t == nil {
		return nil
	}
	c := &queuedBatchClaim{tracker: t, owned: make(map[string]chan struct{}, len(parents))}
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, parent := range parents {
		if parent == "" {
			continue
		}
		if _, busy := t.inflight[parent]; busy {
			continue
		}
		ch := make(chan struct{})
		t.inflight[parent] = ch
		c.owned[parent] = ch
	}
	return c
}

// done releases the claim. committed lists the parents the batch persisted; they are
// remembered as applied before anyone waiting on the claim is woken. Safe to call more than
// once and on a nil claim; only the first call has an effect.
func (c *queuedBatchClaim) done(committed []string) {
	if c == nil {
		return
	}
	c.once.Do(func() {
		t := c.tracker
		t.mu.Lock()
		defer t.mu.Unlock()
		now := t.now()
		for _, parent := range committed {
			if parent == "" {
				continue
			}
			if _, seen := t.applied[parent]; !seen {
				t.order = append(t.order, parent)
			}
			t.applied[parent] = now
		}
		t.evictLocked(now)
		for parent, ch := range c.owned {
			if t.inflight[parent] == ch {
				delete(t.inflight, parent)
			}
			close(ch)
		}
	})
}

func (t *queuedBatchTracker) evictLocked(now time.Time) {
	drop := 0
	for drop < len(t.order) {
		parent := t.order[drop]
		at, ok := t.applied[parent]
		if ok && len(t.order)-drop <= queuedBatchAppliedMax && now.Sub(at) < queuedBatchAppliedTTL {
			break
		}
		delete(t.applied, parent)
		drop++
	}
	if drop > 0 {
		t.order = append([]string(nil), t.order[drop:]...)
	}
}

// appliedAfterWait waits while a batch in this process that contains parent is in flight,
// then reports whether a batch in this process has committed parent. It returns false when
// it does not know, including when the wait is cut short.
func (t *queuedBatchTracker) appliedAfterWait(ctx context.Context, parent string) bool {
	if t == nil || parent == "" {
		return false
	}
	t.mu.Lock()
	ch := t.inflight[parent]
	t.mu.Unlock()
	if ch != nil {
		timer := time.NewTimer(queuedBatchMaxWait)
		select {
		case <-ch:
		case <-ctx.Done():
		case <-timer.C:
		}
		timer.Stop()
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	at, ok := t.applied[parent]
	return ok && t.now().Sub(at) < queuedBatchAppliedTTL
}

func queuedBatchParentIDs(transactions []*model.Transaction) []string {
	ids := make([]string, 0, len(transactions))
	for _, txn := range transactions {
		if txn != nil && txn.ParentTransaction != "" {
			ids = append(ids, txn.ParentTransaction)
		}
	}
	return ids
}
