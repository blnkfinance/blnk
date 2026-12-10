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
	"testing"
	"time"

	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/database/mocks"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestQueuedBatchTracker_NilIsANoOp(t *testing.T) {
	var tracker *queuedBatchTracker
	claim := tracker.claim([]string{"p1"})
	claim.done([]string{"p1"})
	assert.False(t, tracker.appliedAfterWait(context.Background(), "p1"))
}

func TestQueuedBatchTracker_UnknownParentIsNotApplied(t *testing.T) {
	tracker := newQueuedBatchTracker()
	assert.False(t, tracker.appliedAfterWait(context.Background(), "p1"))
	assert.False(t, tracker.appliedAfterWait(context.Background(), ""))
}

func TestQueuedBatchTracker_WaitsForInFlightBatchAndSeesCommit(t *testing.T) {
	tracker := newQueuedBatchTracker()
	claim := tracker.claim([]string{"p1", "p2"})

	result := make(chan bool, 1)
	go func() { result <- tracker.appliedAfterWait(context.Background(), "p2") }()

	select {
	case <-result:
		t.Fatal("a task in an in-flight batch must wait for it")
	case <-time.After(50 * time.Millisecond):
	}
	claim.done([]string{"p1", "p2"})
	select {
	case applied := <-result:
		assert.True(t, applied)
	case <-time.After(2 * time.Second):
		t.Fatal("waiter was not released")
	}
	claim.done(nil) // second call is a no-op
	assert.True(t, tracker.appliedAfterWait(context.Background(), "p1"))
}

func TestQueuedBatchTracker_FailedBatchLeavesTasksToTheDatabase(t *testing.T) {
	tracker := newQueuedBatchTracker()
	claim := tracker.claim([]string{"p1", "p2"})
	claim.done(nil)
	assert.False(t, tracker.appliedAfterWait(context.Background(), "p1"))
	assert.False(t, tracker.appliedAfterWait(context.Background(), "p2"))
}

func TestQueuedBatchTracker_DroppedMembersAreNotRemembered(t *testing.T) {
	tracker := newQueuedBatchTracker()
	claim := tracker.claim([]string{"p1", "p2", "p3"})
	claim.done([]string{"p1", "p3"})
	assert.True(t, tracker.appliedAfterWait(context.Background(), "p1"))
	assert.False(t, tracker.appliedAfterWait(context.Background(), "p2"), "only committed members count as applied")
	assert.True(t, tracker.appliedAfterWait(context.Background(), "p3"))
}

func TestQueuedBatchTracker_SecondClaimLeavesOwnedParentsAlone(t *testing.T) {
	tracker := newQueuedBatchTracker()
	first := tracker.claim([]string{"p1", "p2"})
	second := tracker.claim([]string{"p2", "p3"})
	second.done(nil)

	tracker.mu.Lock()
	_, stillInFlight := tracker.inflight["p2"]
	tracker.mu.Unlock()
	require.True(t, stillInFlight, "p2 belongs to the first claim and stays in flight")

	first.done([]string{"p1", "p2"})
	assert.True(t, tracker.appliedAfterWait(context.Background(), "p2"))
}

func TestQueuedBatchTracker_WaitStopsWithContext(t *testing.T) {
	tracker := newQueuedBatchTracker()
	claim := tracker.claim([]string{"p1"})
	defer claim.done(nil)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	start := time.Now()
	assert.False(t, tracker.appliedAfterWait(ctx, "p1"))
	assert.Less(t, time.Since(start), time.Second)
}

func TestQueuedBatchTracker_ForgetsAfterTTL(t *testing.T) {
	tracker := newQueuedBatchTracker()
	now := time.Now()
	tracker.now = func() time.Time { return now }
	tracker.claim([]string{"p1"}).done([]string{"p1"})
	require.True(t, tracker.appliedAfterWait(context.Background(), "p1"))

	now = now.Add(queuedBatchAppliedTTL + time.Second)
	assert.False(t, tracker.appliedAfterWait(context.Background(), "p1"))
	tracker.claim(nil).done([]string{"p2"})
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	assert.NotContains(t, tracker.applied, "p1", "expired entries are evicted on the next commit")
	assert.Equal(t, []string{"p2"}, tracker.order)
}

func TestQueuedBatchParentIDs(t *testing.T) {
	ids := queuedBatchParentIDs([]*model.Transaction{
		{ParentTransaction: "a"}, nil, {ParentTransaction: ""}, {ParentTransaction: "b"},
	})
	assert.Equal(t, []string{"a", "b"}, ids)
}

func TestTryRecordQueuedTransactionBatch_LocalBatchCommitAcknowledgesWithoutDatabase(t *testing.T) {
	config.MockConfig(&config.Configuration{Queue: config.QueueConfig{NumberOfQueues: 1}})
	ds := &mocks.MockDataSource{}
	txn := eligibleQueuedTxn()
	tracker := newQueuedBatchTracker()
	tracker.claim([]string{txn.ParentTransaction}).done([]string{txn.ParentTransaction})

	l := &Blnk{
		datasource:    ds,
		queuedBatches: tracker,
		config: &config.Configuration{
			Transaction: config.TransactionConfig{EnableCoalescing: true, BatchSize: 10},
		},
	}
	handled, err := l.TryRecordQueuedTransactionBatch(context.Background(), txn)
	require.NoError(t, err)
	assert.True(t, handled)
	// The mock has no expectations, so any database call would have panicked.
	ds.AssertExpectations(t)
}
