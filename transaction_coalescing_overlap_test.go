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
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/database/mocks"
	"github.com/blnkfinance/blnk/model"
	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// queueOverlapTransactions queues n transfers of 1.00 from source to destination and returns
// the queue copies a worker would receive, in queue order.
func queueOverlapTransactions(t *testing.T, b *Blnk, source, destination string, n int) []*model.Transaction {
	t.Helper()
	ctx := context.Background()
	copies := make([]*model.Transaction, 0, n)
	for i := 0; i < n; i++ {
		pending, err := b.QueueTransaction(ctx, &model.Transaction{
			Source: source, Destination: destination,
			Amount: 1, Precision: 100, Currency: "USD",
			Reference: model.GenerateUUIDWithSuffix("overlap"),
		})
		require.NoError(t, err)
		copies = append(copies, createQueueCopy(pending, pending.Reference))
	}
	return copies
}

// requireAppliedExactlyOnce checks that every queued original has exactly one child.
func requireAppliedExactlyOnce(t *testing.T, ds database.IDataSource, copies []*model.Transaction) {
	t.Helper()
	parents := queuedBatchParentIDs(copies)
	applied, err := ds.GetAppliedQueuedParents(context.Background(), parents)
	require.NoError(t, err)
	require.Len(t, applied, len(parents), "every queued transaction must be applied")
	for _, parent := range parents {
		children, err := ds.GetTransactionsByParent(context.Background(), parent, 10, 0)
		require.NoError(t, err)
		require.Len(t, children, 1, "queued transaction %s must be applied exactly once", parent)
	}
}

func failOpenCount(hook *test.Hook) int {
	n := 0
	for _, e := range hook.AllEntries() {
		if e.Level == logrus.WarnLevel && strings.Contains(e.Message, "transaction coalescing failed open") {
			n++
		}
	}
	return n
}

func TestCoalescedBatchSkipsMembersAnotherBatchApplied(t *testing.T) {
	b, ds := newCoreTestBlnk(t)
	feeder, source := newBalancePair(t, ds)
	_, destination := newBalancePair(t, ds)
	recordAppliedTxn(t, b, feeder.BalanceID, source.BalanceID, 100)

	copies := queueOverlapTransactions(t, b, source.BalanceID, destination.BalanceID, 30)
	ctx := context.Background()

	// Two leaders built their batches before either took the lock, with ten members in
	// common; the second leader is not in the first batch. The second batch must apply only
	// what the first one did not.
	second := append([]*model.Transaction{copies[20]}, copies[10:20]...)
	second = append(second, copies[21:30]...)
	require.NoError(t, b.persistQueuedTransactionBatch(ctx, copies[0:20], nil))
	require.NoError(t, b.persistQueuedTransactionBatch(ctx, second, nil),
		"members already applied by another batch must be dropped, not fail the batch")

	requireAppliedExactlyOnce(t, ds, copies)
	after, err := ds.GetBalanceByIDLite(source.BalanceID)
	require.NoError(t, err)
	require.Equal(t, "7000", after.Balance.String(), "100.00 funded minus 30 x 1.00")
	credited, err := ds.GetBalanceByIDLite(destination.BalanceID)
	require.NoError(t, err)
	require.Equal(t, "3000", credited.Balance.String())
}

func TestCoalescedBatchWithAppliedLeaderIsAcknowledged(t *testing.T) {
	b, ds := newCoreTestBlnk(t)
	feeder, source := newBalancePair(t, ds)
	_, destination := newBalancePair(t, ds)
	recordAppliedTxn(t, b, feeder.BalanceID, source.BalanceID, 100)

	copies := queueOverlapTransactions(t, b, source.BalanceID, destination.BalanceID, 6)
	ctx := context.Background()
	require.NoError(t, b.persistQueuedTransactionBatch(ctx, copies[0:4], nil))
	err := b.persistQueuedTransactionBatch(ctx, []*model.Transaction{copies[1], copies[4], copies[5]}, nil)
	require.ErrorIs(t, err, errQueuedBatchLeaderApplied, "a batch whose leader is applied must not apply its members")

	applied, err := ds.GetAppliedQueuedParents(ctx, queuedBatchParentIDs(copies))
	require.NoError(t, err)
	require.Len(t, applied, 4, "the abandoned batch must not have applied anything")
}

// runConcurrentQueueWorkers processes every task through ProcessQueuedTransaction with the
// given number of workers taking tasks in queue order, as the queue workers do, and fails on
// any error the queue worker would not acknowledge.
func runConcurrentQueueWorkers(t *testing.T, b *Blnk, copies []*model.Transaction, workers int) {
	t.Helper()
	tasks := make(chan *model.Transaction)
	var wg sync.WaitGroup
	errs := make(chan error, len(copies))
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for txn := range tasks {
				_, err := b.ProcessQueuedTransaction(context.Background(), txn, false)
				// The queue worker acknowledges a duplicate reference: the task was applied by
				// another worker between its checks and its single-transaction attempt.
				if err != nil && !IsDuplicateReferenceError(err) {
					errs <- err
				}
			}
		}()
	}
	for _, txn := range copies {
		task := *txn
		tasks <- &task
	}
	close(tasks)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
}

func TestConcurrentCoalescingLeadersApplyEachTransactionOnceWithoutFailingOpen(t *testing.T) {
	for _, tc := range []struct {
		name    string
		tracker bool
	}{
		{name: "one worker process", tracker: true},
		{name: "separate worker processes", tracker: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, ds := newCoreTestBlnk(t)
			b.Config().Transaction.EnableCoalescing = true
			b.Config().Transaction.BatchSize = 10
			b.Config().Transaction.LockWaitTimeout = 20 * time.Second
			if !tc.tracker {
				// Without the in-process tracker every leader only has the database to go
				// on, as when the workers run in separate processes.
				b.queuedBatches = nil
			}
			feeder, source := newBalancePair(t, ds)
			_, destination := newBalancePair(t, ds)
			recordAppliedTxn(t, b, feeder.BalanceID, source.BalanceID, 1000)

			copies := queueOverlapTransactions(t, b, source.BalanceID, destination.BalanceID, 120)

			hook := test.NewGlobal()
			defer hook.Reset()
			runConcurrentQueueWorkers(t, b, copies, 8)

			require.Zero(t, failOpenCount(hook), "overlapping leaders must not fail open")
			requireAppliedExactlyOnce(t, ds, copies)
			after, err := ds.GetBalanceByIDLite(source.BalanceID)
			require.NoError(t, err)
			require.Equal(t, "88000", after.Balance.String(), "1000.00 funded minus 120 x 1.00")
		})
	}
}

func TestTryRecordQueuedTransactionBatch_NoCandidatesSkipsSiblingLookups(t *testing.T) {
	config.MockConfig(&config.Configuration{Queue: config.QueueConfig{NumberOfQueues: 1}})
	ds := &mocks.MockDataSource{}
	txn := eligibleQueuedTxn()
	ds.On("GetQueuedCoalescingState", mock.Anything, txn.ParentTransaction, txn.Source, txn.Destination, txn.Currency, txn.CreatedAt).
		Return(false, false, nil).Once()

	l := &Blnk{
		datasource: ds,
		config: &config.Configuration{
			Transaction: config.TransactionConfig{EnableCoalescing: true, BatchSize: 10},
		},
	}
	handled, err := l.TryRecordQueuedTransactionBatch(context.Background(), txn)
	require.NoError(t, err)
	require.False(t, handled, "nothing to coalesce with: the caller takes the single path")
	ds.AssertExpectations(t)
	ds.AssertNotCalled(t, "GetQueuedTransactionsForCoalescing", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
	ds.AssertNotCalled(t, "GetQueuedTransactionsForSourceCoalescing", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
	ds.AssertNotCalled(t, "GetQueuedTransactionsForDestinationCoalescing", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
	ds.AssertNotCalled(t, "QueuedTransactionHasChild", mock.Anything, mock.Anything)
}

func TestGetQueuedCoalescingStateAgainstDatabase(t *testing.T) {
	b, ds := newCoreTestBlnk(t)
	feeder, source := newBalancePair(t, ds)
	other, destination := newBalancePair(t, ds)
	recordAppliedTxn(t, b, feeder.BalanceID, source.BalanceID, 100)
	recordAppliedTxn(t, b, feeder.BalanceID, other.BalanceID, 100)
	ctx := context.Background()

	state := func(txn *model.Transaction) (bool, bool) {
		t.Helper()
		applied, has, err := ds.GetQueuedCoalescingState(ctx, txn.ParentTransaction, txn.Source, txn.Destination, txn.Currency, txn.CreatedAt)
		require.NoError(t, err)
		return applied, has
	}

	alone := queueOverlapTransactions(t, b, source.BalanceID, destination.BalanceID, 1)[0]
	applied, has := state(alone)
	require.False(t, applied)
	require.False(t, has, "a lone queued transaction has nothing to coalesce with")

	// A later transaction that shares only the destination is a candidate.
	sharesDestination := queueOverlapTransactions(t, b, other.BalanceID, destination.BalanceID, 1)[0]
	_, has = state(alone)
	require.True(t, has, "a later transaction with the same destination is a candidate")
	_, has = state(sharesDestination)
	require.False(t, has, "only transactions created at or after the leader count")

	// Once the later one is applied it stops being a candidate, and it reports itself applied.
	require.NoError(t, b.persistQueuedTransactionBatch(ctx, []*model.Transaction{sharesDestination}, nil))
	_, has = state(alone)
	require.False(t, has, "applied transactions are not candidates")
	applied, _ = state(sharesDestination)
	require.True(t, applied)
}
