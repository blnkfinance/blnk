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
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/model"
	"github.com/hibiken/asynq"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func coalescedCleanupFixture(t *testing.T, queues int, hotLane bool) (*Blnk, *asynq.Client, *asynq.Inspector, *redis.Client, *config.Configuration) {
	t.Helper()
	server := miniredis.RunT(t)
	cfg := &config.Configuration{}
	cfg.Queue.TransactionQueue = "new:transaction"
	cfg.Queue.NumberOfQueues = queues
	cfg.Queue.EnableHotLane = hotLane
	cfg.Queue.HotQueueName = "hot_transactions"
	rdb := redis.NewClient(&redis.Options{Addr: server.Addr()})
	opt := asynq.RedisClientOpt{Addr: server.Addr()}
	client := asynq.NewClient(opt)
	inspector := asynq.NewInspector(opt)
	t.Cleanup(func() {
		_ = client.Close()
		_ = inspector.Close()
		_ = rdb.Close()
	})
	return &Blnk{redis: rdb, config: cfg}, client, inspector, rdb, cfg
}

func enqueueQueuedTask(t *testing.T, client *asynq.Client, queue, id string) {
	t.Helper()
	_, err := client.Enqueue(asynq.NewTask(queue, []byte("{}")), asynq.TaskID(id), asynq.Queue(queue))
	require.NoError(t, err)
}

// markActive moves a pending task to active the way asynq's dequeue does.
func markActive(t *testing.T, rdb *redis.Client, queue, id string) {
	t.Helper()
	ctx := context.Background()
	require.NoError(t, rdb.LRem(ctx, asynqPendingKey(queue), 1, id).Err())
	require.NoError(t, rdb.LPush(ctx, "asynq:{"+queue+"}:active", id).Err())
	require.NoError(t, rdb.HSet(ctx, asynqTaskKeyPrefix(queue)+id, "state", "active").Err())
}

func committedChildren(source string, parents ...string) []*model.Transaction {
	out := make([]*model.Transaction, 0, len(parents))
	for i, p := range parents {
		out = append(out, &model.Transaction{TransactionID: fmt.Sprintf("child_%d", i), ParentTransaction: p, Source: source})
	}
	return out
}

func TestRemoveCoalescedMemberTasksDropsOnlyCommittedPendingTasks(t *testing.T) {
	l, client, inspector, rdb, cfg := coalescedCleanupFixture(t, 1, false)
	queue := transactionQueueCandidates(cfg, "bln_src")[0]
	require.Equal(t, "new:transaction_1", queue)

	for _, id := range []string{"txn_leader", "txn_a", "txn_b", "txn_other"} {
		enqueueQueuedTask(t, client, queue, id)
	}
	// The leader's own task is being processed, so it is active, not pending.
	markActive(t, rdb, queue, "txn_leader")

	removed := l.removeCoalescedMemberTasks(context.Background(),
		committedChildren("bln_src", "txn_leader", "txn_a", "txn_b", "txn_never_enqueued"))
	assert.Equal(t, 2, removed)

	for _, id := range []string{"txn_a", "txn_b"} {
		_, err := inspector.GetTaskInfo(queue, id)
		assert.True(t, errors.Is(err, asynq.ErrTaskNotFound), "task %s should be gone, got %v", id, err)
	}
	info, err := inspector.GetTaskInfo(queue, "txn_leader")
	require.NoError(t, err)
	assert.Equal(t, asynq.TaskStateActive, info.State)

	// A transaction that was not in the batch keeps its task.
	info, err = inspector.GetTaskInfo(queue, "txn_other")
	require.NoError(t, err)
	assert.Equal(t, asynq.TaskStatePending, info.State)

	pending, err := rdb.LRange(context.Background(), asynqPendingKey(queue), 0, -1).Result()
	require.NoError(t, err)
	assert.Equal(t, []string{"txn_other"}, pending)
}

func sourceOnQueueOtherThanOne(t *testing.T, cfg *config.Configuration) (string, string) {
	t.Helper()
	for i := 0; i < 1000; i++ {
		source := fmt.Sprintf("bln_src_%d", i)
		queue := transactionQueueCandidates(cfg, source)[0]
		if queue != cfg.Queue.TransactionQueue+"_1" {
			return source, queue
		}
	}
	t.Fatal("could not find a source that hashes off queue 1")
	return "", ""
}

func TestRemoveCoalescedMemberTasksUsesHashedQueueWithTwentyQueues(t *testing.T) {
	l, client, inspector, _, cfg := coalescedCleanupFixture(t, 20, false)
	source, queue := sourceOnQueueOtherThanOne(t, cfg)
	require.NotEqual(t, "new:transaction_1", queue)

	for _, id := range []string{"txn_a", "txn_b"} {
		enqueueQueuedTask(t, client, queue, id)
	}
	// A leftover task on queue 1 must stay: cleanup follows the source hash.
	enqueueQueuedTask(t, client, "new:transaction_1", "txn_other_shard")

	removed := l.removeCoalescedMemberTasks(context.Background(), committedChildren(source, "txn_a", "txn_b"))
	assert.Equal(t, 2, removed)

	for _, id := range []string{"txn_a", "txn_b"} {
		_, err := inspector.GetTaskInfo(queue, id)
		assert.True(t, errors.Is(err, asynq.ErrTaskNotFound), "task %s should be gone from %s, got %v", id, queue, err)
	}
	info, err := inspector.GetTaskInfo("new:transaction_1", "txn_other_shard")
	require.NoError(t, err)
	assert.Equal(t, asynq.TaskStatePending, info.State)
}

func TestRemoveCoalescedMemberTasksLeavesScheduledTasks(t *testing.T) {
	l, client, inspector, _, cfg := coalescedCleanupFixture(t, 4, false)
	queue := transactionQueueCandidates(cfg, "bln_src")[0]
	_, err := client.Enqueue(asynq.NewTask(queue, []byte("{}")), asynq.TaskID("txn_later"), asynq.Queue(queue), asynq.ProcessIn(3600e9))
	require.NoError(t, err)
	enqueueQueuedTask(t, client, queue, "txn_now")

	removed := l.removeCoalescedMemberTasks(context.Background(), committedChildren("bln_src", "txn_now", "txn_later"))
	assert.Equal(t, 1, removed)
	info, err := inspector.GetTaskInfo(queue, "txn_later")
	require.NoError(t, err)
	assert.Equal(t, asynq.TaskStateScheduled, info.State)
}

func TestRemoveCoalescedMemberTasksChecksHotLaneQueue(t *testing.T) {
	l, client, inspector, _, cfg := coalescedCleanupFixture(t, 1, true)
	queues := transactionQueueCandidates(cfg, "bln_src")
	require.Equal(t, []string{"new:transaction_1", "hot_transactions"}, queues)
	enqueueQueuedTask(t, client, "hot_transactions", "txn_hot_a")
	enqueueQueuedTask(t, client, "hot_transactions", "txn_hot_b")

	removed := l.removeCoalescedMemberTasks(context.Background(), committedChildren("bln_src", "txn_hot_a", "txn_hot_b"))
	assert.Equal(t, 2, removed)
	_, err := inspector.GetTaskInfo("hot_transactions", "txn_hot_a")
	assert.True(t, errors.Is(err, asynq.ErrTaskNotFound))
}

func TestRemoveCoalescedMemberTasksChunksLargeBatches(t *testing.T) {
	l, client, _, rdb, cfg := coalescedCleanupFixture(t, 1, false)
	queue := transactionQueueCandidates(cfg, "bln_src")[0]
	parents := make([]string, 0, coalescedTaskRemovalChunk+7)
	for i := 0; i < coalescedTaskRemovalChunk+7; i++ {
		id := fmt.Sprintf("txn_%04d", i)
		enqueueQueuedTask(t, client, queue, id)
		parents = append(parents, id)
	}
	removed := l.removeCoalescedMemberTasks(context.Background(), committedChildren("bln_src", parents...))
	assert.Equal(t, len(parents), removed)
	n, err := rdb.LLen(context.Background(), asynqPendingKey(queue)).Result()
	require.NoError(t, err)
	assert.Zero(t, n)
}

func TestRemoveCoalescedMemberTasksIsBestEffort(t *testing.T) {
	l, client, _, rdb, cfg := coalescedCleanupFixture(t, 1, false)
	queue := transactionQueueCandidates(cfg, "bln_src")[0]
	enqueueQueuedTask(t, client, queue, "txn_a")
	enqueueQueuedTask(t, client, queue, "txn_b")
	require.NoError(t, rdb.Close())
	// Redis is unreachable: nothing is removed and nothing panics; the tasks are later
	// acknowledged through the already-applied path.
	assert.Zero(t, l.removeCoalescedMemberTasks(context.Background(), committedChildren("bln_src", "txn_a", "txn_b")))

	// A single committed transaction is not a batch; nothing to remove.
	assert.Zero(t, (&Blnk{}).removeCoalescedMemberTasks(context.Background(), committedChildren("bln_src", "txn_a")))
}

// realQueueFixture builds the queue the API and workers use (NewQueue), on miniredis.
func realQueueFixture(t *testing.T) (*Blnk, *Queue, *asynq.Inspector, *redis.Client) {
	t.Helper()
	return realQueueFixtureWithQueues(t, 1)
}

func realQueueFixtureWithQueues(t *testing.T, queues int) (*Blnk, *Queue, *asynq.Inspector, *redis.Client) {
	t.Helper()
	server := miniredis.RunT(t)
	cfg := &config.Configuration{}
	cfg.Redis.Dns = server.Addr()
	cfg.Queue.TransactionQueue = "new:transaction"
	cfg.Queue.NumberOfQueues = queues
	cfg.Queue.MaxRetryAttempts = 3
	rdb := redis.NewClient(&redis.Options{Addr: server.Addr()})
	client := asynq.NewClient(asynq.RedisClientOpt{Addr: server.Addr()})
	q := NewQueue(cfg, client, rdb)
	t.Cleanup(func() {
		_ = client.Close()
		_ = q.Inspector.Close()
		_ = rdb.Close()
	})
	return &Blnk{redis: rdb, config: cfg, queue: q}, q, q.Inspector, rdb
}

// queuedRow is a QUEUED row as the accept path saves it.
func queuedRow(id, ref, source string) *model.Transaction {
	return &model.Transaction{TransactionID: id, Reference: ref, Source: source, Destination: "bln_dst",
		Currency: "USD", Status: StatusQueued}
}

func TestQueuedTaskIDIsTheQueuedRowID(t *testing.T) {
	row := queuedRow("txn_row", "ref_1", "bln_src")
	copyTxn := createQueueCopy(row, row.Reference)
	assert.NotEqual(t, row.TransactionID, copyTxn.TransactionID)
	assert.Equal(t, "txn_row", queuedTaskID(copyTxn))

	// A leader rebuilds the same task ID from the row, though the copy gets a new ID.
	assert.Equal(t, queuedTaskID(copyTxn), queuedTaskID(createQueueCopy(row, row.Reference)))

	// A commit of an inflight transaction keeps its own ID: an inflight transaction can be
	// committed in parts, and each part must be its own task.
	commit1 := &model.Transaction{TransactionID: "txn_c1", ParentTransaction: "txn_inflight", Status: StatusCommit}
	commit2 := &model.Transaction{TransactionID: "txn_c2", ParentTransaction: "txn_inflight", Status: StatusCommit}
	assert.Equal(t, "txn_c1", queuedTaskID(commit1))
	assert.NotEqual(t, queuedTaskID(commit1), queuedTaskID(commit2))
}

func TestLeaderCleanupRemovesTasksEnqueuedByTheAcceptPath(t *testing.T) {
	l, q, inspector, rdb := realQueueFixture(t)
	ctx := context.Background()
	rows := []*model.Transaction{
		queuedRow("txn_leader", "ref_l", "bln_src"),
		queuedRow("txn_m1", "ref_1", "bln_src"),
		queuedRow("txn_m2", "ref_2", "bln_src"),
		queuedRow("txn_unrelated", "ref_3", "bln_src"),
	}
	for _, row := range rows {
		require.NoError(t, q.Enqueue(ctx, createQueueCopy(row, row.Reference)))
	}
	queue := q.balanceQueueName("bln_src")
	markActive(t, rdb, queue, "txn_leader")

	// The leader rebuilds each member the way buildQueuedCoalescingBatchForScope does.
	committed := []*model.Transaction{createQueueCopy(rows[0], rows[0].Reference)}
	for _, row := range rows[1:3] {
		committed = append(committed, createQueueCopy(row, row.Reference))
	}
	assert.Equal(t, 2, l.removeCoalescedMemberTasks(ctx, committed))

	for _, id := range []string{"txn_m1", "txn_m2"} {
		_, err := inspector.GetTaskInfo(queue, id)
		assert.True(t, errors.Is(err, asynq.ErrTaskNotFound), "member task %s should be removed, got %v", id, err)
	}
	info, err := inspector.GetTaskInfo(queue, "txn_leader")
	require.NoError(t, err)
	assert.Equal(t, asynq.TaskStateActive, info.State)
	info, err = inspector.GetTaskInfo(queue, "txn_unrelated")
	require.NoError(t, err)
	assert.Equal(t, asynq.TaskStatePending, info.State)
}

func TestLeaderCleanupRemovesTasksEnqueuedAcrossTwentyQueues(t *testing.T) {
	l, q, inspector, rdb := realQueueFixtureWithQueues(t, 20)
	ctx := context.Background()
	source, queue := sourceOnQueueOtherThanOne(t, l.Config())
	require.Equal(t, queue, q.balanceQueueName(source))

	rows := []*model.Transaction{
		queuedRow("txn_leader", "ref_l", source),
		queuedRow("txn_m1", "ref_1", source),
		queuedRow("txn_m2", "ref_2", source),
		queuedRow("txn_unrelated", "ref_3", source),
	}
	for _, row := range rows {
		require.NoError(t, q.Enqueue(ctx, createQueueCopy(row, row.Reference)))
	}
	markActive(t, rdb, queue, "txn_leader")

	committed := []*model.Transaction{createQueueCopy(rows[0], rows[0].Reference)}
	for _, row := range rows[1:3] {
		committed = append(committed, createQueueCopy(row, row.Reference))
	}
	assert.Equal(t, 2, l.removeCoalescedMemberTasks(ctx, committed))

	for _, id := range []string{"txn_m1", "txn_m2"} {
		_, err := inspector.GetTaskInfo(queue, id)
		assert.True(t, errors.Is(err, asynq.ErrTaskNotFound), "member task %s should be removed, got %v", id, err)
	}
	info, err := inspector.GetTaskInfo(queue, "txn_leader")
	require.NoError(t, err)
	assert.Equal(t, asynq.TaskStateActive, info.State)
	info, err = inspector.GetTaskInfo(queue, "txn_unrelated")
	require.NoError(t, err)
	assert.Equal(t, asynq.TaskStatePending, info.State)
}

func TestSplitLegsGetTheirOwnTasksAndAreCleanedUp(t *testing.T) {
	l, q, inspector, _ := realQueueFixture(t)
	ctx := context.Background()
	original := &model.Transaction{TransactionID: "txn_original", Reference: "ref_split", Source: "bln_src",
		Destination: "bln_dst", Currency: "USD", Status: StatusQueued}
	legs := []*model.Transaction{
		{TransactionID: "txn_leg1", Source: "bln_src", Destination: "bln_d1", Currency: "USD", Status: StatusQueued},
		{TransactionID: "txn_leg2", Source: "bln_src", Destination: "bln_d2", Currency: "USD", Status: StatusQueued},
	}
	updateSplitTransactions(legs, original.TransactionID, original.Reference)
	copies := make([]*model.Transaction, 0, len(legs))
	for _, leg := range legs {
		// processSplitTransactions saves each leg as its own row, then copies it.
		c := createQueueCopy(leg, leg.Reference)
		copies = append(copies, c)
	}
	require.NoError(t, enqueueTransactions(ctx, q, original, copies))
	require.NotEqual(t, queuedTaskID(copies[0]), queuedTaskID(copies[1]))

	queue := q.balanceQueueName("bln_src")
	for _, leg := range legs {
		info, err := inspector.GetTaskInfo(queue, leg.TransactionID)
		require.NoError(t, err, "leg %s should have its own task", leg.TransactionID)
		assert.Equal(t, asynq.TaskStatePending, info.State)
	}

	rebuilt := []*model.Transaction{createQueueCopy(legs[0], legs[0].Reference), createQueueCopy(legs[1], legs[1].Reference)}
	assert.Equal(t, 2, l.removeCoalescedMemberTasks(ctx, rebuilt))
	for _, leg := range legs {
		_, err := inspector.GetTaskInfo(queue, leg.TransactionID)
		assert.True(t, errors.Is(err, asynq.ErrTaskNotFound))
	}
}

func TestEnqueueOfAnAlreadyQueuedRowSucceedsWithoutADuplicate(t *testing.T) {
	_, q, inspector, rdb := realQueueFixture(t)
	ctx := context.Background()
	row := queuedRow("txn_row", "ref_1", "bln_src")
	require.NoError(t, q.Enqueue(ctx, createQueueCopy(row, row.Reference)))
	// A second enqueue of the same row (a retry, recovery) is a no-op while the task is live.
	require.NoError(t, q.Enqueue(ctx, createQueueCopy(row, row.Reference)))

	queue := q.balanceQueueName("bln_src")
	n, err := rdb.LLen(ctx, asynqPendingKey(queue)).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(1), n)

	// Active counts as queued too.
	markActive(t, rdb, queue, "txn_row")
	require.NoError(t, q.Enqueue(ctx, createQueueCopy(row, row.Reference)))
	info, err := inspector.GetTaskInfo(queue, "txn_row")
	require.NoError(t, err)
	assert.Equal(t, asynq.TaskStateActive, info.State)
}

func TestEnqueueReplacesAnArchivedTaskForARowStillQueued(t *testing.T) {
	_, q, inspector, _ := realQueueFixture(t)
	ctx := context.Background()
	row := queuedRow("txn_row", "ref_1", "bln_src")
	require.NoError(t, q.Enqueue(ctx, createQueueCopy(row, row.Reference)))
	queue := q.balanceQueueName("bln_src")
	require.NoError(t, inspector.ArchiveTask(queue, "txn_row"))
	info, err := inspector.GetTaskInfo(queue, "txn_row")
	require.NoError(t, err)
	require.Equal(t, asynq.TaskStateArchived, info.State)

	// The archived task will never run again, so re-enqueueing the row replaces it.
	require.NoError(t, q.Enqueue(ctx, createQueueCopy(row, row.Reference)))
	info, err = inspector.GetTaskInfo(queue, "txn_row")
	require.NoError(t, err)
	assert.Equal(t, asynq.TaskStatePending, info.State)
}
