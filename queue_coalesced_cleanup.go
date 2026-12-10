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
	"fmt"

	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/model"
	"github.com/redis/go-redis/v9"
	"github.com/sirupsen/logrus"
)

// coalescedTaskRemovalChunk caps the task IDs sent in one script call, so a large batch does
// not hold Redis for long in a single call.
const coalescedTaskRemovalChunk = 500

// removePendingQueuedTasksScript removes still-pending transaction tasks from one asynq queue.
// It only touches a task whose state is "pending": a task a worker has already dequeued
// ("active"), or one waiting in another state, is left alone and handled as before. Removal is
// what asynq's own task deletion does (drop the ID from the pending list, then the task hash),
// except the pending list is scanned from its tail, where the oldest tasks, and so the members
// of a coalesced batch, sit.
//
// KEYS[1] = asynq:{queue}:pending
// ARGV[1] = asynq:{queue}:t: (task key prefix), ARGV[2..] = task IDs
var removePendingQueuedTasksScript = redis.NewScript(`
local removed = 0
for i = 2, #ARGV do
	local id = ARGV[i]
	local key = ARGV[1] .. id
	if redis.call("HGET", key, "state") == "pending" then
		if redis.call("LREM", KEYS[1], -1, id) > 0 then
			local unique_key = redis.call("HGET", key, "unique_key")
			if unique_key and unique_key ~= "" and redis.call("GET", unique_key) == id then
				redis.call("DEL", unique_key)
			end
			redis.call("DEL", key)
			removed = removed + 1
		end
	end
end
return removed`)

func asynqPendingKey(queue string) string    { return "asynq:{" + queue + "}:pending" }
func asynqTaskKeyPrefix(queue string) string { return "asynq:{" + queue + "}:t:" }

// transactionQueueCandidates returns the queues a transaction task for this source may sit in:
// its balance queue (see Queue.balanceQueueName) and, when the hot lane is on, the hot queue.
func transactionQueueCandidates(cfg *config.Configuration, source string) []string {
	n := cfg.Queue.NumberOfQueues
	if n <= 0 {
		n = 1
	}
	queues := []string{fmt.Sprintf("%s_%d", cfg.Queue.TransactionQueue, hashBalanceID(source)%n+1)}
	if cfg.Queue.EnableHotLane && cfg.Queue.HotQueueName != "" {
		queues = append(queues, cfg.Queue.HotQueueName)
	}
	return queues
}

// removeCoalescedMemberTasks drops the pending queue tasks of transactions a coalesced batch
// has just committed. Each queued transaction is enqueued under its own task ID (the QUEUED
// row's ID, see queuedTaskID), so once a batch leader applies up to BatchSize siblings their
// tasks have no work left; without this, every one of them is still dequeued by the worker
// and acknowledged through the "already applied" path one at a time.
//
// It runs only after the batch transaction has committed, and it is best effort: a task that
// is already active, or that this call fails to remove (Redis error, crash before it runs),
// is still dequeued later and acknowledged as a no-op by tryRecordQueuedTransactionBatch,
// exactly as before. It never removes a task whose transaction did not commit.
func (l *Blnk) removeCoalescedMemberTasks(ctx context.Context, committed []*model.Transaction) int {
	if l == nil || l.redis == nil || len(committed) < 2 {
		return 0
	}
	cfg := l.Config()
	if cfg == nil {
		return 0
	}

	byQueue := make(map[string][]string)
	order := make([]string, 0, 2)
	for _, txn := range committed {
		if txn == nil || txn.ParentTransaction == "" {
			continue
		}
		for _, queue := range transactionQueueCandidates(cfg, txn.Source) {
			if _, ok := byQueue[queue]; !ok {
				order = append(order, queue)
			}
			byQueue[queue] = append(byQueue[queue], txn.ParentTransaction)
		}
	}

	removed := 0
	for _, queue := range order {
		ids := byQueue[queue]
		for start := 0; start < len(ids); start += coalescedTaskRemovalChunk {
			end := start + coalescedTaskRemovalChunk
			if end > len(ids) {
				end = len(ids)
			}
			args := make([]interface{}, 0, end-start+1)
			args = append(args, asynqTaskKeyPrefix(queue))
			for _, id := range ids[start:end] {
				args = append(args, id)
			}
			n, err := removePendingQueuedTasksScript.Run(ctx, l.redis, []string{asynqPendingKey(queue)}, args...).Int()
			if err != nil {
				logrus.WithError(err).WithFields(logrus.Fields{
					"queue": queue,
					"tasks": end - start,
				}).Warn("could not remove coalesced member tasks; they will be acknowledged as already applied")
				break
			}
			removed += n
		}
	}
	return removed
}
