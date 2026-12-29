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
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/database"
	dbmocks "github.com/blnkfinance/blnk/database/mocks"
	"github.com/blnkfinance/blnk/model"
	"github.com/brianvoe/gofakeit/v6"
	"github.com/hibiken/asynq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
)

// lostAtomicBulk is a queued atomic bulk request whose items' tasks were
// lost after their rows were saved, so only queue recovery can land them.
type lostAtomicBulk struct {
	id        string
	src       string
	dsts      []string
	tasks     []*model.Transaction
	rows      []*model.Transaction
	inspector *asynq.Inspector
	webhooks  string
}

// queueLostAtomicBulk queues an atomic bulk request paying the amounts from a
// source that holds 100, then drops the batch's task. Tasks and rows are in
// request order.
func queueLostAtomicBulk(t *testing.T, b *Blnk, ds database.IDataSource, runAsync bool, amounts ...float64) *lostAtomicBulk {
	t.Helper()
	ctx := context.Background()

	suffix := strings.ToLower(gofakeit.LetterN(8))
	cfg := b.Config()
	cfg.Queue.TransactionQueue = "transaction_queue_recovery_" + suffix
	cfg.Queue.WebhookQueue = "webhook_queue_recovery_" + suffix
	// Webhooks are only enqueued here; nothing serves this queue.
	cfg.Notification.Webhook.Url = "http://127.0.0.1:1/recovery"
	queue := cfg.Queue.TransactionQueue + "_1"
	inspector := asynq.NewInspector(asynq.RedisClientOpt{Addr: cfg.Redis.Dns})
	t.Cleanup(func() {
		_ = inspector.DeleteQueue(queue, true)
		_ = inspector.DeleteQueue(cfg.Queue.WebhookQueue, true)
		_ = inspector.Close()
	})

	funding, src := newBalancePair(t, ds)
	recordAppliedTxn(t, b, funding.BalanceID, src.BalanceID, 100)
	bulk := &lostAtomicBulk{src: src.BalanceID, inspector: inspector, webhooks: cfg.Queue.WebhookQueue}
	var items []*model.Transaction
	for _, amount := range amounts {
		dst, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: "general_ledger_id"})
		require.NoError(t, err)
		bulk.dsts = append(bulk.dsts, dst.BalanceID)
		items = append(items, &model.Transaction{Reference: "ref_" + gofakeit.UUID(), Source: src.BalanceID, Destination: dst.BalanceID, Amount: amount, Precision: 100, Currency: "USD"})
	}
	result, err := b.CreateBulkTransactions(ctx, &model.BulkTransactionRequest{Atomic: true, RunAsync: runAsync, Transactions: items})
	require.NoError(t, err)
	bulk.id = result.BatchID

	var task *asynq.TaskInfo
	deadline := time.Now().Add(10 * time.Second)
	for task == nil {
		require.True(t, time.Now().Before(deadline), "the batch was not queued")
		time.Sleep(50 * time.Millisecond)
		task, _ = inspector.GetTaskInfo(queue, bulk.id)
	}
	var batch QueuedAtomicBatch
	require.NoError(t, json.Unmarshal(task.Payload, &batch))
	require.NoError(t, inspector.DeleteTask(queue, task.ID))
	bulk.tasks = batch.Transactions
	require.Len(t, bulk.tasks, len(amounts))
	for _, txn := range bulk.tasks {
		require.Equal(t, bulk.id, txn.MetaData["QUEUED_PARENT_TRANSACTION"])
		row, err := ds.GetTransaction(ctx, txn.ParentTransaction)
		require.NoError(t, err)
		require.Equal(t, StatusQueued, row.Status)
		bulk.rows = append(bulk.rows, row)
	}
	return bulk
}

// bulkEvents lists the bulk_transaction.* webhooks enqueued for the batch.
func (bulk *lostAtomicBulk) bulkEvents(t *testing.T) []string {
	t.Helper()
	tasks, _ := bulk.inspector.ListPendingTasks(bulk.webhooks, asynq.PageSize(100))
	var events []string
	for _, task := range tasks {
		var hook struct {
			Event string `json:"event"`
			Data  struct {
				BatchID string `json:"batch_id"`
			} `json:"data"`
		}
		require.NoError(t, json.Unmarshal(task.Payload, &hook))
		if strings.HasPrefix(hook.Event, "bulk_transaction.") && hook.Data.BatchID == bulk.id {
			events = append(events, hook.Event)
		}
	}
	return events
}

func balanceOf(t *testing.T, ds database.IDataSource, id string) string {
	t.Helper()
	balance, err := ds.GetBalanceByIDLite(id)
	require.NoError(t, err)
	return balance.Balance.String()
}

// A stuck item of an atomic batch that has already failed is rejected by
// recovery, not applied after the batch was rolled back and reported.
func TestRecovery_StuckItemOfFailedAtomicBatchIsRejected(t *testing.T) {
	b, ds := newCoreTestBlnk(t)
	ctx := context.Background()
	bulk := queueLostAtomicBulk(t, b, ds, false, 50, 500)

	// The worker refuses the 500, which fails the batch with nothing applied.
	_, err := b.RejectTransaction(ctx, bulk.tasks[1], "insufficient funds")
	require.NoError(t, err)
	require.Equal(t, []string{"bulk_transaction.failed"}, bulk.bulkEvents(t))

	require.NoError(t, NewQueuedTransactionRecoveryProcessor(b).processStuckTransaction(ctx, bulk.rows[0]))

	assert.Equal(t, "10000", balanceOf(t, ds, bulk.src), "the source must keep its 100")
	assert.Equal(t, "0", balanceOf(t, ds, bulk.dsts[0]), "the 50 must not be paid after its batch failed")
	recovered, err := ds.GetTransactionByRef(ctx, bulk.tasks[0].Reference)
	require.NoError(t, err)
	assert.Equal(t, StatusRejected, recovered.Status)
	assert.Equal(t, []string{"bulk_transaction.failed"}, bulk.bulkEvents(t), "the batch is reported once")
}

// When recovery lands the last item of an async atomic batch, the batch is
// reported applied, as when the worker lands it.
func TestRecovery_LastItemOfAsyncAtomicBatchReportsTheBatch(t *testing.T) {
	b, ds := newCoreTestBlnk(t)
	ctx := context.Background()
	bulk := queueLostAtomicBulk(t, b, ds, true, 50, 10)

	// The worker lands the 50.
	require.NoError(t, b.WithQueuedAtomicBatch(ctx, bulk.tasks[0], func(batchFailed bool) error {
		require.False(t, batchFailed)
		_, err := b.ProcessQueuedTransaction(ctx, bulk.tasks[0], false)
		return err
	}))
	assert.Empty(t, bulk.bulkEvents(t), "nothing is reported while an item is still queued")

	require.NoError(t, NewQueuedTransactionRecoveryProcessor(b).processStuckTransaction(ctx, bulk.rows[1]))

	assert.Equal(t, "1000", balanceOf(t, ds, bulk.dsts[1]), "recovery pays the 10")
	assert.Equal(t, []string{"bulk_transaction.applied"}, bulk.bulkEvents(t), "the batch is reported once its last item lands")
}

// One stuck item recovers its whole batch, once per pass, whether that works or
// not. Rows of other batches are still recovered.
func TestRecoverWithThreshold_RecoversEachAtomicBatchOnce(t *testing.T) {
	b, _ := newCoreTestBlnk(t)
	ds := new(dbmocks.MockDataSource)
	b.datasource = ds
	stuckItem := func(batchID string) *model.Transaction {
		txn := positiveStuckTxn()
		txn.MetaData = map[string]interface{}{"atomic": true, "QUEUED_PARENT_TRANSACTION": batchID}
		return txn
	}
	ds.On("GetStuckQueuedTransactions", mock.Anything, mock.Anything, mock.Anything, 100).
		Return([]*model.Transaction{stuckItem("bulk_a"), stuckItem("bulk_b"), stuckItem("bulk_a"), stuckItem("bulk_b")}, nil).Once()
	ds.On("GetStuckQueuedTransactions", mock.Anything, mock.Anything, mock.Anything, 100).Return(nil, nil).Once()
	ds.On("GetPendingAtomicBatchTransactions", mock.Anything, "bulk_a").Return([]*model.Transaction(nil), errors.New("unavailable")).Once()
	ds.On("GetPendingAtomicBatchTransactions", mock.Anything, "bulk_b").Return([]*model.Transaction{}, nil).Once()

	recovered, err := NewQueuedTransactionRecoveryProcessor(b).recoverWithThreshold(context.Background(), time.Hour)
	require.ErrorContains(t, err, "failed for 1 of 4")
	assert.Equal(t, 2, recovered)
	ds.AssertExpectations(t)
}

// An atomic batch whose task was lost is applied as one posting, in the order
// sent: the second item spends what the first brought in.
func TestRecovery_AppliesLostAtomicBatchTogether(t *testing.T) {
	b, ds := newCoreTestBlnk(t)
	ctx := context.Background()
	bulk := queueLostAtomicBulk(t, b, ds, true, 60, 30, 10)

	require.NoError(t, NewQueuedTransactionRecoveryProcessor(b).processStuckTransaction(ctx, bulk.rows[2]))

	requireBalance(t, ds, bulk.src, "0")
	for i, want := range []string{"6000", "3000", "1000"} {
		requireBalance(t, ds, bulk.dsts[i], want)
		row, err := ds.GetTransaction(ctx, bulk.rows[i].TransactionID)
		require.NoError(t, err)
		require.Equal(t, recoveryStatusRecovered, row.MetaData["recovery_status"])
	}
	require.Equal(t, []string{"bulk_transaction.applied"}, bulk.bulkEvents(t))
}

// A lost batch that cannot be applied whole applies nothing while it is
// retried, and is then rejected whole. With partApplied, an older worker had
// applied the first item on its own: it is undone with the rejection.
func TestRecovery_RejectsLostAtomicBatchTogether(t *testing.T) {
	for _, partApplied := range []bool{false, true} {
		t.Run(fmt.Sprintf("part applied=%t", partApplied), func(t *testing.T) {
			b, ds := newCoreTestBlnk(t)
			ctx := context.Background()
			bulk := queueLostAtomicBulk(t, b, ds, true, 50, 30, 500)
			paid := "0"
			if partApplied {
				paid = "5000"
				require.NoError(t, b.WithQueuedAtomicBatch(ctx, bulk.tasks[0], func(bool) error {
					_, err := b.ProcessQueuedTransaction(ctx, bulk.tasks[0], false)
					return err
				}))
			}

			p := NewQueuedTransactionRecoveryProcessor(b)
			for range p.maxRecoveryAttempts {
				require.ErrorContains(t, p.processStuckTransaction(ctx, bulk.rows[2]), "insufficient funds")
				requireBalance(t, ds, bulk.dsts[0], paid)
				requireBalance(t, ds, bulk.dsts[1], "0")
			}
			require.NoError(t, p.processStuckTransaction(ctx, bulk.rows[2]))

			requireBalance(t, ds, bulk.src, "10000")
			for _, dst := range bulk.dsts {
				requireBalance(t, ds, dst, "0")
			}
			for i, task := range bulk.tasks {
				recorded, err := ds.GetTransactionByRef(ctx, task.Reference)
				require.NoError(t, err)
				if i == 0 && partApplied {
					require.Equal(t, StatusApplied, recorded.Status, "an applied item is refunded, not rewritten")
					continue
				}
				require.Equal(t, StatusRejected, recorded.Status)
			}
			require.Equal(t, []string{"bulk_transaction.failed"}, bulk.bulkEvents(t))
		})
	}
}

// The task was late, not lost: workers and recovery run the same batch at once.
func TestRecovery_RacingWorkersApplyAtomicBatchOnce(t *testing.T) {
	b, ds := newCoreTestBlnk(t)
	b.Config().Transaction.LockWaitTimeout = 10 * time.Second
	ctx := context.Background()
	bulk := queueLostAtomicBulk(t, b, ds, true, 60, 30, 10)
	p := NewQueuedTransactionRecoveryProcessor(b)

	var group errgroup.Group
	for range 6 {
		tasks := cloneTransactions(bulk.tasks)
		row := cloneTransaction(bulk.rows[0])
		group.Go(func() error {
			return b.ProcessQueuedAtomicBatch(ctx, bulk.id, tasks, func(_ *model.Transaction, err error) error { return err })
		})
		group.Go(func() error { return p.processStuckTransaction(ctx, row) })
	}
	require.NoError(t, group.Wait())

	requireBalance(t, ds, bulk.src, "0")
	for i, want := range []string{"6000", "3000", "1000"} {
		requireBalance(t, ds, bulk.dsts[i], want)
		children, err := ds.GetTransactionsByParent(ctx, bulk.rows[i].TransactionID, 10, 0)
		require.NoError(t, err)
		require.Len(t, children, 1)
	}
	require.Equal(t, []string{"bulk_transaction.applied"}, bulk.bulkEvents(t))
}

// A worker that gives up on a batch after losing the reply to its commit must
// not refund it: every item is recorded, and nothing says the batch failed.
func TestRejectTransaction_LeavesLandedAtomicBatchAlone(t *testing.T) {
	b, ds := newCoreTestBlnk(t)
	ctx := context.Background()
	bulk := queueLostAtomicBulk(t, b, ds, true, 50, 10)
	require.NoError(t, b.ProcessQueuedAtomicBatch(ctx, bulk.id, bulk.tasks, func(_ *model.Transaction, err error) error { return err }))

	for _, task := range bulk.tasks {
		recorded, err := b.RejectTransaction(ctx, task, "too many retries")
		require.NoError(t, err)
		require.Equal(t, StatusApplied, recorded.Status)
	}
	requireBalance(t, ds, bulk.src, "4000")
	requireBalance(t, ds, bulk.dsts[0], "5000")
	require.Equal(t, []string{"bulk_transaction.applied"}, bulk.bulkEvents(t))
}

// A held lock or a failing database says nothing about the batch, so recovery
// keeps it past its attempt limit instead of rejecting it.
func TestRecovery_InfrastructureFailureNeverRejectsAtomicBatch(t *testing.T) {
	b, ds := newCoreTestBlnk(t)
	b.Config().Transaction.LockWaitTimeout = 20 * time.Millisecond
	ctx := context.Background()
	bulk := queueLostAtomicBulk(t, b, ds, true, 60, 30)
	require.NoError(t, b.redis.Set(ctx, bulk.src, "another holder", time.Minute).Err())

	p := NewQueuedTransactionRecoveryProcessor(b)
	for range p.maxRecoveryAttempts + 2 {
		row, err := ds.GetTransaction(ctx, bulk.rows[0].TransactionID)
		require.NoError(t, err)
		require.Error(t, p.processStuckTransaction(ctx, row))
	}
	require.Empty(t, bulk.bulkEvents(t))

	require.NoError(t, b.redis.Del(ctx, bulk.src).Err())
	require.NoError(t, p.processStuckTransaction(ctx, bulk.rows[0]))
	requireBalance(t, ds, bulk.src, "1000")
	require.Equal(t, []string{"bulk_transaction.applied"}, bulk.bulkEvents(t))
}

// A scheduled item whose own task was lost is applied once it is due, and left
// alone until then.
func TestRecovery_AppliesOverdueScheduledAtomicItem(t *testing.T) {
	b, ds := newCoreTestBlnk(t)
	ctx := context.Background()
	src, dst := newBalancePair(t, ds)
	item := func(at time.Time) *model.Transaction {
		return &model.Transaction{Reference: "ref_" + gofakeit.UUID(), Source: src.BalanceID, Destination: dst.BalanceID, Amount: 10, Precision: 100, Currency: "USD", AllowOverdraft: true, Atomic: true, ScheduledFor: at}
	}
	due, later := item(time.Now().Add(-time.Hour)), item(time.Now().Add(time.Hour))
	require.NoError(t, b.queueAtomicBulk(ctx, []*model.Transaction{due, later}, model.GenerateUUIDWithSuffix("bulk"), false))

	row, err := ds.GetTransaction(ctx, due.TransactionID)
	require.NoError(t, err)
	require.NoError(t, NewQueuedTransactionRecoveryProcessor(b).processStuckTransaction(ctx, row))
	requireBalance(t, ds, dst.BalanceID, "1000")
	exists, err := ds.TransactionExistsByRef(ctx, later.Reference+"_q")
	require.NoError(t, err)
	require.False(t, exists)
}
