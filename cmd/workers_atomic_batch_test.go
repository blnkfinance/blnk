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

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/blnkfinance/blnk"
	"github.com/blnkfinance/blnk/model"
	"github.com/brianvoe/gofakeit/v6"
	"github.com/hibiken/asynq"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// An atomic batch that puts 100 into A and then pays those 100 from A to B
// lands whole when A and B start at 0: the worker runs the second item after
// the first, though the two have different sources and so go to different
// queues. Twelve batches of each kind are queued before the worker starts.
func TestWorker_AtomicBulkRunsItemsInTheOrderSent(t *testing.T) {
	cfg := realInfraConfig(t)
	suffix := strings.ToLower(gofakeit.LetterN(8))
	cfg.Queue.TransactionQueue = "transaction_queue_cmd_test_order_" + suffix
	cfg.Queue.WebhookQueue = "webhook_queue_cmd_test_order_" + suffix
	cfg.Queue.NumberOfQueues = 20
	cfg.Notification.Webhook.Url = "http://127.0.0.1:1/order"
	newBlnk, err := setupBlnk(cfg)
	require.NoError(t, err, "Postgres and Redis must be running for the cmd test suite")
	b := &blnkInstance{blnk: newBlnk, cnf: cfg}
	ds := b.blnk.GetDataSource()
	ctx := context.Background()

	var queues []string
	for i := 1; i <= cfg.Queue.NumberOfQueues; i++ {
		queues = append(queues, fmt.Sprintf("%s_%d", cfg.Queue.TransactionQueue, i))
	}
	inspector := asynq.NewInspector(asynq.RedisClientOpt{Addr: cfg.Redis.Dns})
	t.Cleanup(func() {
		for _, queue := range queues {
			_ = inspector.DeleteQueue(queue, true)
		}
		_ = inspector.DeleteQueue(cfg.Queue.WebhookQueue, true)
		_ = inspector.Close()
	})
	newBalance := func() string {
		balance, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: "general_ledger_id"})
		require.NoError(t, err)
		return balance.BalanceID
	}
	balanceOf := func(id string) string {
		balance, err := ds.GetBalanceByIDLite(id)
		require.NoError(t, err)
		return balance.Balance.String()
	}

	type batch struct {
		name, id, balanceA, balanceB string
		runAsync                     bool
	}
	var batches []*batch
	for _, runAsync := range []bool{false, true} {
		for run := 0; run < 12; run++ {
			bt := &batch{name: fmt.Sprintf("run_async=%v run %d", runAsync, run), balanceA: newBalance(), balanceB: newBalance(), runAsync: runAsync}
			funding, payer := newBalance(), newBalance()
			funded := queuedTransaction(funding, payer, 100, true)
			funded.SkipQueue = true
			_, err := b.blnk.QueueTransaction(ctx, funded)
			require.NoError(t, err)

			items := []*model.Transaction{
				{Reference: "ref_" + gofakeit.UUID(), Source: payer, Destination: bt.balanceA, Amount: 100, Precision: 100, Currency: "USD"},
				{Reference: "ref_" + gofakeit.UUID(), Source: bt.balanceA, Destination: bt.balanceB, Amount: 100, Precision: 100, Currency: "USD"},
			}
			result, err := b.blnk.CreateBulkTransactions(ctx, &model.BulkTransactionRequest{Atomic: true, RunAsync: runAsync, Transactions: items})
			require.NoError(t, err)
			bt.id = result.BatchID
			batches = append(batches, bt)
		}
	}

	srv, err := initializeWorkerServer(cfg, initializeQueues())
	require.NoError(t, err)
	mux := asynq.NewServeMux()
	initializeTaskHandlers(b, mux)
	require.NoError(t, srv.Start(mux))
	t.Cleanup(srv.Shutdown)
	deadline := time.Now().Add(60 * time.Second)
	for idle := time.Now(); time.Since(idle) < time.Second; time.Sleep(50 * time.Millisecond) {
		require.True(t, time.Now().Before(deadline), "the transaction queue did not drain")
		for _, queue := range queues {
			info, err := inspector.GetQueueInfo(queue)
			if err == nil && info.Pending+info.Active+info.Scheduled+info.Retry > 0 {
				idle = time.Now()
			}
		}
	}

	var landed int
	for _, bt := range batches {
		if assert.Equal(t, "0", balanceOf(bt.balanceA), "%s: A passes the 100 on", bt.name) &&
			assert.Equal(t, "10000", balanceOf(bt.balanceB), "%s: B receives the 100", bt.name) {
			landed++
		}
		hooks := bulkWebhooks(t, inspector, cfg.Queue.WebhookQueue, bt.id)
		if bt.runAsync {
			if assert.Len(t, hooks, 1, "%s: the batch is reported once", bt.name) {
				assert.Equal(t, "bulk_transaction.applied", hooks[0].Event, "%s", bt.name)
			}
		} else {
			assert.Empty(t, hooks, "%s: a sync batch answers the request and sends no webhook", bt.name)
		}
	}
	t.Logf("%d of %d batches landed whole", landed, len(batches))
}

// A batch task that cannot pay every item pays none, and its retry pays each
// once: nothing is paid twice, and the batch is reported once.
func TestWorker_AtomicBatchRetryPaysEachItemOnce(t *testing.T) {
	bt := queueBulkRequest(t, model.BulkTransactionRequest{Atomic: true, RunAsync: true}, 50, 10)
	ctx := context.Background()

	// Someone else holds the lock of the 10's destination, so the first
	// attempt pays neither item.
	rdb := redis.NewClient(&redis.Options{Addr: bt.b.cnf.Redis.Dns})
	t.Cleanup(func() { _ = rdb.Close() })
	require.NoError(t, rdb.Set(ctx, bt.dsts[1].BalanceID, "held-by-test", time.Minute).Err())

	require.Error(t, bt.b.processQueuedAtomicBatch(ctx, bt.batch), "the 10 cannot be paid while its balance is locked")
	assert.Equal(t, "0", bt.balance(t, bt.dsts[0].BalanceID).Balance.String(), "the 50 is not paid without the 10")
	assert.Equal(t, "0", bt.balance(t, bt.dsts[1].BalanceID).Balance.String())
	assert.Empty(t, bulkWebhooks(t, bt.inspector, bt.b.cnf.Queue.WebhookQueue, bt.id), "nothing is reported while an item is still queued")

	require.NoError(t, rdb.Del(ctx, bt.dsts[1].BalanceID).Err())
	require.NoError(t, bt.b.processQueuedAtomicBatch(ctx, bt.batch), "the retry")
	require.NoError(t, bt.b.processQueuedAtomicBatch(ctx, bt.batch), "another delivery")

	assert.Equal(t, "4000", bt.balance(t, bt.src.BalanceID).Balance.String(), "the source pays 60 once")
	assert.Equal(t, "5000", bt.balance(t, bt.dsts[0].BalanceID).Balance.String(), "the 50 is paid once")
	assert.Equal(t, "1000", bt.balance(t, bt.dsts[1].BalanceID).Balance.String(), "the 10 is paid once")
	for _, item := range bt.items {
		assert.Equal(t, 1, bt.underBatch(t, `reference = '`+item.Reference+`'`), "%s is recorded once", item.Reference)
	}
	hooks := bulkWebhooks(t, bt.inspector, bt.b.cnf.Queue.WebhookQueue, bt.id)
	require.Len(t, hooks, 1, "the batch is reported once")
	assert.Equal(t, "bulk_transaction.applied", hooks[0].Event)
}

// An item the worker refuses fails the batch: every item is rejected and none
// is ever applied, so there is nothing to refund or void.
func TestWorker_AtomicBatchRejectionRejectsEveryItem(t *testing.T) {
	for _, inflight := range []bool{false, true} {
		t.Run(fmt.Sprintf("inflight=%v", inflight), func(t *testing.T) {
			bt := queueAtomicBatch(t, inflight, 50, 500, 10)
			ctx := context.Background()

			require.NoError(t, bt.b.processQueuedAtomicBatch(ctx, bt.batch))
			bt.assertRolledBack(t, "after the batch")
			assert.Equal(t, 3, bt.underBatch(t, `status = 'REJECTED'`), "every item is rejected")
			assert.Zero(t, bt.underBatch(t, `status IN ('APPLIED', 'INFLIGHT', 'VOID')`), "no item is ever applied")
			rejected, err := bt.b.blnk.GetDataSource().GetTransactionByRef(ctx, bt.items[2].Reference)
			require.NoError(t, err)
			assert.Contains(t, rejected.MetaData["blnk_rejection_reason"], "another transaction in this atomic batch was rejected")

			messages := bulkFailedWebhooks(t, bt.inspector, bt.b.cnf.Queue.WebhookQueue, bt.id)
			require.Len(t, messages, 1, "one bulk_transaction.failed per batch")
			assert.Contains(t, messages[0], "Nothing from this batch")

			require.NoError(t, bt.b.processQueuedAtomicBatch(ctx, bt.batch), "another delivery")
			bt.assertRolledBack(t, "after another delivery")
			assert.Equal(t, 3, bt.underBatch(t, `status = 'REJECTED'`))
			assert.Len(t, bulkFailedWebhooks(t, bt.inspector, bt.b.cnf.Queue.WebhookQueue, bt.id), 1)
		})
	}
}

func TestWorkerAtomicBatchRejectsUnrelatedExecutionReference(t *testing.T) {
	for _, inflight := range []bool{false, true} {
		t.Run(fmt.Sprintf("inflight=%v", inflight), func(t *testing.T) {
			ctx := context.Background()
			bt := queueBulkRequest(t, model.BulkTransactionRequest{Atomic: true, Inflight: inflight, RunAsync: true}, 20, 30, 10)
			colliding := bt.items[1]
			source, destination := createBalancePair(t, bt.b)
			occupant := queuedTransaction(source.BalanceID, destination.BalanceID, 1, true)
			occupant.Reference = colliding.Reference
			occupant.SkipQueue = true
			applied, err := bt.b.blnk.QueueTransaction(ctx, occupant)
			require.NoError(t, err)

			for delivery := 1; delivery <= 2; delivery++ {
				require.NoError(t, bt.b.processQueuedAtomicBatch(ctx, bt.batch))
				var count int
				var status string
				require.NoError(t, bt.db.QueryRowContext(ctx, `SELECT count(*), coalesce(min(status), '')
					FROM blnk.transactions WHERE parent_transaction = $1`, colliding.ParentTransaction).Scan(&count, &status))
				require.Equal(t, 1, count, "delivery %d must record this item's own outcome", delivery)
				require.Equal(t, "REJECTED", status)
				bt.assertRolledBack(t, fmt.Sprintf("delivery %d", delivery))
				require.Equal(t, 3, bt.underBatch(t, "status = 'REJECTED'"), "every item in the batch is rejected")
				hooks := bulkWebhooks(t, bt.inspector, bt.b.cnf.Queue.WebhookQueue, bt.id)
				require.Len(t, hooks, 1)
				require.Equal(t, "bulk_transaction.failed", hooks[0].Event)
			}
			prior, err := bt.b.blnk.GetDataSource().GetTransactionByRef(ctx, colliding.Reference)
			require.NoError(t, err)
			require.Equal(t, applied.TransactionID, prior.TransactionID)
			require.Equal(t, "100", bt.balance(t, destination.BalanceID).Balance.String())
		})
	}
}

// A leg the worker refuses fails a queued atomic split: what the split paid
// before it is rolled back, and the legs after it are rejected without being
// applied. A split that is not atomic keeps the legs that can be paid.
func TestWorker_AtomicSplitRejectionRollsBackEarlierLegsAndRejectsLaterOnes(t *testing.T) {
	for _, tc := range []struct {
		name             string
		atomic, inflight bool
	}{
		{name: "atomic", atomic: true},
		{name: "atomic inflight", atomic: true, inflight: true},
		{name: "not atomic"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newCmdTestInstance(t)
			b.cnf.Queue.TransactionQueue = "transaction_queue_cmd_test_split_" + strings.ToLower(gofakeit.LetterN(8))
			ctx := context.Background()
			ds := b.blnk.GetDataSource()
			payer, _ := createBalancePair(t, b)
			first, second := createBalancePair(t, b)
			third, destination := createBalancePair(t, b)

			// The second source stays empty.
			for _, source := range []string{first.BalanceID, third.BalanceID} {
				funding := queuedTransaction(payer.BalanceID, source, 100, true)
				funding.SkipQueue = true
				_, err := b.blnk.QueueTransaction(ctx, funding)
				require.NoError(t, err)
			}
			_, err := b.blnk.QueueTransaction(ctx, &model.Transaction{
				Reference: "ref_" + gofakeit.UUID(), Destination: destination.BalanceID,
				Amount: 300, Precision: 100, Currency: "USD", Atomic: tc.atomic, Inflight: tc.inflight,
				Sources: []model.Distribution{
					{Identifier: first.BalanceID, Distribution: "100"},
					{Identifier: second.BalanceID, Distribution: "100"},
					{Identifier: third.BalanceID, Distribution: "100"},
				},
			})
			require.NoError(t, err)

			inspector := asynq.NewInspector(asynq.RedisClientOpt{Addr: b.cnf.Redis.Dns})
			queue := b.cnf.Queue.TransactionQueue + "_1"
			t.Cleanup(func() {
				_ = inspector.DeleteQueue(queue, true)
				_ = inspector.Close()
			})
			queued, err := inspector.ListPendingTasks(queue)
			require.NoError(t, err)
			require.Len(t, queued, 3)
			legs := make(map[string]model.Transaction, len(queued))
			tasks := make(map[string]*asynq.Task, len(queued))
			for _, info := range queued {
				var leg model.Transaction
				require.NoError(t, json.Unmarshal(info.Payload, &leg))
				legs[leg.Source], tasks[leg.Source] = leg, asynq.NewTask(info.Type, info.Payload)
			}
			for _, source := range []string{first.BalanceID, second.BalanceID, third.BalanceID} {
				require.NoError(t, b.processTransaction(ctx, tasks[source]))
			}

			paid := "0"
			if !tc.atomic {
				paid = "20000"
			}
			got, err := ds.GetBalanceByIDLite(destination.BalanceID)
			require.NoError(t, err)
			assert.Equal(t, paid, got.Balance.String(), "paid to the destination")
			assert.Equal(t, "0", got.InflightBalance.String(), "held for the destination")

			last, err := ds.GetTransactionByRef(ctx, legs[third.BalanceID].Reference)
			require.NoError(t, err)
			if tc.atomic {
				assert.Equal(t, "REJECTED", last.Status, "the leg after the refused one")
				assert.Contains(t, last.MetaData["blnk_rejection_reason"], "another transaction in this atomic batch was rejected")
			} else {
				assert.Equal(t, "APPLIED", last.Status)
			}
		})
	}
}

// A leg that rounds to zero has nothing to move, so it does not fail the atomic
// split: the other legs are paid in full, and a retry is answered as a replay.
func TestWorker_AtomicSplitZeroLegDoesNotFailTheSplit(t *testing.T) {
	b := newCmdTestInstance(t)
	b.cnf.Queue.TransactionQueue = "transaction_queue_cmd_test_zero_leg_" + strings.ToLower(gofakeit.LetterN(8))
	ctx := context.Background()
	payer, source := createBalancePair(t, b)
	first, second := createBalancePair(t, b)
	third, _ := createBalancePair(t, b)

	funding := queuedTransaction(payer.BalanceID, source.BalanceID, 100, true)
	funding.SkipQueue = true
	_, err := b.blnk.QueueTransaction(ctx, funding)
	require.NoError(t, err)
	reference := "ref_" + gofakeit.UUID()
	send := func() bool {
		_, replayed, err := b.blnk.QueueTransactionIdempotent(ctx, &model.Transaction{
			Reference: reference, Source: source.BalanceID,
			Amount: 100, Precision: 100, Currency: "USD", Atomic: true,
			Destinations: []model.Distribution{
				{Identifier: first.BalanceID, Distribution: "60"},
				{Identifier: second.BalanceID, Distribution: "left"},
				{Identifier: third.BalanceID, Distribution: "40"},
			},
		}, blnk.IdempotencyAccess{ReadAll: true})
		require.NoError(t, err)
		return replayed
	}
	require.False(t, send())
	require.True(t, send(), "a retry is a replay")

	inspector := asynq.NewInspector(asynq.RedisClientOpt{Addr: b.cnf.Redis.Dns})
	queue := b.cnf.Queue.TransactionQueue + "_1"
	t.Cleanup(func() {
		_ = inspector.DeleteQueue(queue, true)
		_ = inspector.Close()
	})
	queued, err := inspector.ListPendingTasks(queue)
	require.NoError(t, err)
	require.Len(t, queued, 2)
	legs := make(map[string]*asynq.Task, len(queued))
	for _, info := range queued {
		var leg model.Transaction
		require.NoError(t, json.Unmarshal(info.Payload, &leg))
		legs[leg.Destination] = asynq.NewTask(info.Type, info.Payload)
	}
	for _, leg := range []struct{ destination, paid string }{
		{first.BalanceID, "6000"},
		{third.BalanceID, "4000"},
	} {
		require.NoError(t, b.processTransaction(ctx, legs[leg.destination]))
		got, err := b.blnk.GetDataSource().GetBalanceByIDLite(leg.destination)
		require.NoError(t, err)
		assert.Equal(t, leg.paid, got.Balance.String())
	}
}

// If the last leg of a queued atomic split is rejected because its execution
// reference belongs to an unrelated transaction, the legs already applied or
// held are rolled back. A later delivery of the same legs does not apply them
// again.
func TestWorkerAtomicSplitLastLegReferenceCollisionRollsBackEarlierLegs(t *testing.T) {
	for _, inflight := range []bool{false, true} {
		t.Run(fmt.Sprintf("inflight=%v", inflight), func(t *testing.T) {
			b := newCmdTestInstance(t)
			b.cnf.Queue.TransactionQueue = "transaction_queue_cmd_test_split_collision_" + strings.ToLower(gofakeit.LetterN(8))
			ctx := context.Background()
			ds := b.blnk.GetDataSource()
			payer, _ := createBalancePair(t, b)
			first, _ := createBalancePair(t, b)
			second, _ := createBalancePair(t, b)
			third, destination := createBalancePair(t, b)
			sources := []*model.Balance{first, second, third}

			for _, source := range sources {
				funding := queuedTransaction(payer.BalanceID, source.BalanceID, 100, true)
				funding.SkipQueue = true
				_, err := b.blnk.QueueTransaction(ctx, funding)
				require.NoError(t, err)
			}
			_, err := b.blnk.QueueTransaction(ctx, &model.Transaction{
				Reference: "ref_" + gofakeit.UUID(), Destination: destination.BalanceID,
				Amount: 300, Precision: 100, Currency: "USD", Atomic: true, Inflight: inflight,
				Sources: []model.Distribution{
					{Identifier: first.BalanceID, Distribution: "100"},
					{Identifier: second.BalanceID, Distribution: "100"},
					{Identifier: third.BalanceID, Distribution: "100"},
				},
			})
			require.NoError(t, err)

			inspector := asynq.NewInspector(asynq.RedisClientOpt{Addr: b.cnf.Redis.Dns})
			queue := b.cnf.Queue.TransactionQueue + "_1"
			t.Cleanup(func() {
				_ = inspector.DeleteQueue(queue, true)
				_ = inspector.Close()
			})
			queued, err := inspector.ListPendingTasks(queue)
			require.NoError(t, err)
			require.Len(t, queued, 3)
			legs := make(map[string]model.Transaction, len(queued))
			tasks := make(map[string]*asynq.Task, len(queued))
			for _, info := range queued {
				var leg model.Transaction
				require.NoError(t, json.Unmarshal(info.Payload, &leg))
				legs[leg.Source], tasks[leg.Source] = leg, asynq.NewTask(info.Type, info.Payload)
			}

			require.NoError(t, b.processTransaction(ctx, tasks[first.BalanceID]))
			require.NoError(t, b.processTransaction(ctx, tasks[second.BalanceID]))
			held, err := ds.GetBalanceByIDLite(destination.BalanceID)
			require.NoError(t, err)
			if inflight {
				assert.Equal(t, "20000", held.InflightBalance.String(), "the two earlier holds")
			} else {
				assert.Equal(t, "20000", held.Balance.String(), "the two earlier legs")
			}

			occupantSrc, occupantDst := createBalancePair(t, b)
			occupant := queuedTransaction(occupantSrc.BalanceID, occupantDst.BalanceID, 1, true)
			occupant.Reference = legs[third.BalanceID].Reference
			occupant.SkipQueue = true
			applied, err := b.blnk.QueueTransaction(ctx, occupant)
			require.NoError(t, err)

			assertRolledBack := func(when string) {
				t.Helper()
				got, err := ds.GetBalanceByIDLite(destination.BalanceID)
				require.NoError(t, err)
				assert.Equal(t, "0", got.Balance.String(), "%s: destination paid", when)
				assert.Equal(t, "0", got.InflightBalance.String(), "%s: destination held", when)
				for _, source := range sources {
					src, err := ds.GetBalanceByIDLite(source.BalanceID)
					require.NoError(t, err)
					assert.Equal(t, "10000", src.Balance.String(), "%s: source %s restored", when, source.BalanceID)
					assert.Equal(t, "0", src.InflightDebitBalance.String(), "%s: source %s still held", when, source.BalanceID)
				}
				for _, source := range []*model.Balance{first, second} {
					appliedLeg, err := ds.GetTransactionByRef(ctx, legs[source.BalanceID].Reference)
					require.NoError(t, err)
					if inflight {
						voids, err := ds.GetTransactionsByParent(ctx, appliedLeg.TransactionID, 10, 0)
						require.NoError(t, err)
						require.NotEmpty(t, voids, "%s: earlier hold %s must be voided", when, source.BalanceID)
						assert.Equal(t, "VOID", voids[0].Status, "%s: earlier hold %s", when, source.BalanceID)
					} else {
						_, err := ds.GetTransactionByRef(ctx, model.RefundReference(appliedLeg.TransactionID))
						require.NoError(t, err, "%s: earlier leg %s must be refunded", when, source.BalanceID)
					}
				}
				children, err := ds.GetTransactionsByParent(ctx, legs[third.BalanceID].ParentTransaction, 10, 0)
				require.NoError(t, err)
				require.Len(t, children, 1, "%s: last leg records one outcome", when)
				assert.Equal(t, "REJECTED", children[0].Status, "%s: last leg", when)
				prior, err := ds.GetTransactionByRef(ctx, occupant.Reference)
				require.NoError(t, err)
				assert.Equal(t, applied.TransactionID, prior.TransactionID, "%s: occupant stays", when)
			}

			require.NoError(t, b.processTransaction(ctx, tasks[third.BalanceID]))
			assertRolledBack("after the collision")
			for _, source := range sources {
				require.NoError(t, b.processTransaction(ctx, tasks[source.BalanceID]))
			}
			assertRolledBack("after redelivery")
		})
	}
}
