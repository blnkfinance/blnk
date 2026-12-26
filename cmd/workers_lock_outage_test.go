package main

import (
	"context"
	"testing"
	"time"

	"github.com/hibiken/asynq"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

// A lock held for longer than every retry used to end in REJECTED. The task must outlive its
// retries instead and post the transaction once the lock is free.
func TestWorker_LockOutageOutlastingRetriesDoesNotReject(t *testing.T) {
	b := newCmdTestInstance(t)
	b.cnf.Queue.TransactionQueue = "transaction_queue_cmd_outage"
	b.cnf.Queue.MaxRetryAttempts = 2
	b.cnf.Transaction.LockWaitTimeout = 50 * time.Millisecond
	ctx := context.Background()
	src, dst := createBalancePair(t, b)

	client := redis.NewClient(&redis.Options{Addr: b.cnf.Redis.Dns})
	t.Cleanup(func() { _ = client.Close() })
	require.NoError(t, client.Set(ctx, src.BalanceID, "another holder", time.Minute).Err())

	queued, err := b.blnk.QueueTransaction(ctx, queuedTransaction(src.BalanceID, dst.BalanceID, 10, true))
	require.NoError(t, err)

	connOpt, err := workerRedisConnOpt(b.cnf)
	require.NoError(t, err)
	attempts := make(chan struct{}, 1000)
	queueName := b.cnf.Queue.TransactionQueue + "_1"
	srv := asynq.NewServer(connOpt, asynq.Config{
		Concurrency: 1, Queues: map[string]int{queueName: 1}, IsFailure: isWorkerFailure,
		TaskCheckInterval: 20 * time.Millisecond, DelayedTaskCheckInterval: 20 * time.Millisecond,
		RetryDelayFunc: func(int, error, *asynq.Task) time.Duration { return 0 },
	})
	require.NoError(t, srv.Start(asynq.HandlerFunc(func(ctx context.Context, task *asynq.Task) error {
		attempts <- struct{}{}
		return b.processTransaction(ctx, task)
	})))
	t.Cleanup(srv.Shutdown)

	for range 3 * b.cnf.Queue.MaxRetryAttempts {
		select {
		case <-attempts:
		case <-time.After(20 * time.Second):
			t.Fatal("the task stopped being retried")
		}
	}
	children, err := b.blnk.GetDataSource().GetTransactionsByParent(ctx, queued.TransactionID, 10, 0)
	require.NoError(t, err)
	require.Empty(t, children, "a held lock says nothing about the transaction")

	require.NoError(t, client.Del(ctx, src.BalanceID).Err())
	require.Eventually(t, func() bool {
		posted, err := b.blnk.GetTransactionByRef(ctx, queued.Reference+"_q")
		return err == nil && posted.Status == "APPLIED"
	}, 20*time.Second, 50*time.Millisecond)
}
