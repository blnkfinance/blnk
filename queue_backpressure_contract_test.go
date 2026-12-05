package blnk

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/model"
	"github.com/go-redis/redismock/v9"
	"github.com/hibiken/asynq"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func newBackpressureQueue(t *testing.T) (*Queue, *redis.Client) {
	t.Helper()
	server := miniredis.RunT(t)
	options := asynq.RedisClientOpt{Addr: server.Addr()}
	client := asynq.NewClient(options)
	inspector := asynq.NewInspector(options)
	rdb := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close(); _ = inspector.Close(); _ = rdb.Close() })
	return &Queue{
		Client: client, Inspector: inspector,
		config: &config.Configuration{Queue: config.QueueConfig{
			EnableBackpressure: true, BackpressureCheckInterval: time.Minute,
			NumberOfQueues: 2, TransactionQueue: "transactions", HotQueueName: "hot",
		}},
	}, rdb
}

func TestBackpressureCountsOnlyWaitingTransactionTasks(t *testing.T) {
	q, rdb := newBackpressureQueue(t)
	ctx := context.Background()
	enqueue := func(queue, id string, options ...asynq.Option) {
		t.Helper()
		options = append(options, asynq.Queue(queue), asynq.TaskID(id))
		_, err := q.Client.Enqueue(asynq.NewTask("test", nil), options...)
		require.NoError(t, err)
	}
	enqueue("transactions_1", "pending")
	enqueue("transactions_1", "scheduled", asynq.ProcessIn(time.Hour))
	enqueue("transactions_2", "retry")
	// Reproduce the worker's pending-to-retry transition without running a
	// scheduler. Inspector reads these states through the real Asynq scripts.
	require.NoError(t, rdb.LRem(ctx, "asynq:{transactions_2}:pending", 1, "retry").Err())
	require.NoError(t, rdb.ZAdd(ctx, "asynq:{transactions_2}:retry", redis.Z{Score: float64(time.Now().Add(time.Hour).Unix()), Member: "retry"}).Err())
	enqueue("hot", "hot-pending")
	enqueue("webhooks", "unrelated")
	enqueue("transactions_2", "archived")
	require.NoError(t, q.Inspector.ArchiveTask("transactions_2", "archived"))

	count, err := q.transactionQueuePendingCount()
	require.NoError(t, err)
	require.Equal(t, 3, count, "scheduled/retry count, but hot, archived and unrelated queues do not")
	q.config.Queue.EnableHotLane = true
	count, err = q.transactionQueuePendingCount()
	require.NoError(t, err)
	require.Equal(t, 4, count, "the hot queue shares the transaction backlog limit")

	q.config.Queue.BackpressureMaxPendingTasks = 4
	require.ErrorIs(t, q.assertEnqueueAllowed(ctx), ErrQueueBackpressure, "the configured limit is inclusive")
	before, err := q.Inspector.GetQueueInfo("transactions_1")
	require.NoError(t, err)
	require.ErrorIs(t, q.Enqueue(ctx, &model.Transaction{TransactionID: "blocked", Reference: "blocked", Source: "source", Destination: "dest"}), ErrQueueBackpressure)
	after, err := q.Inspector.GetQueueInfo("transactions_1")
	require.NoError(t, err)
	require.Equal(t, before.Pending, after.Pending, "a backpressure rejection must not enqueue work")

	require.NoError(t, q.Inspector.DeleteTask("hot", "hot-pending"))
	q.bpMu.Lock()
	q.bpCheckedAt = time.Now().Add(-2 * time.Minute)
	q.bpMu.Unlock()
	require.NoError(t, q.assertEnqueueAllowed(ctx), "drained capacity must reopen admission after cache expiry")
}

func TestBackpressureCachesSuccessfulDecisionsButNotFailures(t *testing.T) {
	rdb, redisMock := redismock.NewClientMock()
	t.Cleanup(func() { _ = rdb.Close() })
	q := &Queue{redis: rdb, config: &config.Configuration{Queue: config.QueueConfig{EnableBackpressure: true}}}
	ctx := context.Background()
	redisMock.ExpectInfo("memory").SetVal("used_memory:85\r\nmaxmemory:100\r\n")
	require.ErrorIs(t, q.assertEnqueueAllowed(ctx), ErrQueueBackpressure, "default threshold is exactly 85 percent")
	require.ErrorIs(t, q.assertEnqueueAllowed(ctx), ErrQueueBackpressure, "cached decision requires no extra Redis lookup")

	q.bpMu.Lock()
	q.bpCheckedAt = time.Now().Add(-time.Second)
	q.bpMu.Unlock()
	redisMock.ExpectInfo("memory").SetErr(errors.New("temporary INFO failure"))
	require.NoError(t, q.assertEnqueueAllowed(ctx), "an unavailable measurement follows the fail-open policy")
	redisMock.ExpectInfo("memory").SetVal("used_memory:84\r\nmaxmemory:100\r\n")
	require.NoError(t, q.assertEnqueueAllowed(ctx), "failed measurements must be retried rather than cached")
	require.NoError(t, redisMock.ExpectationsWereMet())
}

func TestBackpressureMemoryThresholdAndUnavailableCapacity(t *testing.T) {
	for _, tc := range []struct {
		name, raw string
		threshold float64
		rejected  bool
	}{
		{"custom boundary", "used_memory:75\nmaxmemory:100\n", 75, true},
		{"below custom boundary", "used_memory:74\nmaxmemory:100\n", 75, false},
		{"unlimited Redis", "used_memory:999999\nmaxmemory:0\n", 85, false},
		{"missing maximum", "used_memory:999999\n", 85, false},
		{"malformed maximum", "# Memory\nnot-a-field\nused_memory:12\nmaxmemory:not-an-integer\n", 85, false},
		{"empty counters", "used_memory:\nmaxmemory:\n", 85, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rdb, redisMock := redismock.NewClientMock()
			t.Cleanup(func() { _ = rdb.Close() })
			redisMock.ExpectInfo("memory").SetVal(tc.raw)
			q := &Queue{redis: rdb, config: &config.Configuration{Queue: config.QueueConfig{
				EnableBackpressure: true, BackpressureMemoryPercent: tc.threshold,
			}}}
			reject, err := q.evaluateBackpressure(context.Background())
			require.NoError(t, err)
			require.Equal(t, tc.rejected, reject)
			require.NoError(t, redisMock.ExpectationsWereMet())
		})
	}
}

func TestBackpressurePendingLookupErrorsDoNotBecomeCachedLimits(t *testing.T) {
	for _, hot := range []bool{false, true} {
		t.Run(fmt.Sprintf("hot=%v", hot), func(t *testing.T) {
			q, _ := newBackpressureQueue(t)
			q.config.Queue.BackpressureMaxPendingTasks = 1
			if hot {
				q.config.Queue.NumberOfQueues = 0
				q.config.Queue.EnableHotLane = true
			}
			require.NoError(t, q.Inspector.Close())
			reject, err := q.shouldRejectEnqueue(context.Background())
			require.Error(t, err)
			require.False(t, reject)
			require.True(t, q.bpCheckedAt.IsZero(), "a failed lookup is not an admission decision")
			require.NoError(t, q.assertEnqueueAllowed(context.Background()))
		})
	}
	t.Run("new empty shard", func(t *testing.T) {
		q, _ := newBackpressureQueue(t)
		q.config.Queue.BackpressureMaxPendingTasks = 1
		count, err := q.transactionQueuePendingCount()
		require.NoError(t, err)
		require.Zero(t, count)
		require.NoError(t, q.assertEnqueueAllowed(context.Background()), "missing queues represent zero pending work")
	})
}

func TestBackpressureMissingShardDoesNotHideOtherQueues(t *testing.T) {
	for _, queueName := range []string{"transactions_2", "hot"} {
		t.Run(queueName, func(t *testing.T) {
			q, _ := newBackpressureQueue(t)
			q.config.Queue.EnableHotLane = true
			q.config.Queue.BackpressureMaxPendingTasks = 1
			_, err := q.Client.Enqueue(asynq.NewTask("test", nil), asynq.Queue(queueName))
			require.NoError(t, err)
			count, err := q.transactionQueuePendingCount()
			require.NoError(t, err)
			require.Equal(t, 1, count)
			require.ErrorIs(t, q.assertEnqueueAllowed(context.Background()), ErrQueueBackpressure,
				"an empty first shard must not disable the pending-task limit")
		})
	}
}

func TestBackpressureExistingQueueReadFailureIsNotAnEmptyQueue(t *testing.T) {
	q, rdb := newBackpressureQueue(t)
	_, err := q.Client.Enqueue(asynq.NewTask("test", nil), asynq.Queue("transactions_1"))
	require.NoError(t, err)
	// A Redis data/type failure must not be mistaken for an absent shard.
	require.NoError(t, rdb.Del(context.Background(), "asynq:{transactions_1}:pending").Err())
	require.NoError(t, rdb.Set(context.Background(), "asynq:{transactions_1}:pending", "wrong-type", 0).Err())
	count, err := q.transactionQueuePendingCount()
	require.Error(t, err)
	require.Zero(t, count)
}

func TestBackpressureCanceledAdmissionNeverEnqueues(t *testing.T) {
	q, rdb := newBackpressureQueue(t)
	q.redis = rdb
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := q.Enqueue(ctx, &model.Transaction{TransactionID: "canceled", Reference: "canceled", Source: "source", Destination: "destination"})
	require.Error(t, err)
	queues, err := q.Inspector.Queues()
	require.NoError(t, err)
	require.Empty(t, queues, "a failed-open measurement must not bypass the caller's cancellation")
}
