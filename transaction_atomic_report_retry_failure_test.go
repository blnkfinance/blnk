package blnk

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/blnkfinance/blnk/model"
	"github.com/hibiken/asynq"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

type atomicReportFaultHook struct {
	key  string
	mode atomic.Int32
}

func (h *atomicReportFaultHook) DialHook(next redis.DialHook) redis.DialHook { return next }
func (h *atomicReportFaultHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}
func (h *atomicReportFaultHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if len(cmd.Args()) > 1 && fmt.Sprint(cmd.Args()[1]) == h.key {
			name := cmd.Name()
			mode := h.mode.Load()
			if (mode == 1 && name == "exists") || (mode == 2 && (name == "set" || name == "setnx")) || (mode == 3 && name == "del") {
				return errors.New("injected report state failure")
			}
		}
		return next(ctx, cmd)
	}
}

func TestAtomicBatchReportRetrySurvivesRedisAndWebhookFailures(t *testing.T) {
	for _, failedBatch := range []bool{false, true} {
		for _, stage := range []string{"state read", "state write", "webhook enqueue and cleanup"} {
			t.Run(fmt.Sprintf("failed=%t/%s", failedBatch, stage), func(t *testing.T) {
				ctx := context.Background()
				b, ds := newDryRunFailureBlnk(t)
				webhookServer := miniredis.RunT(t)
				b.asynqClient = asynq.NewClient(asynq.RedisClientOpt{Addr: webhookServer.Addr()})
				t.Cleanup(func() { _ = b.asynqClient.Close() })
				b.config.Notification.Webhook.Url = "http://unused.test/webhook"
				b.config.Queue.WebhookQueue = "atomic_report_retry"
				const batchID = "bulk_retry"
				hook := &atomicReportFaultHook{key: atomicBatchReportedKey(batchID)}
				b.redis.(*redis.Client).AddHook(hook)
				transaction := &model.Transaction{Reference: "queued_execution"}
				var report func() error
				if failedBatch {
					ds.On("GetRefundableTransactionsByParentID", mock.Anything, batchID, 2, int64(0)).Return([]*model.Transaction{}, nil)
					report = func() error { return b.failQueuedAtomicBatch(ctx, ErrAtomicBatchFailed, batchID, false) }
				} else {
					require.NoError(t, b.trackQueuedAtomicBatch(ctx, batchID, 1))
					require.NoError(t, b.redis.HSet(ctx, atomicBatchProgressKey(batchID), "queued", 1).Err())
					require.NoError(t, b.redis.SAdd(ctx, atomicBatchPendingKey(batchID), transaction.Reference).Err())
					report = func() error { return b.reportLandedQueuedAtomicBatch(ctx, batchID, []*model.Transaction{transaction}) }
				}
				switch stage {
				case "state read":
					hook.mode.Store(1)
				case "state write":
					hook.mode.Store(2)
				case "webhook enqueue and cleanup":
					webhookServer.SetError("injected webhook queue unavailable")
					hook.mode.Store(3)
				}
				require.Error(t, report(), "failed reporting must keep the worker retryable")
				hook.mode.Store(0)
				webhookServer.SetError("")
				require.NoError(t, report())
				require.NoError(t, report())
				inspector := asynq.NewInspector(asynq.RedisClientOpt{Addr: webhookServer.Addr()})
				t.Cleanup(func() { _ = inspector.Close() })
				tasks, err := inspector.ListPendingTasks(b.config.Queue.WebhookQueue)
				require.NoError(t, err)
				require.Len(t, tasks, 1, "retry must enqueue the missing report exactly once")
				event := "bulk_transaction.applied"
				if failedBatch {
					event = "bulk_transaction.failed"
				}
				require.Len(t, metadataEvents(t, tasks, event, "batch_id", batchID), 1)
				require.True(t, tasks[0].Retention > 0, "a completed webhook must retain its task identity during report-state retries")
			})
		}
	}
}
