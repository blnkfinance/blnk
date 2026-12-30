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
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/spf13/cobra"
	"go.opentelemetry.io/otel"

	"github.com/blnkfinance/blnk"
	"github.com/blnkfinance/blnk/api/middleware"
	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/internal/hotpairs"
	"github.com/blnkfinance/blnk/internal/metrics"
	redis_db "github.com/blnkfinance/blnk/internal/redis-db"
	"github.com/blnkfinance/blnk/internal/search"
	trace "github.com/blnkfinance/blnk/internal/traces"
	"github.com/blnkfinance/blnk/model"
	"go.opentelemetry.io/otel/attribute"
	otelmetric "go.opentelemetry.io/otel/metric"
	oteltrace "go.opentelemetry.io/otel/trace"

	"github.com/hibiken/asynq"
	"github.com/hibiken/asynqmon"
)

// processTransaction processes a transaction received from the Redis queue.
// If a transaction fails due to "insufficient funds", it is rejected, and a webhook is sent.
// Otherwise, it retries the transaction in case of other failures.
func (b *blnkInstance) processTransaction(ctx context.Context, t *asynq.Task) error {
	ctx, span := otel.Tracer("blnk.transactions.worker").Start(ctx, "Process Transaction From Redis Queue")
	defer span.End()

	startTime := time.Now()

	var txn model.Transaction
	if err := json.Unmarshal(t.Payload(), &txn); err != nil {
		logrus.Error(err)
		return err
	}

	// The items of a queued atomic bulk request or split run one at a time under
	// the batch lock; once the batch has failed, the rest are rejected unapplied.
	err := b.blnk.WithQueuedAtomicBatch(ctx, &txn, func(batchFailed bool) error {
		if batchFailed {
			return handleTransactionRejection(ctx, b, &txn, blnk.ErrAtomicBatchFailed)
		}
		return b.recordQueuedTransaction(ctx, span, t, &txn, startTime)
	})
	return keepPending(ctx, b.cnf, txn.TransactionID, err)
}

// errKeepPending marks a failure that must not use up the task's last retry.
var errKeepPending = errors.New("transaction kept pending")

// keepPending holds a task that keeps failing for a reason other than the
// transaction itself at its second-to-last attempt, so asynq goes on retrying
// it at that backoff instead of archiving it, and it is never rejected.
func keepPending(ctx context.Context, cfg *config.Configuration, transactionID string, err error) error {
	retryCount, _ := asynq.GetRetryCount(ctx)
	if err == nil || blnk.IsBusinessRejection(err) || !hasReachedMaxRetryAttempt(cfg, retryCount+1) {
		return err
	}
	logrus.WithError(err).WithField("transaction_id", transactionID).
		Error("Transaction still failing after its retries; keeping it pending until the cause clears")
	return fmt.Errorf("%w: %w", errKeepPending, err)
}

// processQueuedAtomicBatch applies the items of a queued atomic bulk request
// together. When one of them cannot be applied, the task is retried or every
// item is rejected.
func (b *blnkInstance) processQueuedAtomicBatch(ctx context.Context, t *asynq.Task) error {
	ctx, span := otel.Tracer("blnk.transactions.worker").Start(ctx, "Process Queued Atomic Batch From Redis Queue")
	defer span.End()

	var batch blnk.QueuedAtomicBatch
	if err := json.Unmarshal(t.Payload(), &batch); err != nil {
		logrus.Error(err)
		return err
	}
	if len(batch.Transactions) == 0 {
		return nil
	}

	startTime := time.Now()
	refused := false
	err := b.blnk.ProcessQueuedAtomicBatch(ctx, batch.BatchID, batch.Transactions, func(txn *model.Transaction, err error) error {
		refused = true
		if errors.Is(err, blnk.ErrAtomicBatchFailed) {
			return handleTransactionRejection(ctx, b, txn, err)
		}
		return b.handleRecordingError(ctx, span, txn, err)
	})
	if err == nil && !refused {
		metrics.QueueProcessingDuration.Record(ctx, time.Since(startTime).Seconds(),
			otelmetric.WithAttributes(attribute.String("result", "success")),
		)
	}
	return keepPending(ctx, b.cnf, batch.Transactions[0].TransactionID, err)
}

// recordQueuedTransaction applies a transaction taken from the queue, and
// retries or rejects it when that fails.
func (b *blnkInstance) recordQueuedTransaction(ctx context.Context, span oteltrace.Span, t *asynq.Task, txn *model.Transaction, startTime time.Time) error {
	// ProcessQueuedTransaction tries the coalesced batch first and falls back to the
	// single-transaction path itself, so the batch is attempted only once per task.
	_, err := b.blnk.ProcessQueuedTransaction(ctx, txn, b.cnf.Queue.EnableHotLane && t.Type() == b.cnf.Queue.HotQueueName)
	if err != nil {
		return b.handleRecordingError(ctx, span, txn, err)
	}

	logrus.Infof("Transaction %s processed successfully", txn.TransactionID)
	metrics.QueueProcessingDuration.Record(ctx, time.Since(startTime).Seconds(),
		otelmetric.WithAttributes(attribute.String("result", "success")),
	)
	return nil
}

// handleRecordingError retries or rejects a queued transaction that could not
// be applied.
func (b *blnkInstance) handleRecordingError(ctx context.Context, span oteltrace.Span, txn *model.Transaction, err error) error {
	// The reference is already used: an earlier attempt recorded it.
	if blnk.IsDuplicateReferenceError(err) {
		span.RecordError(err)
		return nil
	}
	// It may be recorded, so it is never rejected: the next attempt finds out.
	if errors.Is(err, database.ErrPostingOutcomeUnknown) {
		return err
	}

	if strings.Contains(strings.ToLower(err.Error()), "insufficient funds") {
		if !b.cnf.Queue.InsufficientFundRetries {
			return handleTransactionRejection(ctx, b, txn, err)
		}

		retryCount, _ := asynq.GetRetryCount(ctx)
		if hasReachedMaxRetryAttempt(b.cnf, retryCount) {
			logrus.WithFields(logrus.Fields{
				"transaction_id": txn.TransactionID,
				"retry_count":    retryCount,
				"max_retries":    b.cnf.Queue.MaxRetryAttempts,
			}).Warn("Transaction reached max retry attempts; rejecting with final processing error")
			return handleTransactionRejection(ctx, b, txn, err)
		}

		logrus.Infof("Insufficient funds for transaction %s, retry attempt %d/%d",
			txn.TransactionID, retryCount, b.cnf.Queue.MaxRetryAttempts)
		metrics.WorkerRetriesTotal.Add(ctx, 1,
			otelmetric.WithAttributes(attribute.String("reason", "insufficient_funds")),
		)
		return err // This will trigger a retry
	}

	if errors.Is(err, model.ErrOverdraftLimitExceeded) || errors.Is(err, model.ErrCurrencyMismatch) || errors.Is(err, model.ErrPrecisionMismatch) || errors.Is(err, blnk.ErrZeroAmount) {
		return handleTransactionRejection(ctx, b, txn, err)
	}

	if shouldRejectLockContentionImmediately(b.cnf, err) {
		logrus.WithFields(logrus.Fields{
			"transaction_id": txn.TransactionID,
			"error":          err.Error(),
		}).Warn("Rejecting transaction immediately due to lock contention policy")
		return handleTransactionRejection(ctx, b, txn, err)
	}

	retryCount, _ := asynq.GetRetryCount(ctx)
	if blnk.IsBusinessRejection(err) && hasReachedMaxRetryAttempt(b.cnf, retryCount) {
		logrus.WithFields(logrus.Fields{
			"transaction_id": txn.TransactionID,
			"retry_count":    retryCount,
			"max_retries":    b.cnf.Queue.MaxRetryAttempts,
			"error":          err.Error(),
		}).Warn("Transaction reached max retry attempts; rejecting with final processing error")
		return handleTransactionRejection(ctx, b, txn, err)
	}

	logrus.Infof("Transaction %s pushed back for retry due to error: %v", txn.TransactionID, err)
	metrics.WorkerRetriesTotal.Add(ctx, 1,
		otelmetric.WithAttributes(attribute.String("reason", "other")),
	)
	return err
}

func handleTransactionRejection(ctx context.Context, b *blnkInstance, txn *model.Transaction, err error) error {
	rejected, rejectErr := b.blnk.RejectTransaction(ctx, txn, err.Error())
	if rejectErr != nil {
		return rejectErr
	}
	// An item of a failed atomic batch that was applied before the batch
	// failed is rolled back, not rejected.
	if rejected.Status != blnk.StatusRejected {
		return nil
	}

	webhookErr := b.blnk.SendWebhook(blnk.NewWebhook{
		Event:   "transaction.rejected",
		Payload: *rejected,
	})
	return webhookErr
}

func hasReachedMaxRetryAttempt(cfg *config.Configuration, retryCount int) bool {
	if cfg == nil || cfg.Queue.MaxRetryAttempts <= 0 {
		return false
	}
	return retryCount >= cfg.Queue.MaxRetryAttempts
}

func shouldRejectLockContentionImmediately(cfg *config.Configuration, err error) bool {
	if cfg == nil || !cfg.Queue.RejectLockContentionImmediately {
		return false
	}
	return hotpairs.IsLockContentionError(err)
}

func searchBackpressureRetryDelay(retryInterval time.Duration) asynq.RetryDelayFunc {
	if retryInterval <= 0 {
		retryInterval = 5 * time.Second
	}
	return func(retryCount int, err error, task *asynq.Task) time.Duration {
		if errors.Is(err, search.ErrMemoryBackpressure) {
			return retryInterval
		}
		return asynq.DefaultRetryDelayFunc(retryCount, err, task)
	}
}

func isWorkerFailure(err error) bool {
	return err != nil && !errors.Is(err, search.ErrMemoryBackpressure) && !errors.Is(err, errKeepPending)
}

func markWorkerSearchBackpressure(ctx context.Context, err error) error {
	if !search.IsMemoryBackpressure(err) {
		return err
	}
	metrics.SearchBackpressureRetryTotal.Add(ctx, 1,
		otelmetric.WithAttributes(attribute.String("source", "worker")),
	)
	return search.MarkMemoryBackpressure(err)
}

// indexData indexes data into TypeSense for searchability.
// It fetches the collection name and payload from the task, ensures the collections exist,
// and sends the payload to the appropriate TypeSense collection for indexing.
func (b *blnkInstance) indexData(ctx context.Context, t *asynq.Task) error {
	if b.cnf.TypeSense.Dns == "" {
		return nil
	}

	var task blnk.IndexTask

	if err := json.Unmarshal(t.Payload(), &task); err != nil {
		logrus.Error(err)
		return err
	}

	newSearch := search.NewTypesenseClient(b.cnf.TypeSenseKey, []string{b.cnf.TypeSense.Dns}, search.DefaultTimeout)
	err := newSearch.EnsureCollectionsExist(ctx)
	if err != nil {
		err = markWorkerSearchBackpressure(ctx, err)
		if !errors.Is(err, search.ErrMemoryBackpressure) {
			logrus.Errorf("Failed to ensure collections exist: %v", err)
		}
		return err
	}

	err = b.blnk.ProcessIndexTask(ctx, task, func(ctx context.Context, collection string, document interface{}) error {
		payload, err := blnk.DocumentToIndexMap(document)
		if err != nil {
			return err
		}
		if err := newSearch.HandleNotification(ctx, collection, payload); err != nil {
			err = markWorkerSearchBackpressure(ctx, err)
			if !errors.Is(err, search.ErrMemoryBackpressure) {
				logrus.Error("Error indexing data", err)
			}
			return err
		}
		return nil
	})
	if err != nil {
		return err
	}

	logrus.Infof(" [*] Data indexed: %s", task.Collection)
	return nil
}

// indexBatchData indexes a batch of items into TypeSense in dependency order.
// Balances go in first so the transaction can reference them. The primary
// transaction is re-read from Postgres immediately before upsert so a
// create-time snapshot cannot overwrite a later metadata refresh.
func (b *blnkInstance) indexBatchData(ctx context.Context, t *asynq.Task) error {
	if b.cnf.TypeSense.Dns == "" {
		return nil
	}

	var batch search.IndexBatch

	// Unmarshal the batch data from the task payload.
	if err := json.Unmarshal(t.Payload(), &batch); err != nil {
		logrus.Error(err)
		return err
	}

	// Initialize a new TypeSense client and ensure collections exist.
	newSearch := search.NewTypesenseClient(b.cnf.TypeSenseKey, []string{b.cnf.TypeSense.Dns}, search.DefaultTimeout)
	err := newSearch.EnsureCollectionsExist(ctx)
	if err != nil {
		err = markWorkerSearchBackpressure(ctx, err)
		if !errors.Is(err, search.ErrMemoryBackpressure) {
			logrus.Errorf("Failed to ensure collections exist: %v", err)
		}
		return err
	}

	// Re-read the primary from Postgres immediately before upsert so a
	// create-time snapshot cannot overwrite a later metadata refresh.
	err = b.blnk.ProcessIndexBatch(ctx, &batch, func(ctx context.Context, collection string, document interface{}) error {
		payload, err := blnk.DocumentToIndexMap(document)
		if err != nil {
			return err
		}
		return newSearch.HandleNotification(ctx, collection, payload)
	})
	if err != nil {
		err = markWorkerSearchBackpressure(ctx, err)
		if !errors.Is(err, search.ErrMemoryBackpressure) {
			logrus.Errorf("Error indexing batch %s: %v", batch.ID, err)
		}
		return err
	}

	logrus.Infof(" [*] Batch indexed: %s (deps: %d)", batch.ID, len(batch.Dependencies))
	return nil
}

func (b *blnkInstance) processInflightCommit(ctx context.Context, t *asynq.Task) error {
	var p blnk.InflightActionPayload
	if err := json.Unmarshal(t.Payload(), &p); err != nil || p.TransactionID == "" {
		// Legacy payload: a bare JSON string transaction ID from a scheduled
		// auto-commit enqueued before this change. Treat it as a full commit.
		var txnID string
		if serr := json.Unmarshal(t.Payload(), &txnID); serr != nil || txnID == "" {
			logrus.WithError(serr).Error("failed to unmarshal inflight action payload")
			return serr
		}
		p = blnk.InflightActionPayload{TransactionID: txnID, Action: blnk.InflightActionCommit}
	}

	action := p.Action
	if action == "" {
		action = blnk.InflightActionCommit
	}

	amount := big.NewInt(0)
	if p.PreciseAmount != "" {
		if parsed, ok := new(big.Int).SetString(p.PreciseAmount, 10); ok {
			amount = parsed
		}
	}

	retryable, err := b.blnk.RunInflightActionByParentWithOptions(ctx, p.TransactionID, action, amount, p.ActionID, blnk.InflightActionOptions{MetaData: p.MetaData})
	if err != nil && retryable {
		return err // transient failure; asynq will retry
	}
	if err != nil {
		// Non-retryable failure: ack so the task doesn't poison-loop. The
		// service layer already logged the per-leg detail.
		logrus.WithError(err).WithField("transaction_id", p.TransactionID).Error("inflight action failed permanently; acking task")
	}
	return nil
}

// processInflightExpiry handles the expiry of inflight transactions.
// The scheduled id is the one returned at enqueue time. For a queued hold that
// is the QUEUED placeholder, not the INFLIGHT "_q" row that reserved the money.
// Resolve it to those legs, the same way a commit does, and void the legs. A
// leg that is already committed or voided is terminal: ack it, and do not
// release inflight balance a second time.
func (b *blnkInstance) processInflightExpiry(ctx context.Context, t *asynq.Task) error {
	var txnID string
	if err := json.Unmarshal(t.Payload(), &txnID); err != nil {
		logrus.Error(err)
		return err
	}

	// The fixed action id lets a retry of this task replay the void it already
	// wrote instead of releasing the amount again.
	retryable, err := b.blnk.RunInflightActionByParent(ctx, txnID, blnk.InflightActionVoid, big.NewInt(0), blnk.InflightTimerActionID)
	if err != nil && retryable {
		return err
	}
	if err != nil {
		logrus.WithError(err).WithField("transaction_id", txnID).Error("inflight expiry failed permanently; acking task")
	}
	return nil
}

func initializeQueues() map[string]int {
	cfg, err := config.Fetch()
	if err != nil {
		logrus.Errorf("Error fetching config, using defaults: %v", err)
		return nil
	}

	queues := make(map[string]int)
	queues[cfg.Queue.InflightExpiryQueue] = 1
	queues[cfg.Queue.InflightCommitQueue] = 1

	for i := 1; i <= cfg.Queue.NumberOfQueues; i++ {
		queueName := fmt.Sprintf("%s_%d", cfg.Queue.TransactionQueue, i)
		queues[queueName] = 1
	}
	return queues
}

func initializeHotQueues() map[string]int {
	cfg, err := config.Fetch()
	if err != nil {
		logrus.Errorf("Error fetching config, using defaults: %v", err)
		return nil
	}
	if !cfg.Queue.EnableHotLane {
		return nil
	}

	return map[string]int{
		cfg.Queue.HotQueueName: 1,
	}
}

func initializeWebhookQueues() map[string]int {
	cfg, err := config.Fetch()
	if err != nil {
		logrus.Errorf("Error fetching config, using defaults: %v", err)
		return nil
	}

	queues := make(map[string]int)
	queues[cfg.Queue.WebhookQueue] = 3
	queues[cfg.Queue.IndexQueue] = 1

	return queues
}

// workerRedisConnOpt builds an asynq connection option whose pooled
// connections are recycled before managed Redis/Valkey idle-closes them.
func workerRedisConnOpt(conf *config.Configuration) (redis_db.ConnOpt, error) {
	connOpt, err := redis_db.NewConnOpt(conf.Redis.Dns, conf.Redis.SkipTLSVerify, &redis_db.PoolConfig{
		PoolSize:        conf.Redis.PoolSize,
		MinIdleConns:    conf.Redis.MinIdleConns,
		ConnMaxIdleTime: conf.Redis.ConnMaxIdleTime,
	})
	if err != nil {
		return redis_db.ConnOpt{}, fmt.Errorf("error parsing Redis URL: %v", err)
	}
	return connOpt, nil
}

func initializeWebhookWorkerServer(conf *config.Configuration, queues map[string]int) (*asynq.Server, error) {
	connOpt, err := workerRedisConnOpt(conf)
	if err != nil {
		return nil, err
	}

	return asynq.NewServer(
		connOpt,
		asynq.Config{
			Concurrency:     conf.Queue.WebhookConcurrency,
			Queues:          queues,
			ShutdownTimeout: 30 * time.Second,
			RetryDelayFunc:  searchBackpressureRetryDelay(conf.TypeSense.BackpressureRetryInterval),
			IsFailure:       isWorkerFailure,
		},
	), nil
}

func initializeWorkerServer(conf *config.Configuration, queues map[string]int) (*asynq.Server, error) {
	connOpt, err := workerRedisConnOpt(conf)
	if err != nil {
		return nil, err
	}

	return asynq.NewServer(
		connOpt,
		asynq.Config{
			Concurrency:     conf.Queue.TransactionWorkerConcurrency,
			Queues:          queues,
			ShutdownTimeout: 30 * time.Second,
			IsFailure:       isWorkerFailure,
		},
	), nil
}

func initializeHotWorkerServer(conf *config.Configuration, queues map[string]int) (*asynq.Server, error) {
	connOpt, err := workerRedisConnOpt(conf)
	if err != nil {
		return nil, err
	}

	return asynq.NewServer(
		connOpt,
		asynq.Config{
			Concurrency:     conf.Queue.HotQueueConcurrency,
			Queues:          queues,
			ShutdownTimeout: 30 * time.Second,
			IsFailure:       isWorkerFailure,
		},
	), nil
}

func initializeTaskHandlers(b *blnkInstance, mux *asynq.ServeMux) {
	cfg, err := config.Fetch()
	if err != nil {
		logrus.Errorf("Error fetching config, using defaults: %v", err)
		return
	}

	for i := 1; i <= cfg.Queue.NumberOfQueues; i++ {
		queueName := fmt.Sprintf("%s_%d", cfg.Queue.TransactionQueue, i)
		mux.HandleFunc(queueName, b.processTransaction)
	}
	if cfg.Queue.EnableHotLane {
		mux.HandleFunc(cfg.Queue.HotQueueName, b.processTransaction)
	}
	mux.HandleFunc(blnk.QueuedAtomicBatchTask, b.processQueuedAtomicBatch)
	mux.HandleFunc(cfg.Queue.InflightExpiryQueue, b.processInflightExpiry)
	mux.HandleFunc(cfg.Queue.InflightCommitQueue, b.processInflightCommit)
}

func initializeWebhookTaskHandlers(b *blnkInstance, mux *asynq.ServeMux) {
	cfg, err := config.Fetch()
	if err != nil {
		logrus.Errorf("Error fetching config, using defaults: %v", err)
		return
	}

	mux.HandleFunc(cfg.Queue.WebhookQueue, b.blnk.ProcessWebhook)
	mux.HandleFunc("new:hook_execution", b.blnk.Hooks.ProcessHookTask)
	mux.HandleFunc(cfg.Queue.IndexQueue, b.indexData)
	mux.HandleFunc("new:index:batch", b.indexBatchData)
}

// workerCommands defines the "workers" command to start worker processes.
// The workers listen to various queues such as transaction processing, indexing, and inflight expiry.
func workerCommands(b *blnkInstance) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "workers",
		Short: "start blnk workers",
		Run: func(cmd *cobra.Command, args []string) {
			ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
			defer stop()

			conf, err := config.Fetch()
			if err != nil {
				logrus.Fatal("Error fetching config:", err)
			}

			if err := runWorkers(ctx, b, conf); err != nil {
				logrus.Fatal(err)
			}
		},
	}

	return cmd
}

// runWorkers starts the transaction, hot-lane (optional), and webhook worker
// servers plus the monitoring HTTP server, then blocks until ctx is canceled
// and shuts everything down gracefully. Extracted from the cobra Run closure
// so the full worker lifecycle is testable; startup failures are returned to
// the caller, which keeps the process-exit decision at the command layer.
func runWorkers(ctx context.Context, b *blnkInstance, conf *config.Configuration) error {
	// Same gate as blnk start. An insecure config must not bring up the queue
	// panel unless BLNK_ALLOW_INSECURE is set.
	if err := conf.RequireAPIAuthentication(); err != nil {
		return err
	}

	phClient, shutdown, err := initializeTelemetryAndObservability(context.Background(), conf)
	if err != nil {
		return err
	}
	if shutdown != nil {
		defer func() {
			tctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err := shutdown(tctx); err != nil {
				logrus.Errorf("Error during shutdown: %v", err)
			}
		}()
	}
	if phClient != nil {
		defer func() { _ = phClient.Close() }()
	}

	srv, hotSrv, webhookSrv, mux, webhookMux, err := setupWorkerServers(b, conf)
	if err != nil {
		return err
	}

	monitoringSrv := startMonitoringServer(conf)

	if err := srv.Start(mux); err != nil {
		return fmt.Errorf("could not start transaction worker server: %w", err)
	}
	if hotSrv != nil {
		if err := hotSrv.Start(mux); err != nil {
			return fmt.Errorf("could not start hot transaction worker server: %w", err)
		}
	}
	if err := webhookSrv.Start(webhookMux); err != nil {
		return fmt.Errorf("could not start webhook worker server: %w", err)
	}

	recoveryProcessor := blnk.NewQueuedTransactionRecoveryProcessor(b.blnk)
	recoveryProcessor.Start(ctx)

	logrus.Info("Workers started.")

	// Wait for SIGINT/SIGTERM (or test-driven context cancellation).
	<-ctx.Done()

	logrus.Info("Shutdown signal received. Shutting down...")

	recoveryProcessor.Stop()

	if monitoringSrv != nil {
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := monitoringSrv.Shutdown(sctx); err != nil {
			logrus.Errorf("monitoring shutdown error: %v", err)
		}
	}

	webhookSrv.Shutdown()
	if hotSrv != nil {
		hotSrv.Shutdown()
	}
	srv.Shutdown()

	logrus.Info("Shutdown complete.")
	return nil
}

func setupWorkerServers(b *blnkInstance, conf *config.Configuration) (*asynq.Server, *asynq.Server, *asynq.Server, *asynq.ServeMux, *asynq.ServeMux, error) {
	queues := initializeQueues()
	hotQueues := initializeHotQueues()
	webhookQueues := initializeWebhookQueues()

	srv, err := initializeWorkerServer(conf, queues)
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}

	var hotSrv *asynq.Server
	if conf.Queue.EnableHotLane && len(hotQueues) > 0 {
		hotSrv, err = initializeHotWorkerServer(conf, hotQueues)
		if err != nil {
			return nil, nil, nil, nil, nil, err
		}
	}

	webhookSrv, err := initializeWebhookWorkerServer(conf, webhookQueues)
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}

	mux := asynq.NewServeMux()
	initializeTaskHandlers(b, mux)

	webhookMux := asynq.NewServeMux()
	initializeWebhookTaskHandlers(b, webhookMux)

	return srv, hotSrv, webhookSrv, mux, webhookMux, nil
}

func startMonitoringServer(conf *config.Configuration) *http.Server {
	connOpt, err := workerRedisConnOpt(conf)
	if err != nil {
		logrus.Errorf("monitoring server redis setup failed: %v", err)
	}
	asynqmonHandler := asynqmon.New(asynqmon.Options{
		RootPath:     "/monitoring",
		RedisConnOpt: connOpt,
	})

	monitoringMux := http.NewServeMux()

	monitoringMux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintf(w, `{"status": "UP", "service": "worker"}`)
	})

	monitoringMux.Handle("/monitoring/", middleware.MetricsAuthHandler(conf.Server.Secure, conf.Server.MetricsBearerToken, asynqmonHandler))
	if h := trace.MetricsHandler(); h != nil {
		monitoringMux.Handle("/metrics", middleware.MetricsAuthHandler(conf.Server.Secure, conf.Server.MetricsBearerToken, h))
	}

	monitoringAddr := fmt.Sprintf(":%s", conf.Queue.MonitoringPort)
	srv := &http.Server{
		Addr:    monitoringAddr,
		Handler: monitoringMux,
	}

	go func() {
		logrus.Infof("Worker monitoring server listening on %s (health: /health, dashboard: /monitoring)", monitoringAddr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logrus.Fatalf("could not start monitoring server: %v", err)
		}
	}()

	return srv
}
