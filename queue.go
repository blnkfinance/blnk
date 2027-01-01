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
	"hash/fnv"
	"sync"
	"time"

	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/internal/hotpairs"
	redlock "github.com/blnkfinance/blnk/internal/lock"
	"github.com/blnkfinance/blnk/internal/metrics"
	redis_db "github.com/blnkfinance/blnk/internal/redis-db"
	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel/attribute"
	otelmetric "go.opentelemetry.io/otel/metric"

	"github.com/blnkfinance/blnk/model"
	"github.com/hibiken/asynq"
	"github.com/redis/go-redis/v9"
)

// Queue represents a queue for handling various tasks.
type Queue struct {
	Client      *asynq.Client
	Inspector   *asynq.Inspector
	config      *config.Configuration
	redis       redis.UniversalClient
	bpMu        sync.Mutex
	bpCheckedAt time.Time
	bpReject    bool
}

// TransactionTypePayload represents the payload for a transaction type.
type TransactionTypePayload struct {
	Data model.Transaction
}

// Inflight action names carried in an InflightActionPayload.
const (
	InflightActionCommit = "commit"
	InflightActionVoid   = "void"
)

// InflightTimerActionID is the action id of every expiry and auto-commit. The
// queue's task and queue recovery then settle a hold under one reference, and
// the unique reference index stops the second even if a Redis lock is lost.
const InflightTimerActionID = "timer"

// ErrInflightActionQueued is returned by EnqueueInflightAction when a commit or
// void for the same transaction is already queued (asynq TaskID conflict). The
// API maps it to HTTP 409.
var ErrInflightActionQueued = errors.New("a commit or void is already queued for this transaction")

// InflightActionPayload is the task payload for a queued inflight commit/void.
// ActionID is generated once at enqueue time and seeds the per-leg commit/void
// references so asynq retries are idempotent.
type InflightActionPayload struct {
	TransactionID string `json:"transaction_id"`
	Action        string `json:"action"`         // "commit" | "void"
	PreciseAmount string `json:"precise_amount"` // big.Int string; "0" = full remaining
	ActionID      string `json:"action_id"`

	// MetaData is the caller's meta_data for the committed or voided child.
	MetaData map[string]interface{} `json:"meta_data,omitempty"`
}

// EnqueueInflightAction enqueues a commit or void to the inflight-commit queue.
// The asynq TaskID dedups concurrent actions for the same transaction: a second
// enqueue while one is pending/active returns ErrInflightActionQueued. One whose
// retries ran out is archived and will not run again, so it is replaced. The
// "inflight-action:" prefix is intentionally distinct from the scheduled
// auto-commit TaskID (the bare transaction ID) so a pre-scheduled
// inflight_commit_date task does not block a manual commit/void.
func (q *Queue) EnqueueInflightAction(ctx context.Context, p InflightActionPayload) error {
	payload, err := json.Marshal(p)
	if err != nil {
		return err
	}

	taskID := "inflight-action:" + p.TransactionID
	taskOptions := []asynq.Option{
		asynq.TaskID(taskID),
		asynq.Queue(q.config.Queue.InflightCommitQueue),
		asynq.MaxRetry(q.config.Queue.MaxRetryAttempts),
	}

	task := asynq.NewTask(q.config.Queue.InflightCommitQueue, payload, taskOptions...)
	_, err = q.Client.EnqueueContext(ctx, task)
	if errors.Is(err, asynq.ErrTaskIDConflict) {
		err = q.replaceArchivedInflightAction(ctx, task, taskID)
	}
	if err != nil {
		if errors.Is(err, ErrInflightActionQueued) {
			return err
		}
		logrus.WithError(err).WithField("transaction_id", p.TransactionID).Error("failed to enqueue inflight action")
		return err
	}

	logrus.WithFields(logrus.Fields{"transaction_id": p.TransactionID, "action": p.Action}).Debug("successfully enqueued inflight action")
	return nil
}

// replaceArchivedInflightAction enqueues task in place of an archived task with
// the same ID, and returns ErrInflightActionQueued when that task can still run.
// The lock keeps two callers that both see the archived task from deleting each
// other's replacement: the payloads can differ, and both would report success.
func (q *Queue) replaceArchivedInflightAction(ctx context.Context, task *asynq.Task, taskID string) error {
	locker := redlock.NewLocker(q.redis, "replace-"+taskID, model.GenerateUUIDWithSuffix("loc"))
	if err := locker.Lock(ctx, 30*time.Second); err != nil {
		if errors.Is(err, redlock.ErrLockHeld) {
			return ErrInflightActionQueued
		}
		return err
	}
	defer func() {
		if err := locker.Unlock(ctx); err != nil {
			logrus.WithError(err).WithField("task_id", taskID).Warn("failed to release inflight action lock")
		}
	}()

	queueName := task.Type()
	info, err := q.Inspector.GetTaskInfo(queueName, taskID)
	switch {
	case err == nil && info.State == asynq.TaskStateArchived:
		if err := q.Inspector.DeleteTask(queueName, taskID); err != nil && !errors.Is(err, asynq.ErrTaskNotFound) {
			return fmt.Errorf("delete archived task %s: %w", taskID, err)
		}
	case err == nil:
		return ErrInflightActionQueued
	case !errors.Is(err, asynq.ErrTaskNotFound):
		return fmt.Errorf("inspect conflicting task %s: %w", taskID, err)
	}

	_, err = q.Client.EnqueueContext(ctx, task)
	if errors.Is(err, asynq.ErrTaskIDConflict) {
		return ErrInflightActionQueued
	}
	return err
}

// NewQueue initializes a new Queue instance with the provided configuration.
//
// Parameters:
// - conf *config.Configuration: The configuration for the queue.
//
// Returns:
// - *Queue: A pointer to the newly created Queue instance.
func NewQueue(conf *config.Configuration, client *asynq.Client, redisClient redis.UniversalClient) *Queue {
	connOpt, err := redis_db.NewConnOpt(conf.Redis.Dns, conf.Redis.SkipTLSVerify, &redis_db.PoolConfig{
		PoolSize:        conf.Redis.PoolSize,
		MinIdleConns:    conf.Redis.MinIdleConns,
		ConnMaxIdleTime: conf.Redis.ConnMaxIdleTime,
	})
	if err != nil {
		logrus.WithError(err).Fatal("failed to parse Redis URL")
	}

	inspector := asynq.NewInspector(connOpt)
	return &Queue{
		Client:    client,
		Inspector: inspector,
		config:    conf,
		redis:     redisClient,
	}
}

// queueInflightExpiry enqueues a task to handle inflight expiry for a transaction.
//
// Parameters:
// - transactionID string: The ID of the transaction.
// - expiresAt time.Time: The expiration time for the inflight status.
//
// Returns:
// - error: An error if the task could not be enqueued.
func (q *Queue) queueInflightExpiry(transactionID string, expiresAt time.Time) error {
	IPayload, err := json.Marshal(transactionID)
	if err != nil {
		return err
	}
	taskOptions := []asynq.Option{
		asynq.TaskID(transactionID),
		asynq.Queue(q.config.Queue.InflightExpiryQueue),
		asynq.ProcessIn(time.Until(expiresAt)),
	}
	task := asynq.NewTask(q.config.Queue.InflightExpiryQueue, IPayload, taskOptions...)
	_, err = q.Client.Enqueue(task)
	if err != nil {
		logrus.WithError(err).WithField("transaction_id", transactionID).Error("failed to enqueue inflight expiry")
		return err
	}
	logrus.WithField("transaction_id", transactionID).Debug("successfully enqueued inflight expiry")
	return nil
}

// queueIndexBatch enqueues a batch of items to be indexed in dependency order.
// This ensures that dependencies (e.g., balances) are indexed before the primary item (e.g., transaction).
// Uses the same IndexQueue but with a different task type for routing.
//
// Parameters:
// - batch interface{}: The batch containing dependencies and primary item to index.
//
// Returns:
// - error: An error if the task could not be enqueued.
func (q *Queue) queueIndexBatch(batch interface{}) error {
	if q.config.TypeSense.Dns == "" {
		return nil
	}

	payload, err := json.Marshal(batch)
	if err != nil {
		return err
	}

	taskOptions := []asynq.Option{asynq.Queue(q.config.Queue.IndexQueue)}
	task := asynq.NewTask("new:index:batch", payload, taskOptions...)
	_, err = q.Client.Enqueue(task)
	if err != nil {
		logrus.WithError(err).Error("failed to enqueue index batch")
		return err
	}
	logrus.Debug("successfully enqueued index batch")
	return nil
}

// queueIndexData enqueues a task to index data in a specified collection.
//
// Parameters:
// - id string: The ID of the data to index.
// - collection string: The name of the collection to index the data in.
// - data interface{}: The data to be indexed.
//
// Returns:
// - error: An error if the task could not be enqueued.
func (q *Queue) queueIndexData(id string, collection string, data interface{}) error {
	if q.config.TypeSense.Dns == "" {
		return nil
	}

	payload := map[string]interface{}{
		"collection": collection,
		"payload":    data,
	}

	IPayload, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	taskOptions := []asynq.Option{asynq.Queue(q.config.Queue.IndexQueue)}
	task := asynq.NewTask(q.config.Queue.IndexQueue, IPayload, taskOptions...)
	_, err = q.Client.Enqueue(task)
	if err != nil {
		logrus.WithError(err).WithField("id", id).Error("failed to enqueue index data")
		return err
	}
	logrus.WithField("id", id).Debug("successfully enqueued index data")
	return nil
}

// queueIndexRefresh enqueues a metadata reindex task that carries only the
// document ID. The worker re-reads Postgres before upserting so concurrent
// metadata updates cannot leave Typesense on an older snapshot.
func (q *Queue) queueIndexRefresh(documentID, collection string) error {
	if q.config.TypeSense.Dns == "" {
		return nil
	}

	taskBody := IndexTask{
		Collection: collection,
		DocumentID: documentID,
		Mode:       IndexModeRefresh,
	}
	IPayload, err := json.Marshal(taskBody)
	if err != nil {
		return err
	}

	taskOptions := []asynq.Option{
		asynq.Queue(q.config.Queue.IndexQueue),
		asynq.TaskID(fmt.Sprintf("index:refresh:%s:%s", collection, documentID)),
	}
	task := asynq.NewTask(q.config.Queue.IndexQueue, IPayload, taskOptions...)
	if _, err := q.Client.Enqueue(task); err != nil {
		if errors.Is(err, asynq.ErrTaskIDConflict) {
			return nil
		}
		logrus.WithError(err).WithField("id", documentID).Error("failed to enqueue index refresh")
		return err
	}
	logrus.WithFields(logrus.Fields{"id": documentID, "collection": collection}).Debug("successfully enqueued index refresh")
	return nil
}

// queueIndexRefreshScope enqueues a metadata reindex for every transaction row
// matched by UpdateTransactionMetadata (direct ID or parent_transaction).
func (q *Queue) queueIndexRefreshScope(scopeID, collection string) error {
	if q.config.TypeSense.Dns == "" {
		return nil
	}

	taskBody := IndexTask{
		Collection: collection,
		ScopeID:    scopeID,
		Mode:       IndexModeRefresh,
	}
	IPayload, err := json.Marshal(taskBody)
	if err != nil {
		return err
	}

	taskOptions := []asynq.Option{
		asynq.Queue(q.config.Queue.IndexQueue),
		asynq.TaskID(fmt.Sprintf("index:refresh:%s:scope:%s", collection, scopeID)),
	}
	task := asynq.NewTask(q.config.Queue.IndexQueue, IPayload, taskOptions...)
	if _, err := q.Client.Enqueue(task); err != nil {
		if errors.Is(err, asynq.ErrTaskIDConflict) {
			return nil
		}
		logrus.WithError(err).WithField("scope_id", scopeID).Error("failed to enqueue index refresh scope")
		return err
	}
	logrus.WithFields(logrus.Fields{"scope_id": scopeID, "collection": collection}).Debug("successfully enqueued index refresh scope")
	return nil
}

// Enqueue enqueues a transaction to the Redis queue.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - transaction *model.Transaction: The transaction to be enqueued.
//
// Returns:
// - error: An error if the transaction could not be enqueued.
func (q *Queue) Enqueue(ctx context.Context, transaction *model.Transaction) error {
	ctx, span := tracer.Start(ctx, "Adding Transaction To Redis Queue")
	defer span.End()

	if err := q.assertEnqueueAllowed(ctx); err != nil {
		return err
	}

	payload, err := json.Marshal(transaction)
	if err != nil {
		return err
	}
	task := q.geTask(transaction, payload)
	err = q.enqueueTransactionTask(ctx, task, queuedTaskID(transaction))
	if err != nil {
		logrus.WithError(err).WithField("reference", transaction.Reference).Error("failed to enqueue transaction")
		return err
	}
	logrus.WithField("reference", transaction.Reference).Debug("successfully enqueued transaction")

	// Record enqueue metrics.
	metrics.QueueEnqueuedTotal.Add(ctx, 1,
		otelmetric.WithAttributes(attribute.String("queue_name", task.Type())),
	)

	return nil
}

// QueuedAtomicBatchTask is the type of the task that runs the items of a
// queued atomic bulk request. Workers must be upgraded before the API: a
// worker without a handler for this type fails the task, so asynq retries it
// rather than dropping it, and queue recovery still finds the QUEUED rows if
// the retries run out.
const QueuedAtomicBatchTask = "new:atomic_batch"

// QueuedAtomicBatch is the payload of a QueuedAtomicBatchTask: the queued
// transactions of the batch in the order sent, the legs of a split item one
// after another.
type QueuedAtomicBatch struct {
	BatchID      string               `json:"batch_id"`
	Transactions []*model.Transaction `json:"transactions"`
}

// EnqueueQueuedAtomicBatch enqueues the items of a queued atomic bulk request
// as one task, on the queue of the first item's source. The other items do not
// go through their own sources' queues, so they are not ordered against other
// transactions on those queues; the balance locks keep each item correct, and
// the batch lock keeps the batch's items in the order sent. The whole batch is
// one payload, so its size grows with the request.
func (q *Queue) EnqueueQueuedAtomicBatch(ctx context.Context, batch *QueuedAtomicBatch) error {
	ctx, span := tracer.Start(ctx, "Adding Atomic Batch To Redis Queue")
	defer span.End()

	if err := q.assertEnqueueAllowed(ctx); err != nil {
		return err
	}

	payload, err := json.Marshal(batch)
	if err != nil {
		return err
	}
	queueName := q.balanceQueueName(batch.Transactions[0].Source)
	task := asynq.NewTask(QueuedAtomicBatchTask, payload, asynq.TaskID(batch.BatchID), asynq.Queue(queueName))
	if _, err := q.Client.EnqueueContext(ctx, task, asynq.MaxRetry(q.config.Queue.MaxRetryAttempts)); err != nil {
		logrus.WithError(err).WithField("batch_id", batch.BatchID).Error("failed to enqueue atomic batch")
		return err
	}
	logrus.WithField("batch_id", batch.BatchID).Debug("successfully enqueued atomic batch")

	metrics.QueueEnqueuedTotal.Add(ctx, 1,
		otelmetric.WithAttributes(attribute.String("queue_name", queueName)),
	)
	return nil
}

// QueueInflightExpiry handles queuing a transaction for inflight expiration.
// This method is separate from the main Enqueue to ensure expiration is handled
// regardless of whether the transaction is queued or processed immediately.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - transaction *model.Transaction: The transaction to queue for expiration.
//
// Returns:
// - error: An error if the expiration could not be queued.
func (q *Queue) QueueInflightExpiry(ctx context.Context, transaction *model.Transaction) error {
	if !transaction.InflightExpiryDate.IsZero() {
		return q.queueInflightExpiry(transaction.TransactionID, transaction.InflightExpiryDate)
	}
	return nil
}

// geTask generates a task for a transaction and assigns it to a specific queue based on the balance ID.
// It ensures that transactions are evenly distributed across multiple queues by hashing the balance ID.
// This approach helps to avoid race conditions on a balance by ensuring that all transactions related to the same balance
// are processed serially within the same queue, thereby maintaining accuracy and consistency.
//
// Parameters:
// - transaction *model.Transaction: The transaction for which to generate the task.
// - payload []byte: The payload for the task, typically the serialized transaction data.
//
// Returns:
// - *asynq.Task: The generated task ready to be enqueued.
func (q *Queue) geTask(transaction *model.Transaction, payload []byte) *asynq.Task {
	queueName := q.transactionQueueName(transaction)

	taskOptions := []asynq.Option{asynq.TaskID(queuedTaskID(transaction)), asynq.Queue(queueName)}
	if !transaction.ScheduledFor.IsZero() {
		taskOptions = append(taskOptions, asynq.ProcessIn(time.Until(transaction.ScheduledFor)))
	}

	return asynq.NewTask(queueName, payload, taskOptions...)
}

// queuedTaskID is the asynq task ID of a transaction task. A queue copy of a QUEUED or
// SCHEDULED row (see createQueueCopy) uses that row's ID, its ParentTransaction: each row is
// enqueued once (a split leg is its own row), and a coalescing leader that applied the row can
// work the task ID out again and drop the task (see removeCoalescedMemberTasks). Any other
// transaction task keeps its own TransactionID; a commit of an inflight transaction, for one,
// carries the inflight transaction as its parent, and one inflight transaction can be committed
// in parts.
func queuedTaskID(transaction *model.Transaction) string {
	if transaction.ParentTransaction != "" &&
		(transaction.Status == StatusQueued || transaction.Status == StatusScheduled) {
		return transaction.ParentTransaction
	}
	return transaction.TransactionID
}

// enqueueTransactionTask enqueues a transaction task. When a task with the same ID already
// exists, the row is already queued if that task is pending, active, scheduled or waiting for a
// retry, and the call succeeds. A task that is archived or completed will not run again, so it
// is deleted and the task enqueued again: a row is never left with no live task.
func (q *Queue) enqueueTransactionTask(ctx context.Context, task *asynq.Task, taskID string) error {
	opts := []asynq.Option{asynq.MaxRetry(q.config.Queue.MaxRetryAttempts)}
	_, err := q.Client.EnqueueContext(ctx, task, opts...)
	if err == nil || !errors.Is(err, asynq.ErrTaskIDConflict) || q.Inspector == nil {
		return err
	}
	queueName := task.Type()
	info, infoErr := q.Inspector.GetTaskInfo(queueName, taskID)
	switch {
	case infoErr == nil && (info.State == asynq.TaskStateArchived || info.State == asynq.TaskStateCompleted):
		if delErr := q.Inspector.DeleteTask(queueName, taskID); delErr != nil && !errors.Is(delErr, asynq.ErrTaskNotFound) {
			return fmt.Errorf("delete finished task %s before re-enqueue: %w", taskID, delErr)
		}
	case infoErr == nil:
		// Pending, active, scheduled, retry or aggregating: the row is already queued.
		return nil
	case errors.Is(infoErr, asynq.ErrTaskNotFound) || errors.Is(infoErr, asynq.ErrQueueNotFound):
		// The task finished and was removed between the two calls; enqueue it again.
	default:
		return fmt.Errorf("inspect conflicting task %s: %w", taskID, infoErr)
	}
	_, err = q.Client.EnqueueContext(ctx, task, opts...)
	if errors.Is(err, asynq.ErrTaskIDConflict) {
		// Another caller re-enqueued it first.
		return nil
	}
	return err
}

func (q *Queue) transactionQueueName(transaction *model.Transaction) string {
	if q.config.Queue.EnableHotLane && transaction != nil && transaction.MetaData != nil {
		if hotpairs.QueueLaneFromMetadata(transaction.MetaData) == hotpairs.LaneHot {
			metrics.HotpairsLaneRoutedTotal.Add(context.Background(), 1,
				otelmetric.WithAttributes(attribute.String("lane", "hot")),
			)
			return q.config.Queue.HotQueueName
		}
	}

	metrics.HotpairsLaneRoutedTotal.Add(context.Background(), 1,
		otelmetric.WithAttributes(attribute.String("lane", "normal")),
	)
	return q.balanceQueueName(transaction.Source)
}

func (q *Queue) balanceQueueName(balanceID string) string {
	queueIndex := hashBalanceID(balanceID) % q.config.Queue.NumberOfQueues
	return fmt.Sprintf("%s_%d", q.config.Queue.TransactionQueue, queueIndex+1)
}

// hashBalanceID returns a consistent hash value for a string balance ID.
//
// Parameters:
// - balanceID string: The balance ID to hash.
//
// Returns:
// - int: The hash value of the balance ID.
func hashBalanceID(balanceID string) int {
	hasher := fnv.New32a()
	_, _ = hasher.Write([]byte(balanceID))
	return int(hasher.Sum32())
}

// GetTransactionFromQueue retrieves a transaction from the queue by its ID.
//
// Parameters:
// - transactionID string: The ID of the transaction to retrieve.
//
// Returns:
// - *model.Transaction: A pointer to the Transaction model if found.
// - error: An error if the transaction could not be retrieved.
func (q *Queue) GetTransactionFromQueue(transactionID string) (*model.Transaction, error) {
	var queues []string
	for i := 1; i <= q.config.Queue.NumberOfQueues; i++ {
		queues = append(queues, fmt.Sprintf("%s_%d", q.config.Queue.TransactionQueue, i))
	}
	if q.config.Queue.EnableHotLane {
		queues = append(queues, q.config.Queue.HotQueueName)
	}

	var readErr error
	for _, name := range queues {
		task, err := q.Inspector.GetTaskInfo(name, transactionID)
		if errors.Is(err, asynq.ErrQueueNotFound) || errors.Is(err, asynq.ErrTaskNotFound) {
			continue
		}
		if err != nil {
			// A later queue can still establish where the transaction is.
			readErr = errors.Join(readErr, fmt.Errorf("read queue %s: %w", name, err))
			continue
		}
		var txn model.Transaction
		if err := json.Unmarshal(task.Payload, &txn); err != nil {
			return nil, err
		}
		return &txn, nil
	}
	return nil, readErr
}

// queueInflightCommit enqueues a task to handle inflight commit for a transaction.
//
// Parameters:
// - transactionID string: The ID of the transaction.
// - commitAt time.Time: The scheduled time to automatically commit the inflight transaction.
//
// Returns:
// - error: An error if the task could not be enqueued.
func (q *Queue) queueInflightCommit(transactionID string, commitAt time.Time) error {
	// Use the same struct payload and worker path as manual actions so the
	// scheduled auto-commit also covers all inflight legs and is idempotent on
	// retry. The TaskID stays the bare transaction ID (unchanged).
	IPayload, err := json.Marshal(InflightActionPayload{
		TransactionID: transactionID,
		Action:        InflightActionCommit,
		PreciseAmount: "0",
		ActionID:      InflightTimerActionID,
	})
	if err != nil {
		return err
	}

	taskOptions := []asynq.Option{
		asynq.TaskID(transactionID),
		asynq.Queue(q.config.Queue.InflightCommitQueue),
		asynq.ProcessIn(time.Until(commitAt)),
	}

	task := asynq.NewTask(q.config.Queue.InflightCommitQueue, IPayload, taskOptions...)
	_, err = q.Client.Enqueue(task)
	if err != nil {
		logrus.WithError(err).WithField("transaction_id", transactionID).Error("failed to enqueue inflight commit")
		return err
	}

	logrus.WithField("transaction_id", transactionID).Debug("successfully enqueued inflight commit")
	return nil
}

// QueueInflightCommit schedules an automatic commit for an inflight transaction at the specified date.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - transaction *model.Transaction: The transaction to be committed automatically.
//
// Returns:
// - error: An error if the task could not be enqueued.
func (q *Queue) QueueInflightCommit(ctx context.Context, transaction *model.Transaction) error {
	if !transaction.InflightCommitDate.IsZero() {
		return q.queueInflightCommit(transaction.TransactionID, transaction.InflightCommitDate)
	}
	return nil
}
