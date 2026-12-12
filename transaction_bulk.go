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
	"math/big"
	"strings"
	"time"

	"github.com/blnkfinance/blnk/internal/apierror"
	redlock "github.com/blnkfinance/blnk/internal/lock"
	"github.com/blnkfinance/blnk/model"
	"github.com/hibiken/asynq"
	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel/attribute"
)

// BulkTransactionError reports the failure of a synchronous bulk batch.
//
// Message is the client-facing sentence: the failing item's error plus what
// happened to the rest of the batch (rolled back, or left in place). cause is
// the error the item itself raised, kept so callers can unwrap to it — the
// API layer resolves the response's error code from there, which is how a
// missing balance inside a batch reports BAL_NOT_FOUND rather than being
// text-matched into TXN_NOT_FOUND.
type BulkTransactionError struct {
	Message string
	cause   error
}

func (e *BulkTransactionError) Error() string { return e.Message }

func (e *BulkTransactionError) Unwrap() error { return e.cause }

// processBulkTransactions saves and queues the items of a bulk request in the
// order sent. The queued items of an atomic request are enqueued together, as
// one task, once every item is saved. When an item fails, nothing is enqueued:
// the items saved before it are returned as pending, and the caller enqueues
// them with enqueueQueuedAtomicBatch only after it has marked the batch failed,
// so the worker rejects them instead of applying them.
func (l *Blnk) processBulkTransactions(ctx context.Context, transactions []*model.Transaction, batchID string, inflight bool, skipQueue bool) (pending *QueuedAtomicBatch, err error) {
	batch := &QueuedAtomicBatch{BatchID: batchID}

	for i, txn := range transactions {
		// Set transaction properties
		txn.Inflight = inflight
		txn.SkipQueue = skipQueue // Process synchronously within the batch context first
		txn.ParentTransaction = batchID

		// Add sequence number to metadata
		if txn.MetaData == nil {
			txn.MetaData = make(map[string]interface{})
		}
		txn.MetaData["sequence"] = i + 1

		// Queue the transaction (which will record it if SkipQueue is true)
		if _, err := l.queueTransaction(ctx, txn, batch); err != nil {
			// Create a more descriptive error that includes transaction reference details.
			// The index is 0-based to match the position reported by the request
			// validation errors for the same batch ("transactions[0]", and the
			// "index" field of error_detail.details), so a client pointing at the
			// offending item does not have to know which layer rejected it.
			return batch, fmt.Errorf("failed to queue transactions[%d] (Reference: %s, Source: %s, Destination: %s, Amount: %.2f): %w",
				i, txn.Reference, txn.Source, txn.Destination, txn.Amount, err)
		}
	}
	l.enqueueQueuedAtomicBatch(ctx, batch)
	return nil, nil
}

// enqueueQueuedAtomicBatch enqueues the items of a queued atomic bulk request
// saved so far as one task. Their rows are saved, so when the enqueue fails,
// queue recovery picks them up.
func (l *Blnk) enqueueQueuedAtomicBatch(ctx context.Context, batch *QueuedAtomicBatch) {
	if batch == nil || len(batch.Transactions) == 0 {
		return
	}
	if err := l.queue.EnqueueQueuedAtomicBatch(context.WithoutCancel(ctx), batch); err != nil {
		logrus.WithError(err).WithField("batch_id", batch.BatchID).
			Warn("atomic batch saved as QUEUED but not enqueued; queue recovery will pick it up")
	}
}

// rollbackBatchTransactions performs a rollback of transactions in a batch.
// Voids and refunds are applied before it returns. It returns the action
// performed (voided/refunded), how many transactions it rolled back, and any
// error that occurred.
func (l *Blnk) rollbackBatchTransactions(ctx context.Context, batchID string, isInflight bool) (string, int, error) {
	action := "refunded"
	var count int
	var rollbackErr error

	if isInflight {
		action = "voided"
		count, rollbackErr = l.voidInflightBatchTransactions(ctx, batchID)
	} else {
		count, rollbackErr = l.refundBatchTransactions(ctx, batchID)
	}

	l.logRollbackResult(batchID, action, rollbackErr)
	return action, count, rollbackErr
}

const (
	// minAtomicRollbackBudget is the least time a failed atomic batch gets to
	// wait for the batch lock and compensate its items.
	minAtomicRollbackBudget = 30 * time.Second
	// atomicRollbackPerItem is added per batch item: compensation writes one
	// refund or void per applied item.
	atomicRollbackPerItem = 25 * time.Millisecond
)

// atomicRollbackBudget is how long compensation of a failed atomic batch may
// run once it is detached from the caller. transaction.atomic_rollback_timeout
// sets it; otherwise it scales with the batch size, taken from size when the
// caller knows it or from the queued batch's tracked size.
func (l *Blnk) atomicRollbackBudget(ctx context.Context, batchID string, size int) time.Duration {
	if configured := l.Config().Transaction.AtomicRollbackTimeout; configured > 0 {
		return configured
	}
	if size <= 0 && l.redis != nil {
		if tracked, err := l.redis.HGet(ctx, atomicBatchProgressKey(batchID), "size").Int(); err == nil {
			size = tracked
		}
	}
	return minAtomicRollbackBudget + time.Duration(size)*atomicRollbackPerItem
}

// rollbackFailedBulkRequest compensates accepted work even if the caller has
// disconnected. Queued atomic items must be stopped before taking the batch
// lock: a worker already holding it may finish, but subsequent workers must
// reject their items, and rollback waits until the current worker is done.
func (l *Blnk) rollbackFailedBulkRequest(ctx context.Context, batchID string, size int, isInflight, queuedAtomic bool) (int, error) {
	if !queuedAtomic {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), l.atomicRollbackBudget(ctx, batchID, size))
		defer cancel()
		_, count, err := l.rollbackBatchTransactions(ctx, batchID, isInflight)
		return count, err
	}
	var count int
	err := l.withFailedQueuedAtomicBatch(ctx, batchID, size, func(ctx context.Context) error {
		var err error
		count, err = l.rollBackQueuedAtomicBatch(ctx, batchID, isInflight)
		if err != nil {
			return err
		}
		// The request answers for the batch. Mark it reported so the worker
		// rejects the items still queued without a bulk_transaction.failed
		// webhook for a request that already got its error.
		return l.redis.SetNX(ctx, atomicBatchReportedKey(batchID), time.Now().UTC().Format(time.RFC3339), atomicBatchMarkTTL).Err()
	})
	action := "refunded"
	if isInflight {
		action = "voided"
	}
	l.logRollbackResult(batchID, action, err)
	return count, err
}

func (l *Blnk) withFailedQueuedAtomicBatch(ctx context.Context, batchID string, size int, rollback func(context.Context) error) error {
	budget := l.atomicRollbackBudget(ctx, batchID, size)
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), budget)
	defer cancel()
	// Write the durable rejection first: it needs only Postgres, so a Redis
	// outage that failed the request cannot also leave the queued items free
	// to apply. The unique reference makes it safe without the batch lock.
	// It is repeated under the lock below, so a failure here is only logged.
	if err := l.persistQueuedAtomicBatchFailure(ctx, batchID); err != nil {
		logrus.WithError(err).WithField("batch_id", batchID).Warn("failed to record atomic batch failure before taking its lock")
	}
	if err := l.markQueuedAtomicBatchFailed(ctx, batchID); err != nil {
		return err
	}
	// Compensation has no guaranteed later task to retry it. Always wait for
	// the active worker, even when ordinary workers use fail-fast locking.
	locker := redlock.NewLocker(l.redis, atomicBatchLockKey(batchID), model.GenerateUUIDWithSuffix("loc"))
	if err := locker.WaitLock(ctx, l.Config().Transaction.LockDuration, budget); err != nil {
		return fmt.Errorf("failed to acquire rollback lock for atomic batch %s: %w", batchID, err)
	}
	defer l.releaseSingleLock(ctx, locker)
	if err := l.persistQueuedAtomicBatchFailure(ctx, batchID); err != nil {
		return err
	}
	return rollback(ctx)
}

// persistQueuedAtomicBatchFailure rejects an actual accepted item before
// compensation. Its immutable child is durable evidence that prevents both
// workers and queue recovery from resuming this batch after Redis data loss.
// It may run without the batch lock: the rejection takes the execution
// reference the worker would use, so the unique reference index lets only one
// of them land. RecordTransaction deliberately avoids the recursive rollback
// performed by RejectTransaction for atomic items.
func (l *Blnk) persistQueuedAtomicBatchFailure(ctx context.Context, batchID string) error {
	rejected, err := l.datasource.BatchHasRejectedTransaction(ctx, batchID)
	if err != nil || rejected {
		return err
	}
	original, err := l.datasource.GetPendingAtomicBatchTransaction(ctx, batchID)
	if err != nil || original == nil {
		// If every accepted item has landed, their existing children already
		// prevent execution retries from applying them again.
		return err
	}
	rejection := createQueueCopy(original, original.Reference)
	rejection.Status = StatusRejected
	if rejection.MetaData == nil {
		rejection.MetaData = make(map[string]interface{})
	}
	rejection.MetaData["QUEUED_PARENT_TRANSACTION"] = batchID
	rejection.MetaData["blnk_rejection_reason"] = ErrAtomicBatchFailed.Error()
	model.ApplyPrecision(rejection)
	occupied, err := l.datasource.TransactionExistsByRef(ctx, rejection.Reference)
	if err != nil {
		return err
	}
	if !occupied {
		_, err = l.datasource.RecordTransaction(ctx, rejection)
		if !IsDuplicateReferenceError(err) {
			return err
		}
	}
	// A concurrent abort may have won the canonical reference since the
	// pending-item lookup. Otherwise the conflict writer verifies ownership
	// and locks the accepted original before recording an alternate rejection.
	failed, err := l.datasource.BatchHasRejectedTransaction(ctx, batchID)
	if err != nil || failed {
		return err
	}
	_, _, err = l.datasource.RecordQueuedReferenceConflictRejection(ctx, rejection)
	return err
}

// voidInflightBatchTransactions voids all inflight transactions in a batch
// and returns how many it voided.
func (l *Blnk) voidInflightBatchTransactions(ctx context.Context, batchID string) (int, error) {
	voided, err := l.ProcessTransactionInBatches(
		ctx,
		batchID,
		big.NewInt(0),
		1, // Assuming 1 worker is sufficient for rollback, adjust if needed
		false,
		l.GetInflightTransactionsByParentID,
		l.VoidWorker,
	)
	return len(voided), err
}

// refundBatchTransactions refunds the applied transactions of a batch and
// returns how many of them are refunded. The refunds are applied here rather
// than queued, so the balances are back when it returns. Each refund keeps the
// metadata of what it refunds, QUEUED_PARENT_TRANSACTION included, so it is
// listed under the batch with it. The lookup leaves the refunds out, and a
// transaction refunded by an earlier, incomplete pass counts as refunded and
// is not refunded again, so running it twice changes nothing.
func (l *Blnk) refundBatchTransactions(ctx context.Context, batchID string) (int, error) {
	// Collect the applied transactions before refunding any, so the pages do
	// not shift while the refunds are written.
	batchSize := l.Config().Transaction.BatchSize
	if batchSize <= 0 {
		batchSize = 100
	}
	var applied []*model.Transaction
	for offset := int64(0); ; offset += int64(batchSize) {
		page, err := l.GetRefundableTransactionsByParentID(ctx, batchID, batchSize, offset)
		if err != nil {
			return 0, err
		}
		applied = append(applied, page...)
		if len(page) < batchSize {
			break
		}
	}

	var refunded int
	var errs []error
	for _, txn := range applied {
		_, err := l.RefundTransactionWithOptions(ctx, txn.TransactionID, RefundOptions{SkipQueue: true})
		if err != nil && !isTransactionAlreadyRefundedError(err) {
			errs = append(errs, err)
			continue
		}
		refunded++
	}
	return refunded, errors.Join(errs...)
}

// batchFailureMessage says why an atomic batch failed and what its rollback
// did. It is built after the rollback, so it reports refunds and voids that
// have been applied, not ones still to come.
func batchFailureMessage(err error, isInflight bool, count int, rollbackErr error) string {
	action, kind, nothing := "refunded", "applied", "Nothing from this batch had been applied, so nothing was refunded"
	if isInflight {
		action, kind, nothing = "voided", "inflight", "Nothing from this batch was inflight yet, so nothing was voided"
	}
	switch {
	case rollbackErr != nil:
		return fmt.Sprintf("%s. Failed to roll back all transactions: %s", err.Error(), rollbackErr.Error())
	case count == 0:
		return fmt.Sprintf("%s. %s; the remaining transactions will not be processed.", err.Error(), nothing)
	default:
		return fmt.Sprintf("%s. %d %s transaction(s) from this batch have been %s; the remaining transactions will not be processed.", err.Error(), count, kind, action)
	}
}

// logRollbackResult logs the outcome of a rollback operation
func (l *Blnk) logRollbackResult(batchID string, action string, err error) {
	if err != nil {
		logrus.WithError(err).WithField("batch_id", batchID).Error("failed to rollback batch transactions")
	} else {
		logrus.WithFields(logrus.Fields{
			"batch_id": batchID,
			"action":   action,
		}).Info("successfully rolled back atomic batch")
	}
}

// sendBulkTransactionWebhook sends a webhook notification for a bulk transaction result
func (l *Blnk) sendBulkTransactionWebhook(batchID, status, errorMsg string, transactionCount int) {
	err := l.SendWebhook(bulkTransactionWebhook(batchID, status, errorMsg, transactionCount))
	if err != nil {
		logrus.WithError(err).WithField("batch_id", batchID).Error("failed to send webhook notification")
	}
}

// bulkTransactionWebhook builds the bulk_transaction.<status> notification.
func bulkTransactionWebhook(batchID, status, errorMsg string, transactionCount int) NewWebhook {
	// Create payload with or without error info depending on status
	payload := map[string]interface{}{
		"batch_id":  batchID,
		"status":    status,
		"timestamp": time.Now(),
	}

	// Only include transaction count for success cases
	if status != "failed" {
		payload["transaction_count"] = transactionCount
	}

	// Include error details for failure cases
	if status == "failed" && errorMsg != "" {
		payload["error"] = errorMsg
	}

	return NewWebhook{
		Event:   "bulk_transaction." + status,
		Payload: payload,
	}
}

// handleAsyncBulkTransactionFailure handles failures in asynchronous processing
// and builds a detailed error message including rollback status
func (l *Blnk) handleAsyncBulkTransactionFailure(ctx context.Context, err error, batchID string, isAtomic bool, isInflight bool, queuedAtomic bool) {
	logrus.WithError(err).WithField("batch_id", batchID).Error("async bulk transaction error")

	if isAtomic && queuedAtomic {
		// Enqueue failure and worker rejection share the same report marker.
		// Remaining queued items retry incomplete rollback without reporting
		// the failure a second time after this handler has finished it.
		if rollbackErr := l.withFailedQueuedAtomicBatch(ctx, batchID, 0, func(ctx context.Context) error {
			return l.failQueuedAtomicBatch(ctx, err, batchID, isInflight)
		}); rollbackErr != nil {
			logrus.WithError(rollbackErr).WithField("batch_id", batchID).Error("failed to roll back async atomic batch")
		}
		return
	}

	var errorMessage string

	if isAtomic {
		count, rollbackErr := l.rollbackFailedBulkRequest(ctx, batchID, 0, isInflight, queuedAtomic)
		errorMessage = batchFailureMessage(err, isInflight, count, rollbackErr)
	} else {
		// If not atomic, just include the original error and note about no rollback
		errorMessage = fmt.Sprintf("%s. Previous transactions were not rolled back.", err.Error())
	}

	// Send webhook with the complete error message including rollback status
	l.sendBulkTransactionWebhook(batchID, "failed", errorMessage, 0) // 0 count for failed batch
}

// ErrAtomicBatchFailed is the rejection reason of a queued item whose atomic
// batch had already failed when the worker reached it.
var ErrAtomicBatchFailed = errors.New("another transaction in this atomic batch was rejected")

// atomicBatchMarkTTL is how long the marks of a failed queued atomic batch
// are kept. It has to outlast the batch's items still waiting in the queue,
// retries included.
const atomicBatchMarkTTL = 7 * 24 * time.Hour

func atomicBatchLockKey(batchID string) string     { return "atomic-batch:" + batchID }
func atomicBatchFailedKey(batchID string) string   { return "atomic-batch-failed:" + batchID }
func atomicBatchReportedKey(batchID string) string { return "atomic-batch-reported:" + batchID }
func atomicBatchProgressKey(batchID string) string { return "atomic-batch-progress:" + batchID }
func atomicBatchPendingKey(batchID string) string  { return "atomic-batch-pending:" + batchID }

// queuedAtomicBatchID returns the batch id of txn when it is a queued item of
// an atomic bulk request. A refund of such an item copies its metadata, but
// the rollback applies its refunds directly, and a queued refund gets its own
// QUEUED_PARENT_TRANSACTION, so a refund is not taken for a batch item.
func queuedAtomicBatchID(txn *model.Transaction) (string, bool) {
	if !txn.Atomic || txn.MetaData == nil {
		return "", false
	}
	batchID, _ := txn.MetaData["QUEUED_PARENT_TRANSACTION"].(string)
	if !strings.HasPrefix(batchID, "bulk_") {
		return "", false
	}
	return batchID, true
}

// WithQueuedAtomicBatch runs process for a queued item of an atomic bulk
// request while holding the batch lock, and tells it whether the batch has
// already failed. The items of one batch are thus applied one at a time: when
// one is rejected, the rollback sees every item applied before it, and no item
// is applied after it. When the item has landed, it reports the batch if that
// was the last item an async request was waiting for. Any other transaction
// runs process directly.
func (l *Blnk) WithQueuedAtomicBatch(ctx context.Context, txn *model.Transaction, process func(batchFailed bool) error) error {
	batchID, ok := queuedAtomicBatchID(txn)
	if !ok {
		return process(false)
	}

	locker := redlock.NewLocker(l.redis, atomicBatchLockKey(batchID), model.GenerateUUIDWithSuffix("loc"))
	lockCfg := l.Config().Transaction
	var err error
	if lockCfg.LockWaitTimeout > 0 {
		err = locker.WaitLock(ctx, lockCfg.LockDuration, lockCfg.LockWaitTimeout)
	} else {
		err = locker.Lock(ctx, lockCfg.LockDuration)
	}
	if err != nil {
		return fmt.Errorf("failed to acquire lock for atomic batch %s: %w", batchID, err)
	}
	defer l.releaseSingleLock(ctx, locker)

	failed, err := l.redis.Exists(ctx, atomicBatchFailedKey(batchID)).Result()
	if err != nil {
		return fmt.Errorf("failed to check atomic batch %s: %w", batchID, err)
	}
	if failed == 0 {
		rejected, err := l.datasource.BatchHasRejectedTransaction(ctx, batchID)
		if err != nil {
			return err
		}
		if rejected {
			if err := l.markQueuedAtomicBatchFailed(ctx, batchID); err != nil {
				return err
			}
			failed = 1
		}
	}
	if err := process(failed > 0); err != nil || failed > 0 {
		return err
	}
	return l.reportLandedQueuedAtomicBatch(ctx, batchID, txn)
}

// trackQueuedAtomicBatch records the size of an async atomic batch before its
// items are queued. The worker reports such a batch itself, once all of its
// items have landed.
func (l *Blnk) trackQueuedAtomicBatch(ctx context.Context, batchID string, size int) error {
	key := atomicBatchProgressKey(batchID)
	pipe := l.redis.TxPipeline()
	pipe.HSet(ctx, key, "size", size)
	pipe.Expire(ctx, key, atomicBatchMarkTTL)
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("failed to track atomic batch %s: %w", batchID, err)
	}
	return nil
}

// registerQueuedAtomicBatchItem records the tasks an item of a tracked batch
// is about to enqueue: the item itself, or one per split leg. It runs before
// they are enqueued, so no task lands before the batch knows of it, and it
// adds the tasks before it counts the item as queued.
func (l *Blnk) registerQueuedAtomicBatchItem(ctx context.Context, item *model.Transaction, tasks []*model.Transaction) error {
	batchID, ok := queuedAtomicBatchID(item)
	if !ok {
		return nil
	}
	progressKey := atomicBatchProgressKey(batchID)
	tracked, err := l.redis.Exists(ctx, progressKey).Result()
	if err != nil {
		return fmt.Errorf("failed to check atomic batch %s: %w", batchID, err)
	}
	if tracked == 0 {
		return nil
	}

	if len(tasks) == 0 {
		tasks = []*model.Transaction{item}
	}
	refs := make([]interface{}, len(tasks))
	for i, task := range tasks {
		refs[i] = task.Reference
	}
	pendingKey := atomicBatchPendingKey(batchID)
	pipe := l.redis.TxPipeline()
	pipe.SAdd(ctx, pendingKey, refs...)
	pipe.Expire(ctx, pendingKey, atomicBatchMarkTTL)
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("failed to register item of atomic batch %s: %w", batchID, err)
	}
	if err := l.redis.HIncrBy(ctx, progressKey, "queued", 1).Err(); err != nil {
		return fmt.Errorf("failed to register item of atomic batch %s: %w", batchID, err)
	}
	return nil
}

// reportLandedQueuedAtomicBatch counts txn as landed and, when every item of
// a tracked batch has been queued and every task of it has landed, reports
// the batch with bulk_transaction.applied (or inflight). It reads the queued
// count before the pending tasks, so the tasks of every counted item are in
// the set it reads. An item rejected in process failed the batch instead,
// and the rollback reports that. Both reports take the same mark, so a batch
// gets one of them, once.
func (l *Blnk) reportLandedQueuedAtomicBatch(ctx context.Context, batchID string, txn *model.Transaction) error {
	failed, err := l.redis.Exists(ctx, atomicBatchFailedKey(batchID)).Result()
	if err != nil {
		return fmt.Errorf("failed to check atomic batch %s: %w", batchID, err)
	}
	if failed > 0 {
		return nil
	}

	var progress struct {
		Size   int `redis:"size"`
		Queued int `redis:"queued"`
	}
	if err := l.redis.HMGet(ctx, atomicBatchProgressKey(batchID), "size", "queued").Scan(&progress); err != nil {
		return fmt.Errorf("failed to check atomic batch %s: %w", batchID, err)
	}
	if progress.Size == 0 {
		return nil
	}
	pendingKey := atomicBatchPendingKey(batchID)
	if err := l.redis.SRem(ctx, pendingKey, txn.Reference).Err(); err != nil {
		return fmt.Errorf("failed to update atomic batch %s: %w", batchID, err)
	}
	if progress.Queued < progress.Size {
		return nil
	}
	pending, err := l.redis.SCard(ctx, pendingKey).Result()
	if err != nil {
		return fmt.Errorf("failed to check atomic batch %s: %w", batchID, err)
	}
	if pending > 0 {
		return nil
	}

	status := "applied"
	if txn.Inflight {
		status = "inflight"
	}
	if err := l.enqueueQueuedAtomicBatchReport(ctx, batchID, bulkTransactionWebhook(batchID, status, "", progress.Size)); err != nil {
		return err
	}
	logrus.Infof("Completed async bulk transaction batch %s successfully", batchID)
	return nil
}

// markQueuedAtomicBatchFailed marks a queued atomic batch as failed, so the
// worker rejects its remaining items instead of applying them. Marking a batch
// that is already marked is not an error.
func (l *Blnk) markQueuedAtomicBatchFailed(ctx context.Context, batchID string) error {
	err := l.redis.SetNX(ctx, atomicBatchFailedKey(batchID), time.Now().UTC().Format(time.RFC3339), atomicBatchMarkTTL).Err()
	if err != nil {
		return fmt.Errorf("failed to mark atomic batch %s as failed: %w", batchID, err)
	}
	return nil
}

// failQueuedAtomicBatch rolls back a queued atomic batch that has been marked
// as failed, then reports it with bulk_transaction.failed. Every rejected item
// of the batch runs it until the batch is reported. The rollback skips what is
// already refunded or voided, so an item that runs it after an incomplete
// rollback (a retry, or the next item of the batch) finishes it. A rollback
// error is returned, so the worker retries the item. The webhook goes out once
// per batch, after the rollback is complete.
func (l *Blnk) failQueuedAtomicBatch(ctx context.Context, err error, batchID string, isInflight bool) error {
	// A batch is reported only once its rollback is complete, and no item is
	// applied after the batch is marked, so a reported batch has nothing left
	// to roll back.
	reportedKey := atomicBatchReportedKey(batchID)
	reported, existsErr := l.redis.Exists(ctx, reportedKey).Result()
	if existsErr != nil {
		return fmt.Errorf("failed to check atomic batch %s: %w", batchID, existsErr)
	}
	if reported > 0 {
		return nil
	}

	count, rollbackErr := l.rollBackQueuedAtomicBatch(ctx, batchID, isInflight)
	action := "refunded"
	if isInflight {
		action = "voided"
	}
	l.logRollbackResult(batchID, action, rollbackErr)
	if rollbackErr != nil {
		return fmt.Errorf("failed to roll back atomic batch %s: %w", batchID, rollbackErr)
	}

	logrus.WithError(err).WithField("batch_id", batchID).Error("queued atomic bulk transaction rejected")
	webhook := bulkTransactionWebhook(batchID, "failed", batchFailureMessage(err, isInflight, count, nil), 0)
	return l.enqueueQueuedAtomicBatchReport(ctx, batchID, webhook)
}

// enqueueQueuedAtomicBatchReport marks reporting complete only after the webhook
// task exists. Its retained task ID makes a retry safe when the subsequent Redis
// marker write fails, even if the webhook has already been delivered.
func (l *Blnk) enqueueQueuedAtomicBatchReport(ctx context.Context, batchID string, webhook NewWebhook) error {
	reportedKey := atomicBatchReportedKey(batchID)
	reported, err := l.redis.Exists(ctx, reportedKey).Result()
	if err != nil {
		return fmt.Errorf("failed to check atomic batch %s report: %w", batchID, err)
	}
	if reported > 0 {
		return nil
	}
	conf := l.Config()
	if conf.Notification.Webhook.Url != "" {
		payload, err := json.Marshal(webhook)
		if err != nil {
			return fmt.Errorf("failed to encode atomic batch %s report: %w", batchID, err)
		}
		task := asynq.NewTask(conf.Queue.WebhookQueue, payload,
			asynq.Queue(conf.Queue.WebhookQueue),
			asynq.TaskID("atomic-batch-report:"+batchID+":"+webhook.Event),
			asynq.Retention(atomicBatchMarkTTL))
		if _, err := l.asynqClient.EnqueueContext(ctx, task); err != nil && !errors.Is(err, asynq.ErrTaskIDConflict) {
			return fmt.Errorf("failed to report atomic batch %s: %w", batchID, err)
		}
	}
	if err := l.redis.SetNX(ctx, reportedKey, time.Now().UTC().Format(time.RFC3339), atomicBatchMarkTTL).Err(); err != nil {
		return fmt.Errorf("failed to mark atomic batch %s as reported: %w", batchID, err)
	}
	return nil
}

// rollBackQueuedAtomicBatch reverses what a queued atomic batch has applied
// and returns how many of its transactions are reversed. Refunds and voids are
// applied here rather than queued, so the balances are back when it returns.
// It can run more than once: what an earlier pass reversed is counted, not
// reversed again.
func (l *Blnk) rollBackQueuedAtomicBatch(ctx context.Context, batchID string, isInflight bool) (int, error) {
	if !isInflight {
		return l.refundBatchTransactions(ctx, batchID)
	}

	// Roll back only booked holds. Pending siblings are included in the
	// parent lookup too; the failed batch's worker will reject those later.
	legs, err := l.collectInflightLegs(ctx, batchID)
	if err != nil {
		return 0, err
	}
	var booked []*model.Transaction
	for _, leg := range legs {
		if leg.Status == StatusInflight {
			booked = append(booked, leg)
		}
	}
	// Filter before paginating so an all-queued page cannot hide booked
	// siblings on a later page.
	inflightOnly := func(ctx context.Context, parentID string, batchSize int, offset int64) ([]*model.Transaction, error) {
		if offset >= int64(len(booked)) {
			return nil, nil
		}
		end := offset + int64(batchSize)
		if end > int64(len(booked)) {
			end = int64(len(booked))
		}
		return booked[offset:end], nil
	}
	// A voided item keeps its INFLIGHT row, so a later pass finds it again.
	// The void reference is derived from the batch id, so voiding it again
	// returns the earlier void instead of failing.
	voided, err := l.ProcessTransactionInBatches(ctx, batchID, big.NewInt(0), 1, false, inflightOnly, l.InflightWorker(InflightActionVoid, batchID))
	return len(voided), err
}

// CreateBulkTransactions handles the creation of multiple transactions in a batch.
// If atomic is true: Any failure will cause all transactions to be rolled back (or voided if inflight).
// If atomic is false: Failures will stop processing but previous transactions remain unaffected.
// If run_async is true: Processing happens in background with webhook notifications.
func (l *Blnk) CreateBulkTransactions(ctx context.Context, req *model.BulkTransactionRequest) (*model.BulkTransactionResult, error) {
	// Generate batch ID (parent transaction ID)
	return l.createBulkTransactions(ctx, req, model.GenerateUUIDWithSuffix("bulk"), nil)
}

// createBulkTransactions runs a batch under batchID. onFailure, when set, is
// called once if the batch fails, including a failure in the background run
// of an async batch.
func (l *Blnk) createBulkTransactions(ctx context.Context, req *model.BulkTransactionRequest, batchID string, onFailure func()) (*model.BulkTransactionResult, error) {
	ctx, span := tracer.Start(ctx, "Blnk.CreateBulkTransactions")
	defer span.End()

	failed := func() {
		if onFailure != nil {
			onFailure()
		}
	}

	span.SetAttributes(attribute.String("batch.id", batchID))

	if req.Atomic && !req.SkipQueue {
		for _, txn := range req.Transactions {
			txn.Atomic = true
		}
	}

	// An atomic batch is all or nothing, so refuse it up front when any item
	// names a balance in a different currency, before anything is queued.
	if req.Atomic {
		if err := l.validateTransactionCurrencies(ctx, req.Transactions...); err != nil {
			span.RecordError(err)
			failed()
			return nil, err
		}
	}

	// Check if this should be run asynchronously
	if req.RunAsync {
		if !asyncBulkSemaphore.TryAcquire(1) {
			failed()
			return nil, apierror.NewAPIError(
				apierror.ErrRateLimited,
				"too many async bulk operations in progress, try again later",
				nil,
			)
		}

		// processBulkTransactions mutates each transaction (status, metadata,
		// parent); clone them so the background goroutine never races the caller
		// still holding the request's transactions.
		asyncTxns := cloneTransactions(req.Transactions)
		atomic, inflight, skipQueue := req.Atomic, req.Inflight, req.SkipQueue

		// Start processing in background
		go func() {
			defer asyncBulkSemaphore.Release(1)

			// Create a background context with timeout
			bgCtx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
			defer cancel()

			logrus.Infof("Starting async bulk transaction batch %s with %d transactions (atomic: %v, inflight: %v)",
				batchID, len(asyncTxns), atomic, inflight)

			// The items of a queued atomic batch are still queued when this
			// returns; the worker reports the batch once they have landed.
			queuedAtomic := atomic && !skipQueue
			if queuedAtomic {
				if err := l.trackQueuedAtomicBatch(bgCtx, batchID, len(asyncTxns)); err != nil {
					l.handleAsyncBulkTransactionFailure(bgCtx, err, batchID, atomic, inflight, queuedAtomic)
					failed()
					return
				}
			}

			// Process transactions in batch
			pending, err := l.processBulkTransactions(bgCtx, asyncTxns, batchID, inflight, skipQueue)

			if err != nil {
				// Handle failure (rollback if atomic, send webhook). The items
				// saved before the failure are enqueued only after the batch is
				// marked failed, so the worker rejects them.
				l.handleAsyncBulkTransactionFailure(bgCtx, err, batchID, atomic, inflight, queuedAtomic)
				l.enqueueQueuedAtomicBatch(bgCtx, pending)
				failed()
			} else if queuedAtomic {
				logrus.Infof("Queued async bulk transaction batch %s", batchID)
			} else {
				// Send webhook notification for success
				status := "inflight"
				if !inflight {
					status = "applied"
				}
				l.sendBulkTransactionWebhook(batchID, status, "", len(asyncTxns))
				logrus.Infof("Completed async bulk transaction batch %s successfully", batchID)
			}
		}()

		// Return immediate response indicating async processing started
		return &model.BulkTransactionResult{
			BatchID: batchID,
			Status:  "processing", // Indicate that it's running in the background
		}, nil
	}

	// Synchronous processing
	logrus.Infof("Starting sync bulk transaction batch %s with %d transactions (atomic: %v, inflight: %v)",
		batchID, len(req.Transactions), req.Atomic, req.Inflight)

	// Process transactions in batch
	if pending, err := l.processBulkTransactions(ctx, req.Transactions, batchID, req.Inflight, req.SkipQueue); err != nil {
		span.RecordError(err)
		logrus.WithError(err).WithField("batch_id", batchID).Error("sync bulk transaction error")

		var responseError string
		if req.Atomic {
			count, rollbackErr := l.rollbackFailedBulkRequest(ctx, batchID, len(req.Transactions), req.Inflight, !req.SkipQueue)
			responseError = batchFailureMessage(err, req.Inflight, count, rollbackErr)
			// The batch is marked failed now, so the worker rejects the items
			// saved before the failure instead of applying them.
			l.enqueueQueuedAtomicBatch(ctx, pending)
		} else {
			responseError = fmt.Sprintf("%s. Previous transactions were not rolled back.", err.Error())
		}

		failed()

		// Return error result for synchronous failure. The returned error
		// carries the same text as result.Error but keeps the failing item's
		// error chain underneath, so the caller can still recover the typed
		// error the item actually raised (errors.As / errors.Is) rather than
		// having to pattern-match the assembled sentence.
		return &model.BulkTransactionResult{
			BatchID: batchID,
			Status:  "failed",
			Error:   responseError,
		}, &BulkTransactionError{Message: responseError, cause: err}
	}

	// Synchronous success
	status := "inflight"
	if !req.Inflight {
		status = "applied"
	}

	logrus.Infof("Completed sync bulk transaction batch %s successfully", batchID)
	return &model.BulkTransactionResult{
		BatchID:          batchID,
		Status:           status,
		TransactionCount: len(req.Transactions),
	}, nil
}
