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

	"github.com/blnkfinance/blnk/database"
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

// runBulk runs a bulk request. The items of an atomic request apply together,
// or are saved and queued together, so when it fails nothing is left behind.
// Any other request handles its items one by one.
func (l *Blnk) runBulk(ctx context.Context, transactions []*model.Transaction, batchID string, atomic, inflight, skipQueue bool) error {
	switch {
	case !atomic:
		return l.processBulkTransactions(ctx, transactions, batchID, inflight, skipQueue)
	case skipQueue:
		return l.applyAtomicBulk(ctx, transactions, batchID, inflight)
	default:
		return l.queueAtomicBulk(ctx, transactions, batchID, inflight)
	}
}

// processBulkTransactions applies or queues the items of a bulk request in the
// order sent, and stops at the first one that fails.
func (l *Blnk) processBulkTransactions(ctx context.Context, transactions []*model.Transaction, batchID string, inflight bool, skipQueue bool) error {
	for i, txn := range transactions {
		setBulkItemProperties(txn, i, batchID, inflight, skipQueue)
		if _, err := l.QueueTransaction(ctx, txn); err != nil {
			return bulkItemError(i, txn, err)
		}
	}
	return nil
}

func setBulkItemProperties(txn *model.Transaction, index int, batchID string, inflight, skipQueue bool) {
	txn.Inflight = inflight
	txn.SkipQueue = skipQueue
	txn.ParentTransaction = batchID
	if txn.MetaData == nil {
		txn.MetaData = make(map[string]interface{})
	}
	txn.MetaData["sequence"] = index + 1
	// Splitting replaces the direct parent with the split ID. Retain
	// the owning batch on every leg for replay and compensation.
	if len(txn.Sources) != 0 || len(txn.Destinations) != 0 {
		txn.MetaData["QUEUED_PARENT_TRANSACTION"] = batchID
	}
}

// bulkItemError names the item that stopped a bulk request. The index is
// 0-based to match the position reported by the request validation errors for
// the same batch ("transactions[0]", and the "index" field of
// error_detail.details), so a client pointing at the offending item does not
// have to know which layer rejected it.
func bulkItemError(index int, txn *model.Transaction, err error) error {
	return fmt.Errorf("failed to queue transactions[%d] (Reference: %s, Source: %s, Destination: %s, Amount: %.2f): %w",
		index, txn.Reference, txn.Source, txn.Destination, txn.Amount, err)
}

// bulkLegs are the legs of every item of an atomic bulk request, in the order
// sent. legs[i] belongs to items[item[i]].
type bulkLegs struct {
	items []*model.Transaction
	legs  []*model.Transaction
	item  []int
}

func (l *Blnk) prepareBulkLegs(ctx context.Context, items []*model.Transaction, batchID string, inflight, skipQueue bool) (*bulkLegs, error) {
	bulk := &bulkLegs{items: items}
	for i, txn := range items {
		setBulkItemProperties(txn, i, batchID, inflight, skipQueue)
		legs, err := l.prepareTransaction(ctx, txn)
		if err != nil {
			return nil, bulkItemError(i, txn, err)
		}
		if len(legs) == 0 {
			legs = []*model.Transaction{txn}
		} else if !skipQueue {
			updateSplitTransactions(legs, txn.TransactionID, txn.Reference)
		}
		for _, leg := range legs {
			bulk.legs, bulk.item = append(bulk.legs, leg), append(bulk.item, i)
		}
	}
	return bulk, nil
}

// failure names the item whose leg stopped the request, if one did.
func (b *bulkLegs) failure(action string, err error) error {
	if leg, ok := failedLeg(err); ok {
		return bulkItemError(b.item[leg], b.items[b.item[leg]], err)
	}
	return fmt.Errorf("failed to %s atomic batch: %w", action, err)
}

// applyAtomicBulk applies every item of a skip_queue atomic bulk request as
// one posting.
func (l *Blnk) applyAtomicBulk(ctx context.Context, transactions []*model.Transaction, batchID string, inflight bool) error {
	bulk, err := l.prepareBulkLegs(ctx, transactions, batchID, inflight, true)
	if err != nil || len(bulk.legs) == 0 {
		return err
	}
	if _, err := l.applyPosting(ctx, posting{legs: bulk.legs}); err != nil {
		return bulk.failure("apply", err)
	}
	for _, txn := range transactions {
		txn.Status = directStatus(txn)
		l.enqueueInflightTimers(ctx, txn)
	}
	return nil
}

// queueAtomicBulk saves every item of a queued atomic bulk request in one
// write, then enqueues them as one task. Queue recovery can therefore trust
// that the items it finds are the whole batch: a request that dies before the
// write leaves none, and one that dies after it leaves all of them.
func (l *Blnk) queueAtomicBulk(ctx context.Context, transactions []*model.Transaction, batchID string, inflight bool) error {
	if err := l.queue.assertEnqueueAllowed(ctx); err != nil {
		return err
	}
	bulk, err := l.prepareBulkLegs(ctx, transactions, batchID, inflight, false)
	if err != nil || len(bulk.legs) == 0 {
		return err
	}
	for _, leg := range bulk.legs {
		leg.MetaData["QUEUED_PARENT_TRANSACTION"] = batchID
	}
	var tasks []*model.Transaction
	err = l.withQueuedSaveSlot(ctx, func(ctx context.Context) (err error) {
		tasks, err = l.saveQueuedLegs(ctx, bulk.legs, false)
		return err
	})
	if err != nil {
		return bulk.failure("queue", err)
	}

	// The items are saved: a client disconnect must not stop their tasks.
	ctx = context.WithoutCancel(ctx)
	if err := l.registerQueuedAtomicBatch(ctx, batchID, len(transactions), tasks); err != nil {
		logrus.WithError(err).WithField("batch_id", batchID).Error("failed to register queued atomic batch")
	}
	// A scheduled item runs later than the others, as a task of its own.
	batch := &QueuedAtomicBatch{BatchID: batchID}
	for i, task := range tasks {
		if transactions[bulk.item[i]].ScheduledFor.IsZero() {
			batch.Transactions = append(batch.Transactions, task)
		} else {
			l.enqueueSaved(ctx, []*model.Transaction{task})
		}
	}
	if len(batch.Transactions) > 0 {
		if err := l.queue.EnqueueQueuedAtomicBatch(ctx, batch); err != nil {
			logrus.WithError(err).WithField("batch_id", batchID).
				Warn("atomic batch saved as QUEUED but not enqueued; queue recovery will pick it up")
		}
	}
	for _, txn := range transactions {
		l.enqueueInflightTimers(ctx, txn)
	}
	return nil
}

// ProcessQueuedAtomicBatch applies the items of a queued atomic bulk request
// together, under the batch lock, so no reader sees part of the batch. An item
// recorded by an earlier attempt, or by a worker that still applied items one
// by one, is not applied again.
//
// refuse decides what a failed posting means for the item that stopped it: it
// returns an error to have the whole batch tried again, or rejects the item and
// returns nil. Every other item is then passed to it with ErrAtomicBatchFailed,
// as is every item of a batch that had already failed.
func (l *Blnk) ProcessQueuedAtomicBatch(ctx context.Context, batchID string, transactions []*model.Transaction, refuse func(txn *model.Transaction, err error) error) error {
	return l.withQueuedAtomicBatch(ctx, batchID, transactions, func(batchFailed bool) error {
		var refused *model.Transaction
		if !batchFailed {
			var err error
			if refused, err = l.recordQueuedAtomicBatch(ctx, transactions); err == nil {
				return nil
			}
			if errors.Is(err, database.ErrPostingOutcomeUnknown) {
				return err
			}
			if IsDuplicateReferenceError(err) {
				outcome, resErr := l.finishQueuedReference(ctx, refused, "queued execution reference belongs to another transaction")
				if resErr != nil {
					return resErr
				}
				if outcome.Status != StatusRejected {
					return err
				}
			} else if err := refuse(refused, err); err != nil {
				return err
			}
		}
		for _, txn := range transactions {
			if txn == refused {
				continue
			}
			if err := refuse(txn, ErrAtomicBatchFailed); err != nil {
				return err
			}
		}
		return nil
	})
}

// recordQueuedAtomicBatch applies the items that are not recorded yet as one
// posting. On error nothing was applied, and it returns the item to blame.
func (l *Blnk) recordQueuedAtomicBatch(ctx context.Context, transactions []*model.Transaction) (*model.Transaction, error) {
	_, recorded, err := l.existingReferences(ctx, transactions)
	if err != nil {
		return transactions[0], err
	}
	var legs []*model.Transaction
	for _, txn := range transactions {
		if _, ok := recorded[txn.Reference]; !ok {
			legs = append(legs, txn)
			continue
		}
		byRef, err := l.datasource.GetTransactionByRef(ctx, txn.Reference)
		if err != nil {
			return txn, err
		}
		prior, err := l.datasource.GetTransaction(ctx, byRef.TransactionID)
		if err != nil {
			return txn, err
		}
		if prior != nil && prior.ParentTransaction == txn.ParentTransaction && sameQueuedMovement(prior, txn) && isQueuedExecutionOutcome(prior, txn) {
			if prior.Status == StatusRejected {
				return txn, ErrAtomicBatchFailed
			}
			continue
		}
		return txn, fmt.Errorf("reference %s has already been used", txn.Reference)
	}
	if len(legs) == 0 {
		return nil, nil
	}
	if _, err := l.applyPosting(ctx, posting{legs: legs, queued: true}); err != nil {
		leg, _ := failedLeg(err)
		return legs[leg], err
	}
	return nil, nil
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
		_, err := l.RefundTransactionWithOptions(ctx, txn.TransactionID, RefundOptions{SkipQueue: true, keepEffectiveDate: true})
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
func batchFailureMessage(err error, isInflight bool, count int) string {
	action, kind, nothing := "refunded", "applied", "Nothing from this batch had been applied, so nothing was refunded"
	if isInflight {
		action, kind, nothing = "voided", "inflight", "Nothing from this batch was inflight yet, so nothing was voided"
	}
	switch {
	case errors.Is(err, database.ErrPostingOutcomeUnknown):
		return fmt.Sprintf("%s. It is not known whether the batch was recorded, whole or not at all; look its references up before sending it again.", err.Error())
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

// bulkRequestFailureMessage says why a bulk request failed and what it left
// behind: nothing when it is atomic, the items before the failed one otherwise.
func bulkRequestFailureMessage(err error, atomic, inflight bool) string {
	if atomic {
		return batchFailureMessage(err, inflight, 0)
	}
	return fmt.Sprintf("%s. Previous transactions were not rolled back.", err.Error())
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

// queuedAtomicSplitID returns the id of the atomic split when txn is the queue
// copy of one of its legs. A single payment is no split: its queue copy has the
// payment itself as parent.
func queuedAtomicSplitID(txn *model.Transaction) (string, bool) {
	if !txn.Atomic || txn.MetaData == nil {
		return "", false
	}
	splitID, _ := txn.MetaData["QUEUED_PARENT_TRANSACTION"].(string)
	return splitID, splitID != "" && splitID != txn.ParentTransaction
}

// queuedAtomicBatchOrSplitID returns the batch or split id when txn is a queued
// item of an atomic bulk request or a leg of an atomic split.
func queuedAtomicBatchOrSplitID(txn *model.Transaction) (string, bool) {
	if batchID, ok := queuedAtomicBatchID(txn); ok {
		return batchID, true
	}
	return queuedAtomicSplitID(txn)
}

// WithQueuedAtomicBatch runs process for one queued item of an atomic bulk
// request or split while holding the batch lock, and tells it whether the batch
// has already failed: a leg of a split, a scheduled item, or one queued by a
// version that enqueued items separately. When one is rejected, the rollback
// thus sees every item applied before it, and no item is applied after it. Any
// other transaction runs process directly.
func (l *Blnk) WithQueuedAtomicBatch(ctx context.Context, txn *model.Transaction, process func(batchFailed bool) error) error {
	batchID, ok := queuedAtomicBatchOrSplitID(txn)
	if !ok {
		return process(false)
	}
	return l.withQueuedAtomicBatch(ctx, batchID, []*model.Transaction{txn}, process)
}

// withQueuedAtomicBatch runs process for some items of a queued atomic batch
// under the batch lock. Once they have landed, it reports the batch if they
// were the last ones an async request was waiting for.
func (l *Blnk) withQueuedAtomicBatch(ctx context.Context, batchID string, items []*model.Transaction, process func(batchFailed bool) error) error {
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

	failed, err := l.queuedAtomicBatchFailed(ctx, batchID)
	if err != nil {
		return err
	}
	if err := process(failed); err != nil || failed {
		return err
	}
	return l.reportLandedQueuedAtomicBatch(ctx, batchID, items)
}

// queuedAtomicBatchFailed reports whether a queued atomic batch has failed. The
// Redis mark may be lost, so a rejected item in Postgres counts too, and
// restores the mark.
func (l *Blnk) queuedAtomicBatchFailed(ctx context.Context, batchID string) (bool, error) {
	marked, err := l.redis.Exists(ctx, atomicBatchFailedKey(batchID)).Result()
	if err != nil {
		return false, fmt.Errorf("failed to check atomic batch %s: %w", batchID, err)
	}
	if marked > 0 {
		return true, nil
	}
	rejected, err := l.datasource.BatchHasRejectedTransaction(ctx, batchID)
	if err != nil || !rejected {
		return false, err
	}
	return true, l.markQueuedAtomicBatchFailed(ctx, batchID)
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

// registerQueuedAtomicBatch records the tasks of a tracked batch: one per item,
// or one per split leg. It runs before they are enqueued, so no task lands
// before the batch knows of it, and it adds the tasks before it counts the
// items as queued.
func (l *Blnk) registerQueuedAtomicBatch(ctx context.Context, batchID string, items int, tasks []*model.Transaction) error {
	progressKey := atomicBatchProgressKey(batchID)
	tracked, err := l.redis.Exists(ctx, progressKey).Result()
	if err != nil {
		return fmt.Errorf("failed to check atomic batch %s: %w", batchID, err)
	}
	if tracked == 0 {
		return nil
	}

	pendingKey := atomicBatchPendingKey(batchID)
	pipe := l.redis.TxPipeline()
	pipe.SAdd(ctx, pendingKey, transactionReferences(tasks)...)
	pipe.Expire(ctx, pendingKey, atomicBatchMarkTTL)
	pipe.HIncrBy(ctx, progressKey, "queued", int64(items))
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("failed to register atomic batch %s: %w", batchID, err)
	}
	return nil
}

func transactionReferences(txns []*model.Transaction) []interface{} {
	refs := make([]interface{}, len(txns))
	for i, txn := range txns {
		refs[i] = txn.Reference
	}
	return refs
}

// reportLandedQueuedAtomicBatch counts items as landed and, when every item of
// a tracked batch has been queued and every task of it has landed, reports
// the batch with bulk_transaction.applied (or inflight). It reads the queued
// count before the pending tasks, so the tasks of every counted item are in
// the set it reads. An item rejected in process failed the batch instead,
// and the rollback reports that. Both reports take the same mark, so a batch
// gets one of them, once.
func (l *Blnk) reportLandedQueuedAtomicBatch(ctx context.Context, batchID string, items []*model.Transaction) error {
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
	if err := l.redis.SRem(ctx, pendingKey, transactionReferences(items)...).Err(); err != nil {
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
	if items[0].Inflight {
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
	webhook := bulkTransactionWebhook(batchID, "failed", batchFailureMessage(err, isInflight, count), 0)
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
	// names a balance in a different currency or precision, before anything is queued.
	if req.Atomic {
		if err := l.validateTransactionUnits(ctx, req.Transactions...); err != nil {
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
			var err error
			if queuedAtomic {
				err = l.trackQueuedAtomicBatch(bgCtx, batchID, len(asyncTxns))
			}
			if err == nil {
				err = l.runBulk(bgCtx, asyncTxns, batchID, atomic, inflight, skipQueue)
			}
			if err != nil {
				logrus.WithError(err).WithField("batch_id", batchID).Error("async bulk transaction error")
				l.sendBulkTransactionWebhook(batchID, "failed", bulkRequestFailureMessage(err, atomic, inflight), 0)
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
	if err := l.runBulk(ctx, req.Transactions, batchID, req.Atomic, req.Inflight, req.SkipQueue); err != nil {
		span.RecordError(err)
		logrus.WithError(err).WithField("batch_id", batchID).Error("sync bulk transaction error")

		responseError := bulkRequestFailureMessage(err, req.Atomic, req.Inflight)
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
