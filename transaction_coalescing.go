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
	"errors"
	"fmt"

	"github.com/blnkfinance/blnk/internal/metrics"
	"github.com/blnkfinance/blnk/model"
	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel/attribute"
	otelmetric "go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// errQueuedBatchLeaderApplied reports that another batch applied the leader while this one
// was waiting for the balance-set lock.
var errQueuedBatchLeaderApplied = errors.New("queued batch leader already applied")

func (l *Blnk) TryRecordQueuedTransactionBatch(ctx context.Context, transaction *model.Transaction) (handled bool, err error) {
	outcome, err := l.tryRecordQueuedTransactionBatch(ctx, transaction, false)
	return outcome != nil, err
}

func (l *Blnk) TryRecordQueuedTransactionBatchForHotLane(ctx context.Context, transaction *model.Transaction) (handled bool, err error) {
	outcome, err := l.tryRecordQueuedTransactionBatch(ctx, transaction, true)
	return outcome != nil, err
}

// tryRecordQueuedTransactionBatch builds and persists a coalesced queued batch when it is
// safe and useful. A nil outcome and nil error allow a single-transaction attempt.
func (l *Blnk) tryRecordQueuedTransactionBatch(ctx context.Context, transaction *model.Transaction, force bool) (*model.Transaction, error) {
	ctx, span := tracer.Start(ctx, "TryRecordQueuedTransactionBatch")
	defer span.End()

	if eligible, reason := l.canCoalesceQueuedTransaction(transaction); !eligible {
		logrus.WithFields(logrus.Fields{
			"transaction_id": transaction.TransactionID,
			"parent":         transaction.ParentTransaction,
			"source":         transaction.Source,
			"destination":    transaction.Destination,
			"currency":       transaction.Currency,
			"reason":         reason,
		}).Info("Skipping queued transaction coalescing")
		return nil, nil
	}

	batchSize := l.queuedCoalescingBatchSize(force)
	if batchSize < 2 {
		return nil, nil
	}

	// A batch in this worker process may already contain this transaction. Wait for it to
	// finish instead of building a competing batch around the same rows; if it committed the
	// transaction, the task is done without a database round trip.
	if l.queuedBatches.appliedAfterWait(ctx, transaction.ParentTransaction) {
		logrus.WithFields(logrus.Fields{
			"transaction_id": transaction.TransactionID,
			"parent":         transaction.ParentTransaction,
			"applied_by":     "local_batch",
		}).Info("Queued transaction already applied; skipping coalescing")
		metrics.TransactionBatchTotal.Add(ctx, 1,
			otelmetric.WithAttributes(attribute.String("result", "skipped")),
		)
		// The local batch committed this payment's own execution, so there is
		// nothing to verify against the database.
		return transaction, nil
	}

	// An earlier batch may already have executed this transaction as one of its siblings, while
	// its own queue task was still pending. Verify and return its durable result, including an
	// alternate rejection after a reference collision, rather than building, locking and
	// validating a batch around it that is bound to fail open. The same round trip tells
	// whether any sibling exists at all, so a transaction with nothing to coalesce with skips
	// the three sibling lookups.
	applied, hasCandidates, err := l.datasource.GetQueuedCoalescingState(ctx,
		transaction.ParentTransaction, transaction.Source, transaction.Destination, transaction.Currency, transaction.CreatedAt)
	if err != nil {
		span.RecordError(err)
		logrus.WithError(err).WithFields(logrus.Fields{
			"transaction_id": transaction.TransactionID,
			"parent":         transaction.ParentTransaction,
			"reason":         "applied_check_failed",
		}).Warn("Skipping transaction coalescing")
		return nil, nil
	}
	if applied {
		return l.replayCoalescedLeader(ctx, transaction)
	}
	if !hasCandidates {
		metrics.TransactionBatchTotal.Add(ctx, 1,
			otelmetric.WithAttributes(attribute.String("result", "skipped")),
		)
		return nil, nil
	}

	batch, scope, err := l.buildQueuedCoalescingBatch(ctx, transaction, batchSize)
	if err != nil {
		span.RecordError(err)
		logrus.WithError(err).WithFields(logrus.Fields{
			"transaction_id": transaction.TransactionID,
			"parent":         transaction.ParentTransaction,
			"source":         transaction.Source,
			"destination":    transaction.Destination,
			"currency":       transaction.Currency,
			"scope":          scope,
			"reason":         "queued_sibling_lookup_failed",
		}).Warn("Skipping transaction coalescing")
		return nil, nil
	}

	if len(batch) < 2 {
		metrics.TransactionBatchTotal.Add(ctx, 1,
			otelmetric.WithAttributes(attribute.String("result", "skipped")),
		)
		return nil, nil
	}

	claim := l.queuedBatches.claim(queuedBatchParentIDs(batch))
	defer claim.done(nil)

	if err := l.persistQueuedTransactionBatch(ctx, batch, claim); err != nil {
		if errors.Is(err, errQueuedBatchLeaderApplied) {
			return l.replayCoalescedLeader(ctx, transaction)
		}
		span.RecordError(err)
		logrus.WithError(err).WithFields(logrus.Fields{
			"transaction_id": transaction.TransactionID,
			"parent":         transaction.ParentTransaction,
			"source":         transaction.Source,
			"destination":    transaction.Destination,
			"currency":       transaction.Currency,
			"scope":          scope,
			"batch_size":     len(batch),
			"reason":         "batch_processing_failed_open",
		}).Warn("transaction coalescing failed open; switching leader to per-transaction processing")
		metrics.TransactionBatchTotal.Add(ctx, 1,
			otelmetric.WithAttributes(attribute.String("result", "failure")),
		)
		return nil, nil
	}

	logrus.WithFields(logrus.Fields{
		"scope":      scope,
		"batch_size": len(batch),
	}).Info("Transactions processed successfully")

	span.AddEvent("Queued transaction batch processed", trace.WithAttributes(
		attribute.Int("batch.size", len(batch)),
		attribute.String("batch.scope", string(scope)),
		attribute.String("source.balance_id", transaction.Source),
		attribute.String("destination.balance_id", transaction.Destination),
	))

	// Record batch metrics on success.
	metrics.TransactionBatchSize.Record(ctx, int64(len(batch)))
	metrics.TransactionBatchTotal.Add(ctx, 1,
		otelmetric.WithAttributes(attribute.String("result", "success")),
	)

	return transaction, nil
}

func (l *Blnk) replayCoalescedLeader(ctx context.Context, txn *model.Transaction) (*model.Transaction, error) {
	metrics.TransactionBatchTotal.Add(ctx, 1, otelmetric.WithAttributes(attribute.String("result", "skipped")))
	return l.finishQueuedReference(ctx, txn, "queued execution reference belongs to another transaction")
}

// persistQueuedTransactionBatch applies the batch as one posting. The claim is
// released with the committed parents as soon as the batch commits, before post-commit work
// runs, so other tasks for the same rows can acknowledge straight away.
func (l *Blnk) persistQueuedTransactionBatch(ctx context.Context, transactions []*model.Transaction, claim *queuedBatchClaim) error {
	if err := validateQueuedBatchCurrencies(transactions); err != nil {
		return err
	}
	if len(transactions) == 0 {
		return nil
	}

	_, err := l.applyPosting(ctx, posting{
		legs:   transactions,
		queued: true,
		// The batch was built before the lock was taken, so another worker's batch on the
		// same balances may have applied some of its members while this one waited. Any
		// writer of these rows needs this lock, so the check is exact now.
		recheck: l.dropAppliedQueuedBatchMembers,
		committed: func(ctx context.Context, span trace.Span, recorded []*model.Transaction) {
			claim.done(queuedBatchParentIDs(recorded))
			// Drop the siblings' pending queue tasks so the worker does not dequeue each
			// one only to acknowledge it as already applied.
			if removed := l.removeCoalescedMemberTasks(ctx, recorded); removed > 0 {
				span.SetAttributes(attribute.Int("batch.member_tasks_removed", removed))
			}
		},
	})
	return err
}

// dropAppliedQueuedBatchMembers removes batch members whose queued original already has a
// child. It must run while the balance-set lock is held. When the leader itself is already
// applied the whole batch is abandoned with errQueuedBatchLeaderApplied, as before.
func (l *Blnk) dropAppliedQueuedBatchMembers(ctx context.Context, span trace.Span, transactions []*model.Transaction) ([]*model.Transaction, error) {
	parents := queuedBatchParentIDs(transactions)
	if len(parents) == 0 {
		return transactions, nil
	}

	applied, err := l.datasource.GetAppliedQueuedParents(ctx, parents)
	if err != nil {
		return nil, fmt.Errorf("failed to recheck queued batch members: %w", err)
	}
	if len(applied) == 0 {
		return transactions, nil
	}
	if leader := transactions[0]; leader.ParentTransaction != "" {
		if _, ok := applied[leader.ParentTransaction]; ok {
			return nil, errQueuedBatchLeaderApplied
		}
	}

	kept := make([]*model.Transaction, 0, len(transactions))
	for _, txn := range transactions {
		if txn != nil && txn.ParentTransaction != "" {
			if _, ok := applied[txn.ParentTransaction]; ok {
				continue
			}
		}
		kept = append(kept, txn)
	}

	dropped := len(transactions) - len(kept)
	logrus.WithFields(logrus.Fields{
		"parent":     transactions[0].ParentTransaction,
		"batch_size": len(transactions),
		"dropped":    dropped,
	}).Info("Dropped already applied members from coalesced batch")
	span.AddEvent("Dropped already applied batch members", trace.WithAttributes(
		attribute.Int("batch.dropped", dropped),
		attribute.Int("batch.kept", len(kept)),
	))
	return kept, nil
}

// validateQueuedBatchCurrencies ensures that every transaction in a coalesced batch uses the
// same currency before any lock or balance work begins.
func validateQueuedBatchCurrencies(transactions []*model.Transaction) error {
	if len(transactions) == 0 {
		return nil
	}

	currency := transactions[0].Currency
	for _, txn := range transactions[1:] {
		if txn.Currency != currency {
			return fmt.Errorf("coalescing batch contains multiple currencies")
		}
	}

	return nil
}

func (l *Blnk) queuedCoalescingBatchSize(force bool) int {
	if !force && !l.Config().Transaction.EnableCoalescing {
		return 0
	}

	size := l.Config().Transaction.BatchSize
	switch {
	case size <= 1:
		return size
	case size > maxQueuedCoalescingBatchSize:
		return maxQueuedCoalescingBatchSize
	default:
		return size
	}
}

func (l *Blnk) buildQueuedCoalescingBatch(ctx context.Context, transaction *model.Transaction, batchSize int) ([]*model.Transaction, queuedCoalescingScope, error) {
	for _, scope := range []queuedCoalescingScope{
		queuedCoalescingScopePair,
		queuedCoalescingScopeSource,
		queuedCoalescingScopeDestination,
	} {
		batch, err := l.buildQueuedCoalescingBatchForScope(ctx, transaction, scope, batchSize)
		if err != nil {
			return nil, scope, err
		}
		if len(batch) >= 2 {
			return batch, scope, nil
		}
	}

	return nil, "", nil
}

func (l *Blnk) buildQueuedCoalescingBatchForScope(ctx context.Context, leader *model.Transaction, scope queuedCoalescingScope, batchSize int) ([]*model.Transaction, error) {
	siblings, err := l.loadQueuedTransactionsForCoalescingScope(ctx, leader, scope, batchSize-1)
	if err != nil {
		return nil, err
	}

	batch := []*model.Transaction{leader}
	for _, sibling := range siblings {
		restoreTransactionFlagsFromMetadata(sibling)
		if eligible, reason := l.canCoalesceQueuedOriginal(sibling); !eligible {
			logrus.WithFields(logrus.Fields{
				"transaction_id": sibling.TransactionID,
				"parent":         sibling.ParentTransaction,
				"source":         sibling.Source,
				"destination":    sibling.Destination,
				"currency":       sibling.Currency,
				"scope":          scope,
				"reason":         reason,
			}).Info("Skipping sibling transaction during coalescing")
			continue
		}
		batch = append(batch, createQueueCopy(sibling, sibling.Reference))
	}

	return batch, nil
}

func (l *Blnk) loadQueuedTransactionsForCoalescingScope(ctx context.Context, leader *model.Transaction, scope queuedCoalescingScope, limit int) ([]*model.Transaction, error) {
	switch scope {
	case queuedCoalescingScopePair:
		return l.datasource.GetQueuedTransactionsForCoalescing(
			ctx,
			leader.Source,
			leader.Destination,
			leader.Currency,
			leader.ParentTransaction,
			leader.CreatedAt,
			limit,
		)
	case queuedCoalescingScopeSource:
		return l.datasource.GetQueuedTransactionsForSourceCoalescing(
			ctx,
			leader.Source,
			leader.Currency,
			leader.ParentTransaction,
			leader.CreatedAt,
			limit,
		)
	case queuedCoalescingScopeDestination:
		return l.datasource.GetQueuedTransactionsForDestinationCoalescing(
			ctx,
			leader.Destination,
			leader.Currency,
			leader.ParentTransaction,
			leader.CreatedAt,
			limit,
		)
	default:
		return nil, fmt.Errorf("unsupported queued coalescing scope %q", scope)
	}
}

func (l *Blnk) canCoalesceQueuedTransaction(transaction *model.Transaction) (bool, string) {
	if transaction == nil {
		return false, "nil_transaction"
	}
	if transaction.ParentTransaction == "" {
		return false, "missing_parent_transaction"
	}
	if transaction.Status != StatusQueued {
		return false, "status_not_queued"
	}
	if transaction.Atomic || transaction.SkipQueue {
		switch {
		case transaction.Atomic:
			return false, "atomic_transaction"
		default:
			return false, "skip_queue_enabled"
		}
	}
	if len(transaction.Sources) > 0 || len(transaction.Destinations) > 0 {
		return false, "split_transaction"
	}
	if !transaction.ScheduledFor.IsZero() {
		return false, "scheduled_transaction"
	}
	if transaction.Source == "" || transaction.Destination == "" || transaction.Currency == "" {
		return false, "missing_pair_or_currency"
	}
	return true, ""
}

func (l *Blnk) canCoalesceQueuedOriginal(transaction *model.Transaction) (bool, string) {
	if transaction == nil {
		return false, "nil_transaction"
	}
	if transaction.Status != StatusQueued {
		return false, "status_not_queued"
	}
	if transaction.Atomic || transaction.SkipQueue {
		switch {
		case transaction.Atomic:
			return false, "atomic_transaction"
		default:
			return false, "skip_queue_enabled"
		}
	}
	if len(transaction.Sources) > 0 || len(transaction.Destinations) > 0 {
		return false, "split_transaction"
	}
	if !transaction.ScheduledFor.IsZero() {
		return false, "scheduled_transaction"
	}
	if transaction.Source == "" || transaction.Destination == "" || transaction.Currency == "" {
		return false, "missing_pair_or_currency"
	}
	return true, ""
}

func restoreTransactionFlagsFromMetadata(transaction *model.Transaction) {
	if transaction == nil || transaction.MetaData == nil {
		return
	}

	if v, ok := transaction.MetaData["inflight"].(bool); ok {
		transaction.Inflight = v
	}
	if v, ok := transaction.MetaData["atomic"].(bool); ok {
		transaction.Atomic = v
	}
	if v, ok := transaction.MetaData["allow_overdraft"].(bool); ok {
		transaction.AllowOverdraft = v
	}
	if v, ok := transaction.MetaData["overdraft_limit"].(float64); ok {
		transaction.OverdraftLimit = v
	}
}
