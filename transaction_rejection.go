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
	"strings"

	"github.com/blnkfinance/blnk/internal/apierror"
	"github.com/blnkfinance/blnk/internal/hotpairs"
	"github.com/blnkfinance/blnk/internal/metrics"
	"github.com/blnkfinance/blnk/model"
	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel/attribute"
	otelmetric "go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// IsBusinessRejection reports whether err is the ledger's answer to a
// transaction, one that posting it again cannot change. Anything else (a held
// lock, a lost connection, an error not known here) says nothing about the
// transaction, which must stay pending rather than be REJECTED.
func IsBusinessRejection(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, model.ErrOverdraftLimitExceeded) || errors.Is(err, model.ErrCurrencyMismatch) ||
		errors.Is(err, model.ErrPrecisionMismatch) || errors.Is(err, model.ErrInexactAmount) || errors.Is(err, errInvalidQueuedCommit) {
		return true
	}
	var apiErr apierror.APIError
	if errors.As(err, &apiErr) && apiErr.Code == apierror.ErrBalNotFound {
		return true
	}
	switch classifyInflightError(err) {
	case "ALREADY_COMMITTED", "ALREADY_VOIDED", "NOT_INFLIGHT", "INVALID_AMOUNT":
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "insufficient funds") || strings.Contains(msg, "insufficient inflight")
}

func (l *Blnk) RejectTransaction(ctx context.Context, transaction *model.Transaction, reason string) (*model.Transaction, error) {
	ctx, span := tracer.Start(ctx, "RejectTransaction")
	defer span.End()

	// A rejected item of a queued atomic bulk request fails its batch.
	var batchID string
	if transaction.Atomic {
		parentTransactionID, ok := transaction.MetaData["QUEUED_PARENT_TRANSACTION"].(string)
		if !ok {
			return nil, fmt.Errorf("parent transaction ID not found in meta data")
		}
		batchID = parentTransactionID

		// An item that is already applied is only undone when its batch has
		// failed. Otherwise the batch landed, and the attempt that applied it
		// was cut short (a lost reply, a crash) before it could say so.
		recorded, err := l.datasource.TransactionExistsByRef(ctx, transaction.Reference)
		if err != nil {
			span.RecordError(err)
			return nil, err
		}
		if recorded {
			existing, created, err := l.resolveQueuedReferenceOutcomeWithDirectReplay(ctx, transaction, reason, true)
			if err != nil {
				span.RecordError(err)
				return nil, err
			}
			if created {
				l.runRejectedTransactionPostCommit(ctx, existing, reason)
			}
			if err := l.finishRecordedAtomicItem(ctx, existing, batchID); err != nil {
				span.RecordError(err)
				return nil, &queuedReferenceResolutionError{cause: err}
			}
			return existing, nil
		}

		// The batch is marked before anything is recorded: if the mark is not
		// saved, the item is left for the worker to retry.
		if err := l.markQueuedAtomicBatchFailed(ctx, batchID); err != nil {
			span.RecordError(err)
			return nil, err
		}
	}

	// Update the transaction status to rejected
	transaction.Status = StatusRejected

	// Initialize MetaData if it's nil and add the rejection reason
	if transaction.MetaData == nil {
		transaction.MetaData = make(map[string]interface{})
	}
	transaction.MetaData["blnk_rejection_reason"] = reason

	// Fill AmountString (including "0") before insert. Recovery copies of
	// zero-amount QUEUED parents otherwise persist "" into a numeric column.
	model.ApplyPrecision(transaction)

	// Persist the transaction with the updated status and metadata
	persisted, err := l.datasource.RecordTransaction(ctx, transaction)
	created := err == nil
	resolvedConflict := IsDuplicateReferenceError(err)
	if resolvedConflict {
		persisted, created, err = l.resolveQueuedReferenceOutcomeWithDirectReplay(ctx, transaction, reason, true)
	}
	if err != nil {
		span.RecordError(err)
		logrus.WithError(err).Error("failed to save transaction to db")
		return nil, err
	}
	transaction = persisted
	if created {
		l.runRejectedTransactionPostCommit(ctx, transaction, reason)
	}
	if batchID != "" {
		if err := l.finishRecordedAtomicItem(ctx, transaction, batchID); err != nil {
			span.RecordError(err)
			if resolvedConflict {
				return nil, &queuedReferenceResolutionError{cause: err}
			}
			return nil, err
		}
	}
	return transaction, nil
}

func (l *Blnk) runRejectedTransactionPostCommit(ctx context.Context, transaction *model.Transaction, reason string) {
	ctx, span := tracer.Start(ctx, "Rejected Transaction Post Commit")
	defer span.End()

	span.AddEvent("Transaction rejected", trace.WithAttributes(attribute.String("transaction.id", transaction.TransactionID)))

	// Record rejection metrics.
	rejectionReason := categorizeRejectionReason(reason)
	metrics.TransactionRejectedTotal.Add(ctx, 1,
		otelmetric.WithAttributes(attribute.String("reason", rejectionReason)),
	)
	metrics.TransactionTotal.Add(ctx, 1,
		otelmetric.WithAttributes(
			attribute.String("status", StatusRejected),
			attribute.String("currency", transaction.Currency),
		),
	)

	// Queue registered POST_TRANSACTION hooks with the rejected transaction.
	// A hook enqueue error is recorded and does not undo the rejection.
	if l.Hooks != nil {
		if err := l.Hooks.ExecutePostHooks(ctx, transaction.TransactionID, transaction); err != nil {
			span.RecordError(err)
			logrus.WithError(err).Error("post-transaction hooks failed")
		}
	}

	// For rejected transactions, no balances were updated, so pass nil
	l.postTransactionActions(ctx, transaction, nil, nil)
}

// finishRecordedAtomicItem handles the rejection of an item of a queued atomic
// batch that is recorded already: rejected by an attempt whose rollback did not
// finish, applied before its batch failed, or applied with the whole batch. It
// finishes the rollback of a failed batch, and leaves any other batch alone.
func (l *Blnk) finishRecordedAtomicItem(ctx context.Context, item *model.Transaction, batchID string) error {
	if item.Status == StatusRejected {
		return l.failQueuedAtomicBatch(ctx, errors.New("transaction rejected"), batchID, item.Inflight)
	}
	failed, err := l.queuedAtomicBatchFailed(ctx, batchID)
	if err != nil {
		return err
	}
	if failed {
		return l.failQueuedAtomicBatch(ctx, errors.New("transaction rejected"), batchID, item.Inflight)
	}
	return nil
}

// categorizeRejectionReason maps a free-text rejection reason to a bounded set of metric labels
// to keep Prometheus cardinality under control.
func categorizeRejectionReason(reason string) string {
	lower := strings.ToLower(reason)
	switch {
	case strings.Contains(lower, "insufficient funds"):
		return "insufficient_funds"
	case strings.Contains(lower, "overdraft limit"):
		return "overdraft_limit"
	case hotpairs.IsLockContentionError(errors.New(reason)):
		return "lock_contention"
	case strings.Contains(lower, "exceeded max"):
		return "max_retries"
	default:
		return "other"
	}
}
