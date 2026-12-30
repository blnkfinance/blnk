package blnk

import (
	"context"
	"fmt"

	"github.com/blnkfinance/blnk/model"
)

// A failed resolution is never proof that the queued payment completed, even
// when its cause is another unique-reference violation.
type queuedReferenceResolutionError struct{ cause error }

func (e *queuedReferenceResolutionError) Error() string {
	return fmt.Sprintf("queued execution outcome could not be resolved: %v", e.cause)
}
func (e *queuedReferenceResolutionError) Unwrap() error { return e.cause }

func sameQueuedMovement(left, right *model.Transaction) bool {
	return left != nil && right != nil && left.Source == right.Source && left.Destination == right.Destination &&
		left.Currency == right.Currency && left.Precision == right.Precision &&
		left.PreciseAmount != nil && right.PreciseAmount != nil && left.PreciseAmount.Cmp(right.PreciseAmount) == 0
}

func isQueuedExecutionOutcome(prior, queued *model.Transaction) bool {
	if prior.Status == StatusRejected {
		return true
	}
	if queued.Inflight {
		return prior.Status == StatusInflight
	}
	return prior.Status == StatusApplied
}

// finishQueuedReference verifies the recorded outcome and finishes any pending
// atomic compensation before the worker acknowledges this delivery.
func (l *Blnk) finishQueuedReference(ctx context.Context, transaction *model.Transaction, reason string) (*model.Transaction, error) {
	outcome, created, err := l.resolveQueuedReferenceOutcome(ctx, transaction, reason)
	if err != nil {
		return nil, err
	}
	if err := l.completeQueuedReferenceOutcome(ctx, outcome, created); err != nil {
		return nil, err
	}
	return outcome, nil
}

// resolveQueuedReferenceOutcome runs only after a duplicate execution reference.
// It verifies an actual earlier execution, or durably rejects the accepted
// original when an unrelated payment owns that reference.
func (l *Blnk) resolveQueuedReferenceOutcome(ctx context.Context, transaction *model.Transaction, reason string) (outcome *model.Transaction, created bool, err error) {
	return l.resolveQueuedReferenceOutcomeWithDirectReplay(ctx, transaction, reason, false)
}

func (l *Blnk) resolveQueuedReferenceOutcomeWithDirectReplay(ctx context.Context, transaction *model.Transaction, reason string, allowDirectReplay bool) (outcome *model.Transaction, created bool, err error) {
	defer func() {
		if err != nil {
			err = &queuedReferenceResolutionError{cause: err}
		}
	}()
	byRef, err := l.datasource.GetTransactionByRef(ctx, transaction.Reference)
	if err != nil {
		return nil, false, err
	}
	// The reference projection omits precision; validate the full durable row.
	prior, err := l.datasource.GetTransaction(ctx, byRef.TransactionID)
	if err != nil {
		return nil, false, err
	}
	if prior == nil || prior.Reference != transaction.Reference {
		return nil, false, fmt.Errorf("queued execution reference lookup returned a different transaction")
	}
	canonical := transaction.Clone()
	restoreTransactionFlagsFromMetadata(canonical)
	verifiedDirectReplay := allowDirectReplay && prior.ParentTransaction == transaction.ParentTransaction &&
		sameQueuedMovement(prior, canonical) && isQueuedExecutionOutcome(prior, canonical)
	var original *model.Transaction
	if transaction.ParentTransaction != "" {
		original, err = l.datasource.GetTransaction(ctx, transaction.ParentTransaction)
		if err != nil {
			if verifiedDirectReplay && isTransactionLookupNotFound(err, transaction.ParentTransaction) {
				restoreTransactionFlagsFromMetadata(prior)
				return prior, false, nil
			}
			return nil, false, err
		}
		// RejectTransaction also handles direct bulk/split transactions whose
		// parent is not an accepted queue original. Their exact prior outcome
		// is safe to reuse, but cannot authorize a new collision rejection.
		if verifiedDirectReplay && original != nil && original.Status != StatusQueued && original.Status != StatusScheduled {
			restoreTransactionFlagsFromMetadata(prior)
			return prior, false, nil
		}
		if original == nil || (original.Status != StatusQueued && original.Status != StatusScheduled) ||
			original.Reference+"_q" != transaction.Reference || !sameQueuedMovement(original, transaction) {
			return nil, false, fmt.Errorf("queued execution does not match its accepted original")
		}
		canonical = original.Clone()
		restoreTransactionFlagsFromMetadata(canonical)
	}
	if prior.ParentTransaction == transaction.ParentTransaction {
		if !sameQueuedMovement(prior, canonical) || !isQueuedExecutionOutcome(prior, canonical) {
			return nil, false, fmt.Errorf("existing queued execution does not match the accepted payment")
		}
		restoreTransactionFlagsFromMetadata(prior)
		return prior, false, nil
	}
	if original == nil {
		return nil, false, fmt.Errorf("conflicting queued execution has no accepted original")
	}
	rejection := createQueueCopy(canonical, original.Reference)
	rejection.Status = StatusRejected
	if rejection.MetaData == nil {
		rejection.MetaData = make(map[string]interface{})
	}
	rejection.MetaData["blnk_rejection_reason"] = reason
	if batchID, atomic := queuedAtomicBatchOrSplitID(rejection); atomic {
		if err := l.markQueuedAtomicBatchFailed(ctx, batchID); err != nil {
			return nil, false, err
		}
	}
	model.ApplyPrecision(rejection)
	outcome, created, err = l.datasource.RecordQueuedReferenceConflictRejection(ctx, rejection)
	if err != nil {
		return nil, false, err
	}
	if outcome == nil || outcome.ParentTransaction != original.TransactionID || outcome.Status != StatusRejected || !sameQueuedMovement(outcome, original) {
		return nil, false, fmt.Errorf("queued conflict rejection does not match the accepted payment")
	}
	restoreTransactionFlagsFromMetadata(outcome)
	return outcome, created, nil
}

func (l *Blnk) completeQueuedReferenceOutcome(ctx context.Context, outcome *model.Transaction, created bool) error {
	if outcome.Status != StatusRejected {
		return nil
	}
	if created {
		reason, _ := outcome.MetaData["blnk_rejection_reason"].(string)
		l.runRejectedTransactionPostCommit(ctx, outcome, reason)
	}
	if batchID, atomic := queuedAtomicBatchOrSplitID(outcome); atomic {
		if err := l.markQueuedAtomicBatchFailed(ctx, batchID); err != nil {
			return &queuedReferenceResolutionError{cause: err}
		}
		if err := l.failQueuedAtomicBatch(ctx, fmt.Errorf("queued execution rejected"), batchID, outcome.Inflight); err != nil {
			return &queuedReferenceResolutionError{cause: err}
		}
	}
	return nil
}
