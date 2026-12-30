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
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"sync"
	"time"

	redlock "github.com/blnkfinance/blnk/internal/lock"
	"github.com/blnkfinance/blnk/model"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

func (l *Blnk) RefundWorker(ctx context.Context, jobs <-chan *model.Transaction, results chan<- BatchJobResult, wg *sync.WaitGroup, amount *big.Int) {
	ctx, span := tracer.Start(ctx, "RefundWorker")
	defer span.End()

	defer wg.Done()
	for originalTxn := range jobs {
		queuedRefundTxn, err := l.RefundTransaction(ctx, originalTxn.TransactionID, originalTxn.SkipQueue)
		if err != nil {
			results <- BatchJobResult{Error: err}
			span.RecordError(err)
			continue
		}
		results <- BatchJobResult{Txn: queuedRefundTxn}
		span.AddEvent("Refund processed", trace.WithAttributes(attribute.String("transaction.id", queuedRefundTxn.TransactionID)))
	}
}

// RefundWorkerWithOptions returns a transactionWorker that refunds each
// job with an explicit skipQueue decision, rather than inheriting it
// from the original transaction.
//
// This exists because skip_queue is a request-time routing flag and is
// deliberately NOT persisted (see Transaction Lifecycle docs). The
// original transaction fetched from storage for a refund therefore
// always deserializes SkipQueue=false, so the plain RefundWorker can
// never produce a synchronous refund. RefundWorkerWithOptions lets the
// caller — e.g. the /refund-transaction API handler honoring a
// "skip_queue" field in the request body — choose synchronous
// processing for time-sensitive refunds.
//
// RefundWorker is left unchanged; this is purely additive.
// RefundWorkerWithRefundOptions returns a transactionWorker that refunds each
// job using the supplied options, so a caller can set the reversal's
// description and metadata as well as its queueing.
//
// RefundWorkerWithOptions is the same worker with only SkipQueue set.
func (l *Blnk) RefundWorkerWithRefundOptions(opts RefundOptions) transactionWorker {
	return func(ctx context.Context, jobs <-chan *model.Transaction, results chan<- BatchJobResult, wg *sync.WaitGroup, amount *big.Int) {
		ctx, span := tracer.Start(ctx, "RefundWorkerWithRefundOptions")
		defer span.End()

		defer wg.Done()
		for originalTxn := range jobs {
			queuedRefundTxn, err := l.RefundTransactionWithOptions(ctx, originalTxn.TransactionID, opts)
			if err != nil {
				results <- BatchJobResult{Error: err}
				span.RecordError(err)
				continue
			}
			results <- BatchJobResult{Txn: queuedRefundTxn}
			span.AddEvent("Refund processed", trace.WithAttributes(attribute.String("transaction.id", queuedRefundTxn.TransactionID)))
		}
	}
}

func (l *Blnk) RefundWorkerWithOptions(skipQueue bool) transactionWorker {
	return func(ctx context.Context, jobs <-chan *model.Transaction, results chan<- BatchJobResult, wg *sync.WaitGroup, amount *big.Int) {
		ctx, span := tracer.Start(ctx, "RefundWorkerWithOptions")
		defer span.End()
		span.SetAttributes(attribute.Bool("refund.skip_queue", skipQueue))

		defer wg.Done()
		for originalTxn := range jobs {
			queuedRefundTxn, err := l.RefundTransaction(ctx, originalTxn.TransactionID, skipQueue)
			if err != nil {
				results <- BatchJobResult{Error: err}
				span.RecordError(err)
				continue
			}
			results <- BatchJobResult{Txn: queuedRefundTxn}
			span.AddEvent("Refund processed", trace.WithAttributes(attribute.String("transaction.id", queuedRefundTxn.TransactionID)))
		}
	}
}

// ProcessQueuedTransaction preserves the existing queued-worker behavior while routing the
// decision through the shared internal transaction executor.

func (l *Blnk) getOriginalTransactionForRefund(ctx context.Context, transactionID string) (*model.Transaction, error) {
	ctx, span := tracer.Start(ctx, "getOriginalTransactionForRefund")
	defer span.End()

	originalTxn, err := l.datasource.GetTransaction(ctx, transactionID)
	if err != nil {
		// Check if the error is due to no row found
		if errors.Is(err, sql.ErrNoRows) || strings.Contains(err.Error(), fmt.Sprintf("Transaction with ID '%s' not found", transactionID)) {
			// Check the queue for the transaction
			queuedTxn, queueErr := l.queue.GetTransactionFromQueue(transactionID)
			if queueErr != nil {
				span.RecordError(queueErr)
				return nil, fmt.Errorf("failed to locate transaction %s: database lookup: %w; queue lookup: %w", transactionID, err, queueErr)
			}
			if queuedTxn == nil {
				err := fmt.Errorf("transaction %s not found", transactionID)
				span.RecordError(err)
				return nil, err
			}
			span.AddEvent("Transaction found in queue", trace.WithAttributes(attribute.String("transaction.id", transactionID)))
			return queuedTxn, nil // Return the transaction found in the queue
		}
		// Return other database errors directly
		span.RecordError(err)
		return nil, fmt.Errorf("failed to get transaction %s from DB: %w", transactionID, err)
	}
	span.AddEvent("Transaction found in DB", trace.WithAttributes(attribute.String("transaction.id", transactionID)))
	return originalTxn, nil
}

// validateTransactionForRefund checks if the given transaction is eligible for a refund.
func (l *Blnk) validateTransactionForRefund(ctx context.Context, originalTxn *model.Transaction) error {
	ctx, span := tracer.Start(ctx, "validateTransactionForRefund")
	defer span.End()

	// Only settled (APPLIED) or voided originals are refundable. Refunding a
	// QUEUED/INFLIGHT/SCHEDULED original would reverse funds that were never
	// settled. A VOID moved no money, so its reversal reopens the released hold
	// instead of settling anything (see prepareRefundTransaction).
	switch originalTxn.Status {
	case StatusApplied, StatusVoid:
		// refundable
	default:
		err := fmt.Errorf("transaction %s cannot be refunded in status %s (only APPLIED or VOID)", originalTxn.TransactionID, originalTxn.Status)
		span.RecordError(err)
		return err
	}

	// Check if the transaction has already been refunded
	isRefunded, err := l.datasource.IsTransactionRefunded(ctx, originalTxn)
	if err != nil {
		span.RecordError(err)
		return fmt.Errorf("failed to check if transaction %s was already refunded: %w", originalTxn.TransactionID, err)
	}
	if isRefunded {
		err := &errTransactionAlreadyRefunded{transactionID: originalTxn.TransactionID}
		span.RecordError(err)
		return err
	}

	span.AddEvent("Transaction validated for refund", trace.WithAttributes(attribute.String("transaction.id", originalTxn.TransactionID)))
	return nil
}

// RefundOptions carries the caller-supplied settings for a refund.
//
// The zero value reproduces the historical behaviour: queued asynchronously,
// with the reversal inheriting the original transaction's description and
// metadata.
type RefundOptions struct {
	// SkipQueue processes the refund synchronously instead of placing it on
	// the transaction queue.
	SkipQueue bool

	// Description replaces the reversal's description, which otherwise copies
	// the original transaction's.
	Description string

	// MetaData is merged onto the metadata inherited from the original
	// transaction, with these keys winning on conflict. Merging rather than
	// replacing keeps keys the caller did not mention. inflight, atomic, and
	// allow_overdraft on the queued row are rewritten from the reversal's
	// struct fields when it is queued, so a value in this map does not change
	// those controls.
	MetaData map[string]interface{}

	// keepEffectiveDate dates the reversal to the original. The rollback of a
	// failed batch sets it, so that the batch leaves no trace in past balances.
	keepEffectiveDate bool
}

// prepareRefundTransaction creates and configures a new transaction object for the refund.
//
// The original is never modified: the reversal starts from a deep copy.
//
// An APPLIED original is reversed by swapping its endpoints, which moves the
// settled money back. A VOID original moved no money; it only released a
// reservation. Its inverse is to take that reservation again, so the reversal
// is an INFLIGHT hold on the original source and destination, in the original
// direction. Only the voided amount is reopened: the void row carries the
// remainder left after any partial commit.
func prepareRefundTransaction(originalTxn *model.Transaction, opts RefundOptions) *model.Transaction {
	newTransaction := originalTxn.Clone()
	newTransaction.TransactionID = model.GenerateUUIDWithSuffix("txn")
	newTransaction.Reference = model.RefundReference(originalTxn.TransactionID)
	newTransaction.ParentTransaction = originalTxn.TransactionID
	newTransaction.SkipQueue = opts.SkipQueue
	// A refund happens when it is made. Dated to the original, it would erase
	// the payment from the balances of every day in between. The refund of a
	// payment dated ahead still cancels it on that date.
	if !opts.keepEffectiveDate && originalTxn.GetEffectiveDate().Before(time.Now()) {
		newTransaction.EffectiveDate = nil
	}
	newTransaction.ScheduledFor = time.Time{} // The original payment schedule does not apply to its refund.

	if opts.Description != "" {
		newTransaction.Description = opts.Description
	}

	if len(opts.MetaData) > 0 {
		if newTransaction.MetaData == nil {
			newTransaction.MetaData = make(map[string]interface{}, len(opts.MetaData))
		}
		for k, v := range opts.MetaData {
			newTransaction.MetaData[k] = v
		}
	}

	if originalTxn.Status == StatusVoid {
		prepareVoidReversal(newTransaction, originalTxn)
	} else {
		newTransaction.Source = originalTxn.Destination // Swap source and destination
		newTransaction.Destination = originalTxn.Source
		newTransaction.AllowOverdraft = true
		newTransaction.Inflight = false
	}
	newTransaction.Status = "" // Reset status to let QueueTransaction handle it

	return newTransaction
}

// prepareVoidReversal turns the copy of a VOID transaction into the hold that
// reopens it.
//
// The reopened hold is checked against the balances like any new inflight
// transaction. It reuses the overdraft policy the original hold was created
// with (kept in its meta_data), so a hold that was allowed to overdraw can be
// reopened and one that was not cannot reserve money the source no longer has.
// The original hold's expiry and auto-commit dates are not carried over, so the
// reopened hold has neither.
//
// Lineage keys that were derived from the original hold's processing are
// dropped so the reopened hold is allocated again from the source's current
// shadow balances, as a new inflight would be.
func prepareVoidReversal(reversal, voided *model.Transaction) {
	reversal.Source = voided.Source
	reversal.Destination = voided.Destination
	reversal.Inflight = true

	reversal.AllowOverdraft, _ = voided.MetaData["allow_overdraft"].(bool)
	reversal.OverdraftLimit = metadataNumber(voided.MetaData["overdraft_limit"])

	// A reopened hold belongs to a new action group even if refund options
	// supplied the previous group. A retry of that action must skip it.
	delete(reversal.MetaData, "QUEUED_PARENT_TRANSACTION")
	delete(reversal.MetaData, LineageFundAllocation)
}

// isRefundOfParent reports whether transaction is the reversal of its parent,
// which carries one of the parent's refund references (see
// model.RefundAttemptReference).
func isRefundOfParent(transaction *model.Transaction) bool {
	return model.IsRefundReference(transaction.ParentTransaction, transaction.Reference)
}

// metadataNumber reads a numeric meta_data value, which is a float64 after a
// JSON round trip and may be any numeric type on a transaction that has not
// been stored yet.
func metadataNumber(v interface{}) float64 {
	switch n := v.(type) {
	case float64:
		return n
	case float32:
		return float64(n)
	case int:
		return float64(n)
	case int64:
		return float64(n)
	case json.Number:
		f, _ := n.Float64()
		return f
	}
	return 0
}

// RefundTransaction processes a refund for a given transaction by its ID.
// It starts a tracing span, retrieves the original transaction, validates its status, creates a new refund transaction, and queues it.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - transactionID string: The ID of the transaction to be refunded.
//
// Returns:
// - *model.Transaction: A pointer to the refunded Transaction model.
// - error: An error if the transaction could not be refunded.
func (l *Blnk) RefundTransaction(ctx context.Context, transactionID string, skipQueue bool) (*model.Transaction, error) {
	return l.RefundTransactionWithOptions(ctx, transactionID, RefundOptions{SkipQueue: skipQueue})
}

// RefundTransactionWithOptions refunds a transaction, letting the caller set
// the reversal's description and metadata rather than inheriting the
// original's.
//
// RefundTransaction is the same call with only SkipQueue set.
func (l *Blnk) RefundTransactionWithOptions(ctx context.Context, transactionID string, opts RefundOptions) (*model.Transaction, error) {
	ctx, span := tracer.Start(ctx, "RefundTransaction")
	defer span.End()

	// Serialize refunds of the same transaction so callers rarely race. The
	// lock is an optimization: refundTransaction stays correct without it.
	lockKey := fmt.Sprintf("refund:%s", transactionID)
	locker := redlock.NewLocker(l.redis, lockKey, model.GenerateUUIDWithSuffix("loc"))
	if err := locker.Lock(ctx, l.Config().Transaction.LockDuration); err != nil {
		span.RecordError(err)
		return nil, fmt.Errorf("failed to acquire lock for refund: %w", err)
	}
	defer l.releaseSingleLock(ctx, locker)

	return l.refundTransaction(ctx, transactionID, opts)
}

// refundTransaction does the work of RefundTransactionWithOptions once the
// refund lock is held. It does not rely on that lock: if the lock is lost,
// nextRefundReference and the unique reference index still let only one live
// refund of the transaction be recorded.
func (l *Blnk) refundTransaction(ctx context.Context, transactionID string, opts RefundOptions) (*model.Transaction, error) {
	ctx, span := tracer.Start(ctx, "refundTransaction")
	defer span.End()

	// 1. Retrieve the original transaction (from DB or Queue)
	originalTxn, err := l.getOriginalTransactionForRefund(ctx, transactionID)
	if err != nil {
		span.RecordError(err)
		return nil, err // Error includes context from the helper function
	}

	// 2. Validate if the transaction can be refunded
	if err := l.validateTransactionForRefund(ctx, originalTxn); err != nil {
		span.RecordError(err)
		return nil, err // Error includes context from the helper function
	}

	// 3. Prepare the refund transaction object. An attempt that was rejected
	// earlier keeps its reference, so this one takes the next free one.
	refundTxnObject := prepareRefundTransaction(originalTxn, opts)
	refundTxnObject.Reference, err = l.nextRefundReference(ctx, originalTxn.TransactionID)
	var queuedRefundTxn *model.Transaction
	if err == nil {
		queuedRefundTxn, err = l.queueRefund(ctx, refundTxnObject, originalTxn.TransactionID)
	}

	// An unrelated transaction can occupy the attempt reference before
	// either the lookup or the insert. Only skip a leg during batch rollback
	// when the original really has a matching reversal.
	if isTransactionAlreadyRefundedError(err) {
		err = l.validateTransactionForRefund(ctx, originalTxn)
		if err == nil {
			err = newDuplicateReferenceError(refundTxnObject.Reference)
		}
	}
	if err != nil {
		span.RecordError(err)
		return nil, err
	}

	span.AddEvent("Refund transaction queued", trace.WithAttributes(attribute.String("refund.transaction.id", queuedRefundTxn.TransactionID)))
	return queuedRefundTxn, nil
}

// nextRefundReference returns the reference for the next attempt to refund
// originalID: the first free one in the sequence of model.RefundAttemptReference.
//
// Attempts are numbered in order and a later number is only taken when every
// earlier attempt was rejected, which is final. Return a live attempt's
// reference alongside the conflict so refundTransaction can distinguish a
// concurrent refund from an unrelated reference owner.
//
// This keeps the unique reference index the guarantee against a double refund:
// two callers that both pass the already-refunded check either reach the same
// free reference, and only one insert succeeds, or one of them finds the
// other's attempt and stops. Two attempts that are not rejected can never hold
// different references.
func (l *Blnk) nextRefundReference(ctx context.Context, originalID string) (string, error) {
	for attempt := 1; ; attempt++ {
		reference := model.RefundAttemptReference(originalID, attempt)
		used, rejected, err := l.datasource.RefundAttemptOutcome(ctx, reference)
		if err != nil {
			return "", fmt.Errorf("failed to check refund reference %s: %w", reference, err)
		}
		if !used {
			return reference, nil
		}
		if !rejected {
			return reference, &errTransactionAlreadyRefunded{transactionID: originalID}
		}
	}
}

// queueRefund queues a prepared refund. The unique reference index is what
// stops a second refund: a caller that raced another one to the same free
// attempt reference is refused by it and told the transaction is already
// refunded (see nextRefundReference).
func (l *Blnk) queueRefund(ctx context.Context, refund *model.Transaction, originalID string) (*model.Transaction, error) {
	queued, err := l.QueueTransaction(ctx, refund)
	if err != nil {
		if IsDuplicateReferenceError(err) {
			return nil, &errTransactionAlreadyRefunded{transactionID: originalID}
		}
		return nil, fmt.Errorf("failed to queue refund transaction %s: %w", refund.TransactionID, err)
	}
	return queued, nil
}

// errTransactionAlreadyRefunded marks a leg that was already reversed. Fan-out
// refunds treat this as skippable so a parent refund can finish remaining legs.
type errTransactionAlreadyRefunded struct {
	transactionID string
}

func (e *errTransactionAlreadyRefunded) Error() string {
	return fmt.Sprintf("transaction %s has already been refunded", e.transactionID)
}

func isTransactionAlreadyRefundedError(err error) bool {
	if err == nil {
		return false
	}
	fatal, removed := filterRefundBatchErrors(err)
	return removed && fatal == nil
}

func allRefundBatchErrorsAreAlreadyRefunded(err error) bool {
	return isTransactionAlreadyRefundedError(err)
}

// nonSkippableRefundBatchErrors drops already-refunded legs from a batch error
// so API classifiers do not treat a mixed failure as a safe idempotent conflict
// when a fatal leg error is also present.
func nonSkippableRefundBatchErrors(err error) error {
	fatal, _ := filterRefundBatchErrors(err)
	return fatal
}

// Filter every leaf rather than using errors.As on a whole subtree: a nested
// join can contain both a harmless replay and a failed ledger write. Preserve
// wrappers on untouched fatal branches and retain every fatal error's cause.
func filterRefundBatchErrors(err error) (error, bool) {
	if err == nil {
		return nil, false
	}
	if _, ok := err.(*errTransactionAlreadyRefunded); ok {
		return nil, true
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		var fatal []error
		removed := false
		for _, child := range joined.Unwrap() {
			filtered, changed := filterRefundBatchErrors(child)
			removed = removed || changed
			if filtered != nil {
				fatal = append(fatal, filtered)
			}
		}
		if !removed {
			return err, false
		}
		if len(fatal) == 1 {
			return fatal[0], true
		}
		return errors.Join(fatal...), true
	}
	if wrapped, ok := err.(interface{ Unwrap() error }); ok {
		filtered, removed := filterRefundBatchErrors(wrapped.Unwrap())
		if removed {
			return filtered, true
		}
	}
	return err, false
}

func reconcileRefundBatchResults(applied []*model.Transaction, err error) ([]*model.Transaction, error) {
	if err == nil {
		return applied, nil
	}
	// Some legs refunded, others were already done — success for the caller.
	if len(applied) > 0 && allRefundBatchErrorsAreAlreadyRefunded(err) {
		return applied, nil
	}
	if fatal := nonSkippableRefundBatchErrors(err); fatal != nil {
		return applied, fatal
	}
	// Only skippable errors remain and nothing new was applied.
	return applied, err
}

// ProcessRefundsInBatches fans out a refund across every refundable leg under
// parentTransactionID. Legs that were already reversed are skipped; the call
// succeeds when at least one leg is refunded and fails with conflict only when
// nothing was left to refund.
func (l *Blnk) ProcessRefundsInBatches(ctx context.Context, parentTransactionID string, opts RefundOptions) ([]*model.Transaction, error) {
	ctx, span := tracer.Start(ctx, "ProcessRefundsInBatches")
	defer span.End()

	applied, err := l.ProcessTransactionInBatches(
		ctx,
		parentTransactionID,
		big.NewInt(0),
		1,
		false,
		l.GetRefundableTransactionsByParentID,
		l.RefundWorkerWithRefundOptions(opts),
	)
	result, reconcileErr := reconcileRefundBatchResults(applied, err)
	if reconcileErr != nil {
		span.RecordError(reconcileErr)
	}
	return result, reconcileErr
}
