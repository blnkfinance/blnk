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
	"slices"
	"strings"
	"time"

	"github.com/blnkfinance/blnk/internal/apierror"
	"github.com/blnkfinance/blnk/internal/hotpairs"
	"github.com/blnkfinance/blnk/internal/notification"
	"github.com/blnkfinance/blnk/model"
	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

func (l *Blnk) prepareTransactionForQueue(ctx context.Context, transaction *model.Transaction) (*model.Transaction, error) {
	ctx, span := tracer.Start(ctx, "PrepareTransactionForQueue")
	defer span.End()

	setTransactionStatus(transaction)
	setTransactionMetadata(transaction)

	// Get and update source/destination
	sourceBalance, destinationBalance, err := l.resolveQueuedSourceAndDestination(ctx, transaction)
	if err != nil {
		span.RecordError(err)
		return nil, fmt.Errorf("failed to get source/destination balances: %w", err)
	}

	transaction.Source = sourceBalance.BalanceID
	transaction.Destination = destinationBalance.BalanceID

	if err := hotpairs.AssignQueueLane(ctx, l.hotPairs, l.datasource, transaction); err != nil {
		span.RecordError(err)
		return nil, fmt.Errorf("failed to assign queue lane: %w", err)
	}

	return transaction, nil
}

// prepareTransaction validates a transaction as sent and fills in its
// metadata and status. It returns the legs of a split, or none for a plain
// source-to-destination transaction.
func (l *Blnk) prepareTransaction(ctx context.Context, transaction *model.Transaction) ([]*model.Transaction, error) {
	if err := transaction.ValidateAmountPrecision(); err != nil {
		return nil, err
	}
	setTransactionMetadata(transaction)
	if err := transaction.ValidateAmount(); err != nil {
		return nil, err
	}
	setTransactionStatus(transaction)

	// Only split when there is something to split. A plain transfer has no
	// distributions, and validating an empty list of them against its amount
	// would reject it with a message about distributions it never had.
	if len(transaction.Sources) == 0 && len(transaction.Destinations) == 0 {
		return nil, nil
	}
	// Refuse the whole split before any leg is saved or applied.
	if err := l.validateTransactionUnits(ctx, transaction); err != nil {
		return nil, err
	}
	return l.handleSplitTransactions(ctx, transaction)
}

// QueueTransaction processes and queues a transaction for execution.
// It handles both single transactions and split transactions, preparing them for processing
// by setting metadata, status, and managing their persistence and queueing.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - transaction *model.Transaction: The transaction to be queued.
//
// Returns:
// - *model.Transaction: A pointer to the queued Transaction model.
// - error: An error if the transaction could not be queued.
func (l *Blnk) QueueTransaction(ctx context.Context, transaction *model.Transaction) (*model.Transaction, error) {
	ctx, span := tracer.Start(ctx, "QueueTransaction")
	defer span.End()

	originalRef := transaction.Reference
	transactions, err := l.prepareTransaction(ctx, transaction)
	if err != nil {
		span.RecordError(err)
		return nil, err
	}
	originalTxnID := transaction.TransactionID

	// If SkipQueue is true, process synchronously
	if transaction.SkipQueue {
		if err := l.recordDirect(ctx, transaction, transactions); err != nil {
			span.RecordError(err)
			return nil, err
		}
	} else {
		if transaction.MetaData != nil && !transaction.SkipQueue {
			transaction.MetaData["QUEUED_PARENT_TRANSACTION"] = originalTxnID
		}

		if strings.Contains(transaction.ParentTransaction, "bulk") {
			transaction.MetaData["QUEUED_PARENT_TRANSACTION"] = transaction.ParentTransaction
		}
		if err := l.persistAndEnqueue(ctx, transaction, transactions, originalTxnID, originalRef); err != nil {
			span.RecordError(err)
			return nil, err
		}
	}

	span.AddEvent("Transaction successfully queued", trace.WithAttributes(
		attribute.String("transaction.id", transaction.TransactionID),
	))

	l.enqueueInflightTimers(ctx, transaction)
	return transaction, nil
}

// recordDirect applies a skip_queue transaction. The legs of a split apply
// together, so a failed split moves nothing and its references stay unused.
func (l *Blnk) recordDirect(ctx context.Context, transaction *model.Transaction, splitLegs []*model.Transaction) error {
	legs := splitLegs
	if len(legs) == 0 {
		legs = []*model.Transaction{transaction}
	}
	if _, err := l.applyPosting(ctx, posting{legs: legs}); err != nil {
		if len(splitLegs) == 0 {
			return err
		}
		if transaction.Atomic {
			l.sendBulkTransactionWebhook(transaction.TransactionID, "failed", batchFailureMessage(err, transaction.Inflight, 0), 0)
		}
		if leg, ok := failedLeg(err); ok {
			return fmt.Errorf("failed to record split transaction %d: %w", leg, err)
		}
		return fmt.Errorf("failed to record split transaction: %w", err)
	}
	transaction.Status = directStatus(transaction)
	return nil
}

// directStatus is the status of a transaction applied without the queue.
func directStatus(transaction *model.Transaction) string {
	if transaction.Inflight {
		return StatusInflight
	}
	return StatusApplied
}

// enqueueInflightTimers schedules the automatic void or commit of a hold. Both
// dates are saved with the transaction, so a timer Redis did not take is late,
// not lost, and the accepted transaction is not reported as failed.
func (l *Blnk) enqueueInflightTimers(ctx context.Context, transaction *model.Transaction) {
	if err := errors.Join(l.queue.QueueInflightExpiry(ctx, transaction), l.queue.QueueInflightCommit(ctx, transaction)); err != nil {
		logrus.WithError(err).WithField("transaction_id", transaction.TransactionID).
			Warn("inflight timer saved but not enqueued; queue recovery will settle the hold when it is due")
	}
}

// persistAndEnqueue saves a queued transaction (or its split legs) as QUEUED,
// then enqueues it. It returns only after the save, so if the process dies or
// the enqueue fails, queue recovery still finds the row.
func (l *Blnk) persistAndEnqueue(ctx context.Context, transaction *model.Transaction, splitTxns []*model.Transaction, originalTxnID, originalRef string) error {
	ctx, span := tracer.Start(ctx, "PersistAndEnqueueTransaction")
	defer span.End()

	if err := l.queue.assertEnqueueAllowed(ctx); err != nil {
		span.RecordError(err)
		return err
	}

	// Preparing the transaction resolves balance indicators and adds queue
	// metadata; work on a copy so the caller's transaction is answered as sent.
	queued := cloneTransaction(transaction)
	var tasks []*model.Transaction
	err := l.withQueuedSaveSlot(ctx, func(ctx context.Context) (err error) {
		tasks, err = l.processTxns(ctx, queued, splitTxns, originalTxnID, originalRef)
		return err
	})
	if err != nil {
		span.RecordError(err)
		return err
	}

	// A client disconnect must not cancel the enqueue once the row is saved.
	l.enqueueSaved(context.WithoutCancel(ctx), tasks)
	return nil
}

// withQueuedSaveSlot runs save in one of the slots that bound concurrent saves
// of queued transactions. The slot covers the database work only, so a slow
// Redis round trip does not keep other requests from saving. A client
// disconnect does not interrupt a save that has started.
func (l *Blnk) withQueuedSaveSlot(ctx context.Context, save func(ctx context.Context) error) error {
	slots := l.queuedSaveSemaphore()
	if err := slots.Acquire(ctx, 1); err != nil {
		return err
	}
	defer slots.Release(1)
	return save(context.WithoutCancel(ctx))
}

// cloneTransaction returns a copy of the transaction whose MetaData map and
// EffectiveDate pointer are duplicated, so mutating the copy never touches the
// object the caller still holds.
func cloneTransaction(t *model.Transaction) *model.Transaction {
	clone := *t
	if t.MetaData != nil {
		md := make(map[string]interface{}, len(t.MetaData))
		for k, v := range t.MetaData {
			md[k] = v
		}
		clone.MetaData = md
	}
	if t.EffectiveDate != nil {
		ed := *t.EffectiveDate
		clone.EffectiveDate = &ed
	}
	return &clone
}

// cloneTransactions clones each transaction so a background worker can mutate
// them without touching the slice the caller still holds.
func cloneTransactions(txns []*model.Transaction) []*model.Transaction {
	clones := make([]*model.Transaction, len(txns))
	for i, t := range txns {
		clones[i] = t.Clone()
	}
	return clones
}

// handleSplitTransactions attempts to split a transaction into multiple transactions if needed.
// It starts a tracing span, attempts to split the transaction, and validates the result.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - transaction *model.Transaction: The transaction to be potentially split.
//
// Returns:
// - []*model.Transaction: A slice of split transactions, or empty if no split is needed.
// - error: An error if the transaction splitting fails.
func (l *Blnk) handleSplitTransactions(ctx context.Context, transaction *model.Transaction) ([]*model.Transaction, error) {
	ctx, span := tracer.Start(ctx, "HandleSplitTransactions")
	defer span.End()

	transactions, err := transaction.SplitTransactionPrecise(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to split transaction: %w", err)
	}
	return transactions, nil
}

// processTxns handles the processing of transactions based on whether they are split or single.
// It delegates to the appropriate processing function based on the presence of split transactions.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - originalTxn *model.Transaction: The original transaction before processing.
// - splitTxns []*model.Transaction: Any split transactions derived from the original.
// - originalTxnID string: The ID of the original transaction.
// - originalRef string: The reference of the original transaction.
//
// Returns:
// - []*model.Transaction: A slice of processed transactions ready for queueing.
// - error: An error if the processing fails.
func (l *Blnk) processTxns(ctx context.Context, originalTxn *model.Transaction, splitTxns []*model.Transaction, originalTxnID, originalRef string) ([]*model.Transaction, error) {
	if len(splitTxns) == 0 {
		return l.processSingleTransaction(ctx, originalTxn, originalRef)
	}
	return l.processSplitTransactions(ctx, splitTxns, originalTxnID, originalRef)
}

// processSingleTransaction handles the processing of a single (non-split) transaction.
// It prepares the transaction, persists it to the database, and creates a queue copy.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - transaction *model.Transaction: The single transaction to process.
// - originalRef string: The original reference of the transaction.
//
// Returns:
// - []*model.Transaction: A slice containing the processed transaction ready for queueing.
// - error: An error if the transaction processing fails.
func (l *Blnk) processSingleTransaction(ctx context.Context, transaction *model.Transaction, originalRef string) ([]*model.Transaction, error) {
	var persistedTxn *model.Transaction
	var err error
	if len(transaction.Sources) == 0 && len(transaction.Destinations) == 0 {
		persistedTxn, err = l.saveQueuedTransaction(ctx, transaction)
	} else {
		persistedTxn, err = l.recordQueuedTransaction(ctx, transaction)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to persist original transaction: %w", err)
	}

	queueTxn := createQueueCopy(persistedTxn, originalRef)
	return []*model.Transaction{queueTxn}, nil
}

// processSplitTransactions saves the legs of a queued split together, so
// either every leg is accepted or none is, and returns their queue copies.
func (l *Blnk) processSplitTransactions(ctx context.Context, transactions []*model.Transaction, originalTxnID, originalRef string) ([]*model.Transaction, error) {
	updateSplitTransactions(transactions, originalTxnID, originalRef)
	// The worker rejects a leg that rounds to zero, which would fail the whole
	// atomic split, so it is not recorded, as on the direct path.
	tasks, err := l.saveQueuedLegs(ctx, transactions, transactions[0].Atomic)
	if leg, ok := failedLeg(err); ok {
		return nil, fmt.Errorf("failed to prepare split transaction %d: %w", leg, err)
	}
	return tasks, err
}

// saveQueuedLegs saves legs that belong together as QUEUED in one write, and
// returns their queue copies. An error names the leg that stopped it, when one
// did (see failedLeg), and leaves none of them behind for recovery to post.
// With dropZero, legs that round to zero are checked but not saved.
func (l *Blnk) saveQueuedLegs(ctx context.Context, legs []*model.Transaction, dropZero bool) ([]*model.Transaction, error) {
	// Check every leg before resolving @indicators. prepareQueuedLegs creates a
	// missing indicator balance, so a later unknown id or reused reference
	// would otherwise leave that empty row behind.
	if err := l.validateQueuedLegs(ctx, legs); err != nil {
		return nil, err
	}
	if dropZero {
		legs = slices.DeleteFunc(slices.Clone(legs), isZeroPreciseAmount)
	}
	prepared, err := l.prepareQueuedLegs(ctx, legs)
	if err != nil {
		return nil, err
	}
	err = l.datasource.RecordPosting(ctx, prepared, nil, nil, nil)
	if err != nil && isMissingBalanceError(err) {
		// As in saveQueuedTransaction: a cached balance may no longer exist.
		// Forget every leg's balances, resolve the legs again from their
		// originals and try the one write once more.
		for _, leg := range prepared {
			l.acceptBalances.forget(leg.Source, leg.Destination)
		}
		if prepared, err = l.prepareQueuedLegs(ctx, legs); err != nil {
			return nil, err
		}
		err = l.datasource.RecordPosting(ctx, prepared, nil, nil, nil)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to persist queued transactions: %w", err)
	}

	tasks := make([]*model.Transaction, len(prepared))
	for i, leg := range prepared {
		tasks[i] = createQueueCopy(leg, leg.Reference)
	}
	return tasks, nil
}

// prepareQueuedLegs resolves every leg before any is written. Each leg is
// prepared on a clone: split legs start out sharing one metadata map, so
// resolving one leg's queue lane must not overwrite another's, and the
// originals stay as they were so the legs can be resolved again.
func (l *Blnk) prepareQueuedLegs(ctx context.Context, legs []*model.Transaction) ([]*model.Transaction, error) {
	prepared := make([]*model.Transaction, len(legs))
	for i, leg := range legs {
		var err error
		if prepared[i], err = l.prepareTransactionForQueue(ctx, leg.Clone()); err != nil {
			return nil, &postingError{leg: i, err: err}
		}
		// Resolve @indicators before this check: a destination alias of the
		// source is a self-transfer, and accepting it would queue a leg the
		// worker can never apply.
		if prepared[i].Source == prepared[i].Destination {
			return nil, &postingError{leg: i, err: fmt.Errorf("source and destination cannot be the same balance")}
		}
	}
	return prepared, nil
}

// validateQueuedLegs refuses a reference that is already used and a balance id
// that does not exist.
func (l *Blnk) validateQueuedLegs(ctx context.Context, legs []*model.Transaction) error {
	checkReference, err := l.referenceCheck(ctx, legs)
	if err != nil {
		return err
	}
	checkedBalances := make(map[[2]string]bool)
	for i, leg := range legs {
		if err := checkReference(ctx, leg); err != nil {
			if IsDuplicateReferenceError(err) {
				err = apierror.NewAPIError(apierror.ErrTxnDuplicateReference, err.Error(), err)
			}
			return &postingError{leg: i, err: err}
		}
		for _, identifier := range []string{leg.Source, leg.Destination} {
			key := [2]string{identifier, leg.Currency}
			if checkedBalances[key] {
				continue
			}
			if err := l.ensureQueuedBalanceExists(identifier, leg.Currency); err != nil {
				return &postingError{leg: i, err: err}
			}
			checkedBalances[key] = true
		}
	}
	return nil
}

// ensureQueuedBalanceExists reports a missing balance named by id. A missing
// @indicator is allowed: it is created only after every leg has been checked.
func (l *Blnk) ensureQueuedBalanceExists(identifier, currency string) error {
	if identifier == "" {
		return fmt.Errorf("balance id is required")
	}
	if strings.HasPrefix(identifier, "@") {
		_, err := l.datasource.GetBalanceByIndicator(identifier, currency)
		if err != nil && !isBalanceIndicatorNotFound(err, identifier) {
			return err
		}
		return nil
	}
	_, err := l.datasource.GetBalanceByIDLite(identifier)
	return err
}

// setTransactionStatus determines and sets the appropriate status for a transaction.
// It evaluates the transaction's scheduled time and current status to set the correct status.
// If the transaction is scheduled for the future, it sets StatusScheduled.
// If the transaction has no status, it sets StatusQueued.
//
// Parameters:
// - transaction *model.Transaction: The transaction for which to set the status.
func setTransactionStatus(transaction *model.Transaction) {
	if !transaction.ScheduledFor.IsZero() {
		transaction.Status = StatusScheduled
	} else if transaction.Status == "" {
		transaction.Status = StatusQueued
	}
}

// setTransactionMetadata initializes and sets the required metadata for a transaction.
// calculates the transaction hash, and sets the precise amount based on the transaction's precision.
//
// Parameters:
// - transaction *model.Transaction: The transaction for which to set metadata.
func setTransactionMetadata(transaction *model.Transaction) {
	transaction.CreatedAt = time.Now()
	if transaction.EffectiveDate == nil {
		transaction.EffectiveDate = &transaction.CreatedAt
	}
	transaction.Hash = transaction.HashTxn()
	transaction.PreciseAmount = model.ApplyPrecision(transaction)
	if transaction.TransactionID == "" {
		transaction.TransactionID = model.GenerateUUIDWithSuffix("txn")
	}

	// Initialize metadata if it doesn't exist
	if transaction.MetaData == nil {
		transaction.MetaData = make(map[string]interface{})
	}

	// A new payment starts with its own retry budget, even when its
	// metadata was copied from an earlier payment (for example a refund).
	for _, key := range queueRecoveryMetadataKeys {
		delete(transaction.MetaData, key)
	}

	// These flags have no columns of their own. Coalescing and stuck-queue
	// recovery copy them back off meta_data, so the stored keys must follow
	// the struct. A client value already in meta_data is replaced, and a
	// flag that is off is removed so a later reload cannot turn it on.
	writeServerOwnedFlag(transaction.MetaData, "inflight", transaction.Inflight)
	writeServerOwnedFlag(transaction.MetaData, "atomic", transaction.Atomic)
	writeServerOwnedFlag(transaction.MetaData, "allow_overdraft", transaction.AllowOverdraft)

	// A positive limit permits a bounded overdraft independently of the
	// unlimited-overdraft flag. Preserve every nonzero limit on reload:
	// changing a negative limit to zero would grant unlimited overdraft
	// when AllowOverdraft is true.
	delete(transaction.MetaData, "overdraft_limit")
	if transaction.OverdraftLimit != 0 {
		transaction.MetaData["overdraft_limit"] = transaction.OverdraftLimit
	}
}

// writeServerOwnedFlag stores an execution flag in metadata, or removes it
// when the flag is off. The key names match serverOwnedTransactionFlagKeys.
func writeServerOwnedFlag(meta map[string]interface{}, key string, enabled bool) {
	if enabled {
		meta[key] = true
		return
	}
	delete(meta, key)
}

// createQueueCopy creates a new copy of a transaction specifically for queueing.
// It generates new identifiers and maintains the relationship with the original transaction.
//
// Parameters:
// - persistedTxn *model.Transaction: The persisted transaction to copy.
// - originalRef string: The original reference to base the new reference on.
//
// Returns:
// - *model.Transaction: A pointer to the new queue copy of the transaction.
func createQueueCopy(persistedTxn *model.Transaction, originalRef string) *model.Transaction {
	queueTxn := *persistedTxn
	queueTxn.TransactionID = model.GenerateUUIDWithSuffix("txn")
	queueTxn.ParentTransaction = persistedTxn.TransactionID
	queueTxn.Reference = fmt.Sprintf("%s_q", originalRef)
	// A shallow copy would share MetaData. The copy is applied on its own, and
	// its post-commit webhook encodes that map on another goroutine, while
	// recovery writes the parent's map.
	if persistedTxn.MetaData != nil {
		queueTxn.MetaData = cloneMetadata(persistedTxn.MetaData)
	}
	// Postgres rows keep inflight, atomic and overdraft flags in metadata.
	// Restore them so a copy of an accepted row still describes that payment.
	restoreTransactionFlagsFromMetadata(&queueTxn)
	return &queueTxn
}

// updateSplitTransactions updates the metadata of split transactions to maintain their relationships.
// It sets the parent transaction ID and creates linked references for each split transaction.
//
// Parameters:
// - transactions []*model.Transaction: The split transactions to update.
// - parentID string: The ID of the parent transaction.
// - originalRef string: The original reference to base the new references on.
func updateSplitTransactions(transactions []*model.Transaction, parentID, originalRef string) {
	for i, txn := range transactions {
		txn.ParentTransaction = parentID
		txn.Reference = fmt.Sprintf("%s_%d", originalRef, i+1)
	}
}

// enqueueSaved enqueues transactions already saved as QUEUED. When an enqueue
// fails, queue recovery picks up the rest.
func (l *Blnk) enqueueSaved(ctx context.Context, tasks []*model.Transaction) {
	for _, task := range tasks {
		if err := l.queue.Enqueue(ctx, task); err != nil {
			notification.NotifyError(err)
			logrus.WithError(err).WithField("transaction_id", task.ParentTransaction).
				Warn("transaction saved as QUEUED but not enqueued; queue recovery will pick it up")
			return
		}
	}
}
