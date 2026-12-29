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
	redlock "github.com/blnkfinance/blnk/internal/lock"
	"github.com/blnkfinance/blnk/internal/metrics"
	"github.com/blnkfinance/blnk/internal/notification"
	"github.com/blnkfinance/blnk/model"
	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel/attribute"
	otelmetric "go.opentelemetry.io/otel/metric"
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
	return l.queueTransaction(ctx, transaction, nil)
}

// queueTransaction queues a transaction as QueueTransaction does, except that
// an item of a queued atomic bulk request is added to batch instead of being
// enqueued on its own.
func (l *Blnk) queueTransaction(ctx context.Context, transaction *model.Transaction, batch *QueuedAtomicBatch) (*model.Transaction, error) {
	ctx, span := tracer.Start(ctx, "QueueTransaction")
	defer span.End()

	// Initialize transaction metadata and status
	originalRef := transaction.Reference
	setTransactionMetadata(transaction)
	if err := transaction.ValidateAmount(); err != nil {
		span.RecordError(err)
		return nil, err
	}
	setTransactionStatus(transaction)
	originalTxnID := transaction.TransactionID

	// Handle split transactions if needed.
	//
	// Only when there is actually something to split. handleSplitTransactions
	// used to run for every transaction, and for a plain source-to-destination
	// one it walked the whole distribution machinery with an empty
	// distribution list — normally a no-op that returns no legs, but it still
	// reached validateDistributions, whose "total distributions exceed 100% or
	// total amount" check compares a zero running total against the
	// transaction's precise amount. For any transaction whose amount is not
	// positive that comparison is trivially true, so a plain transfer was
	// rejected with a message about distributions it never had.
	//
	// PreviewTransaction already gates the split path this way, so this also
	// brings the posting path in line with the preview that models it.
	var transactions []*model.Transaction
	var err error
	if len(transaction.Sources) > 0 || len(transaction.Destinations) > 0 {
		// Refuse the whole split before any leg is saved or applied.
		if err = l.validateTransactionCurrencies(ctx, transaction); err != nil {
			span.RecordError(err)
			return nil, err
		}
		transactions, err = l.handleSplitTransactions(ctx, transaction)
		if err != nil {
			span.RecordError(err)
			return nil, err
		}
	}

	// If SkipQueue is true, process synchronously
	if transaction.SkipQueue {
		_, err := l.processTxns(ctx, transaction, transactions, originalTxnID, originalRef)
		if err != nil {
			span.RecordError(err)
			return nil, err
		}

		// Update transaction status based on inflight flag
		if transaction.Inflight {
			transaction.Status = StatusInflight
		} else {
			transaction.Status = StatusApplied
		}
	} else {
		if transaction.MetaData != nil && !transaction.SkipQueue {
			transaction.MetaData["QUEUED_PARENT_TRANSACTION"] = originalTxnID
		}

		if strings.Contains(transaction.ParentTransaction, "bulk") {
			transaction.MetaData["QUEUED_PARENT_TRANSACTION"] = transaction.ParentTransaction
		}
		if err := l.persistAndEnqueue(ctx, transaction, transactions, originalTxnID, originalRef, batch); err != nil {
			span.RecordError(err)
			return nil, err
		}
	}

	span.AddEvent("Transaction successfully queued", trace.WithAttributes(
		attribute.String("transaction.id", transaction.TransactionID),
	))

	// Both dates are saved with the transaction, so a timer Redis did not take
	// is late, not lost, and the accepted transaction is not reported as failed.
	if err := errors.Join(l.queue.QueueInflightExpiry(ctx, transaction), l.queue.QueueInflightCommit(ctx, transaction)); err != nil {
		span.RecordError(err)
		logrus.WithError(err).WithField("transaction_id", transaction.TransactionID).
			Warn("inflight timer saved but not enqueued; queue recovery will settle the hold when it is due")
	}

	return transaction, nil
}

// persistAndEnqueue saves a queued transaction (or its split legs) as QUEUED,
// then enqueues it, or adds it to batch when it is an item of a queued atomic
// bulk request that is not scheduled. It returns only after the save, so if
// the process dies or the enqueue fails, queue recovery still finds the row.
func (l *Blnk) persistAndEnqueue(ctx context.Context, transaction *model.Transaction, splitTxns []*model.Transaction, originalTxnID, originalRef string, batch *QueuedAtomicBatch) error {
	ctx, span := tracer.Start(ctx, "PersistAndEnqueueTransaction")
	defer span.End()

	if err := l.queue.assertEnqueueAllowed(ctx); err != nil {
		span.RecordError(err)
		return err
	}

	// The save slot covers the database work only. The enqueue below runs
	// after the row is committed and does not hold a slot, so a slow Redis
	// round trip does not keep other requests from saving.
	saveSlots := l.queuedSaveSemaphore()
	if err := saveSlots.Acquire(ctx, 1); err != nil {
		span.RecordError(err)
		return err
	}
	slotHeld := true
	releaseSlot := func() {
		if slotHeld {
			slotHeld = false
			saveSlots.Release(1)
		}
	}
	defer releaseSlot()

	// A client disconnect must not cancel the enqueue once the row is saved.
	ctx = context.WithoutCancel(ctx)

	// Preparing the transaction resolves balance indicators and adds queue
	// metadata; work on a copy so the caller's transaction is answered as sent.
	queued := cloneTransaction(transaction)
	queueTransactions, err := l.processTxns(ctx, queued, splitTxns, originalTxnID, originalRef)
	if err != nil {
		span.RecordError(err)
		return err
	}

	// Register each item of a queued atomic bulk before it is enqueued, so a
	// later failure in the batch can roll the applied items back.
	if !queued.SkipQueue {
		if err := l.registerQueuedAtomicBatchItem(ctx, queued, queueTransactions); err != nil {
			span.RecordError(err)
			logrus.WithError(err).Error("failed to register queued atomic batch item")
		}
	}

	releaseSlot()

	if _, ok := queuedAtomicBatchID(queued); ok && batch != nil && queued.ScheduledFor.IsZero() {
		batch.Transactions = append(batch.Transactions, queueTransactions...)
		return nil
	}

	if err := enqueueTransactions(ctx, l.queue, queued, queueTransactions); err != nil {
		span.RecordError(err)
		logrus.WithError(err).WithField("transaction_id", queued.TransactionID).
			Warn("transaction saved as QUEUED but not enqueued; queue recovery will pick it up")
	}
	return nil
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
		clones[i] = cloneTransaction(t)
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
	if originalTxn.SkipQueue {
		if len(splitTxns) == 0 {
			recorded, err := l.RecordTransaction(ctx, originalTxn)
			if err != nil {
				return nil, err
			}
			return []*model.Transaction{recorded}, nil
		} else {
			return l.recordSkipQueueSplit(ctx, originalTxn, splitTxns, originalTxnID)
		}
	}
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

// processSplitTransactions handles the processing of multiple split transactions.
// It prepares every split transaction first, persists them all in one database
// write, and creates queue copies. Either every leg is accepted or none is.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - transactions []*model.Transaction: The split transactions to process.
// - originalTxnID string: The ID of the original transaction.
// - originalRef string: The reference of the original transaction.
//
// Returns:
// - []*model.Transaction: A slice of processed transactions ready for queueing.
// - error: An error if any transaction processing fails.
func (l *Blnk) processSplitTransactions(ctx context.Context, transactions []*model.Transaction, originalTxnID, originalRef string) ([]*model.Transaction, error) {
	updateSplitTransactions(transactions, originalTxnID, originalRef)

	// Check every leg before resolving @indicators. prepareSplitLegs creates a
	// missing indicator balance, so a later unknown id or reused reference
	// would otherwise leave that empty row behind.
	if err := l.validateSplitLegs(ctx, transactions); err != nil {
		return nil, err
	}

	// A leg that rounds to zero is not recorded, as on the direct path. The
	// worker would reject it, and that would fail the whole atomic split.
	if transactions[0].Atomic {
		transactions = slices.DeleteFunc(slices.Clone(transactions), isZeroPreciseAmount)
	}

	// Resolve every leg before writing any. Saving the legs one at a time left
	// the earlier legs QUEUED when a later one failed (an unknown balance, a
	// reused reference), and recovery would then post part of the payment.
	prepared, err := l.prepareSplitLegs(ctx, transactions)
	if err != nil {
		return nil, err
	}

	// Accept the legs together, without changing balances. A failed write
	// (a duplicate later reference included) rolls back the whole split, so
	// the caller can retry without a partial payment left behind.
	persisted, err := l.datasource.RecordTransactionsWithBalanceSetAndOutboxes(ctx, prepared, nil, nil)
	if err != nil && isMissingBalanceError(err) && !l.acceptBalanceCacheDisabled() {
		// As in saveQueuedTransaction: a cached balance may no longer exist.
		// Forget every leg's balances, resolve the legs again from their
		// originals and try the one write once more.
		for _, leg := range prepared {
			l.acceptBalances.forget(leg.Source, leg.Destination)
		}
		if prepared, err = l.prepareSplitLegs(ctx, transactions); err != nil {
			return nil, err
		}
		persisted, err = l.datasource.RecordTransactionsWithBalanceSetAndOutboxes(ctx, prepared, nil, nil)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to persist split transactions: %w", err)
	}

	queueTransactions := make([]*model.Transaction, len(persisted))
	for i, persistedTxn := range persisted {
		queueTransactions[i] = createQueueCopy(persistedTxn, persistedTxn.Reference)
	}
	return queueTransactions, nil
}

// prepareSplitLegs resolves every leg of a split before any is written. Each
// leg is prepared on a clone: split legs start out sharing one metadata map,
// so resolving one leg's queue lane must not overwrite another's, and the
// originals stay as they were so the legs can be resolved again.
func (l *Blnk) prepareSplitLegs(ctx context.Context, transactions []*model.Transaction) ([]*model.Transaction, error) {
	prepared := make([]*model.Transaction, len(transactions))
	for i, splitTxn := range transactions {
		preparedSplitTxn, err := l.prepareTransactionForQueue(ctx, splitTxn.Clone())
		if err != nil {
			return nil, fmt.Errorf("failed to prepare split transaction %d: %w", i, err)
		}
		prepared[i] = preparedSplitTxn
	}
	return prepared, nil
}

// validateSplitLegs checks every leg of a split before any indicator balance is
// created and before any leg is applied. A missing balance or reused reference
// on a later leg must not leave earlier work behind.
func (l *Blnk) validateSplitLegs(ctx context.Context, legs []*model.Transaction) error {
	seenRefs := make(map[string]struct{}, len(legs))
	for i, leg := range legs {
		if leg == nil {
			return fmt.Errorf("failed to prepare split transaction %d: transaction is required", i)
		}
		if _, dup := seenRefs[leg.Reference]; dup {
			return fmt.Errorf("failed to prepare split transaction %d: reference %s has already been used", i, leg.Reference)
		}
		seenRefs[leg.Reference] = struct{}{}
		if err := l.validateTxn(ctx, leg); err != nil {
			if IsDuplicateReferenceError(err) {
				err = apierror.NewAPIError(apierror.ErrTxnDuplicateReference, err.Error(), err)
			}
			return fmt.Errorf("failed to prepare split transaction %d: %w", i, err)
		}
		if err := l.checkTransactionCurrencyBeforeResolving(leg); err != nil {
			return fmt.Errorf("failed to prepare split transaction %d: %w", i, err)
		}
		if err := l.ensureSplitBalanceExists(leg.Source, leg.Currency); err != nil {
			return fmt.Errorf("failed to prepare split transaction %d: %w", i, err)
		}
		if err := l.ensureSplitBalanceExists(leg.Destination, leg.Currency); err != nil {
			return fmt.Errorf("failed to prepare split transaction %d: %w", i, err)
		}
	}
	return nil
}

// ensureSplitBalanceExists reports a missing balance named by id. A missing
// @indicator is allowed: it is created only after every leg has been checked.
func (l *Blnk) ensureSplitBalanceExists(identifier, currency string) error {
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

// recordSkipQueueSplit applies every leg of a skip_queue split together, so a
// failed split leaves no applied leg and no new @indicator balance behind.
func (l *Blnk) recordSkipQueueSplit(ctx context.Context, originalTxn *model.Transaction, splitTxns []*model.Transaction, originalTxnID string) ([]*model.Transaction, error) {
	ctx, span := tracer.Start(ctx, "RecordSkipQueueSplit")
	defer span.End()

	err := l.validateSplitLegs(ctx, splitTxns)
	if err == nil {
		// Another request can commit a missing @indicator first, which rolls back
		// the whole write. Each retry then finds at least one more of them existing.
		for attempt := 0; attempt <= 2*len(splitTxns); attempt++ {
			var recorded []*model.Transaction
			recorded, err = l.applySplitLegs(ctx, span, splitTxns)
			if err == nil {
				return recorded, nil
			}
			if !isAlreadyExists(err) {
				break
			}
		}
	}

	span.RecordError(err)
	if originalTxn.Atomic {
		l.handleAsyncBulkTransactionFailure(ctx, err, originalTxnID, true, originalTxn.Inflight, false)
	}
	return nil, err
}

// applySplitLegs applies the legs in memory under one lock, then persists every
// transaction, balance change, and missing @indicator balance in one database
// transaction.
func (l *Blnk) applySplitLegs(ctx context.Context, span trace.Span, legs []*model.Transaction) ([]*model.Transaction, error) {
	resolved := make([]*model.Transaction, len(legs))
	existingIDs := make([]string, 0, len(legs)*2)
	idByIdentifier := make(map[string]string, len(legs)*2)
	var newBalances []*model.Balance

	resolve := func(identifier, currency string) (string, error) {
		if id, ok := idByIdentifier[identifier]; ok {
			return id, nil
		}
		id := identifier
		if strings.HasPrefix(identifier, "@") {
			balance, err := l.datasource.GetBalanceByIndicator(identifier, currency)
			if err != nil {
				if !isBalanceIndicatorNotFound(err, identifier) {
					return "", err
				}
				balance = newIndicatorBalance(identifier, currency)
				newBalances = append(newBalances, balance)
				idByIdentifier[identifier] = balance.BalanceID
				return balance.BalanceID, nil
			}
			id = balance.BalanceID
		}
		idByIdentifier[identifier] = id
		if !slices.Contains(existingIDs, id) {
			existingIDs = append(existingIDs, id)
		}
		return id, nil
	}

	for i, leg := range legs {
		txn := leg.Clone()
		var err error
		if txn.Source, err = resolve(leg.Source, leg.Currency); err != nil {
			return nil, fmt.Errorf("failed to record split transaction %d: %w", i, err)
		}
		if txn.Destination, err = resolve(leg.Destination, leg.Currency); err != nil {
			return nil, fmt.Errorf("failed to record split transaction %d: %w", i, err)
		}
		if txn.PreciseAmount == nil || txn.AmountString == "" {
			model.ApplyPrecision(txn)
		}
		resolved[i] = txn
	}

	// Insert in a fixed order so two splits creating the same balances wait for
	// each other instead of deadlocking.
	slices.SortFunc(newBalances, func(a, b *model.Balance) int { return strings.Compare(a.Indicator, b.Indicator) })

	// New balances need no lock: nothing else can reach them before the commit.
	locker := redlock.NewMultiLocker(l.redis, existingIDs, model.GenerateUUIDWithSuffix("loc"))
	if err := l.acquireTransactionLocker(ctx, locker); err != nil {
		return nil, fmt.Errorf("failed to acquire lock: %w", err)
	}
	defer l.releaseLock(ctx, locker)

	balancesByID, orderedBalances, err := l.loadBalancesForQueuedBatch(ctx, existingIDs)
	if err != nil {
		return nil, err
	}
	for _, balance := range newBalances {
		balancesByID[balance.BalanceID] = balance
		orderedBalances = append(orderedBalances, balance)
	}

	startTime := time.Now()
	result := make([]*model.Transaction, 0, len(resolved))
	persisted := make([]*model.Transaction, 0, len(resolved))
	outboxes := make([]*model.LineageOutbox, 0, len(resolved))
	postCommitWork := make([]queuedBatchPostCommitWork, 0, len(resolved))

	for i, txn := range resolved {
		if l.Hooks != nil {
			if err := l.Hooks.ExecutePreHooks(ctx, txn.TransactionID, txn); err != nil {
				return nil, fmt.Errorf("failed to record split transaction %d: %w", i, err)
			}
		}

		if err := l.validateTxn(ctx, txn); err != nil {
			return nil, fmt.Errorf("failed to record split transaction %d: %w", i, err)
		}

		sourceBalance, destinationBalance, err := coalescingBalancesForTransaction(balancesByID, txn)
		if err != nil {
			return nil, fmt.Errorf("failed to record split transaction %d: %w", i, err)
		}
		if err := checkTransactionCurrency(txn, sourceBalance, destinationBalance); err != nil {
			return nil, fmt.Errorf("failed to record split transaction %d: %w", i, err)
		}

		if isZeroPreciseAmount(txn) {
			result = append(result, txn)
			continue
		}

		if err := l.processBalances(ctx, txn, sourceBalance, destinationBalance); err != nil {
			return nil, fmt.Errorf("failed to record split transaction %d: %w", i, err)
		}

		work, skipPersist := l.buildTransactionExecutionWork(ctx, txn, sourceBalance, destinationBalance)
		result = append(result, work.transaction)
		if skipPersist {
			continue
		}

		persisted = append(persisted, work.transaction)
		postCommitWork = append(postCommitWork, work)
		if work.outbox != nil {
			outboxes = append(outboxes, work.outbox)
		}
	}

	if len(persisted) == 0 && len(newBalances) == 0 {
		return result, nil
	}

	if _, err := l.datasource.RecordTransactionsWithNewBalances(ctx, persisted, newBalances, orderedBalances, outboxes); err != nil {
		return nil, fmt.Errorf("failed to persist split transactions: %w", err)
	}

	for _, balance := range newBalances {
		l.postBalanceActions(ctx, balance.Clone())
		metrics.BalanceCreatedTotal.Add(ctx, 1)
	}
	l.runTransactionPostCommitWork(ctx, span, orderedBalances, postCommitWork)

	for _, txn := range persisted {
		metrics.TransactionDuration.Record(ctx, time.Since(startTime).Seconds(),
			otelmetric.WithAttributes(attribute.String("status", txn.Status)),
		)
		metrics.TransactionTotal.Add(ctx, 1,
			otelmetric.WithAttributes(
				attribute.String("status", txn.Status),
				attribute.String("currency", txn.Currency),
			),
		)
	}
	return result, nil
}

// newIndicatorBalance returns an empty @indicator balance that is not in the
// database yet.
func newIndicatorBalance(indicator, currency string) *model.Balance {
	balance := &model.Balance{
		BalanceID: model.GenerateUUIDWithSuffix("bln"),
		Indicator: indicator,
		LedgerID:  GeneralLedgerID,
		Currency:  currency,
		CreatedAt: time.Now(),
		Version:   1, // The column default, which the first update must match.
	}
	balance.InitializeBalanceFields()
	return balance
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

// enqueueTransactions enqueues the original transaction or its split transactions into the provided queue.
// It starts by determining which transactions to enqueue, then iterates through them and enqueues each one.
// If an error occurs during enqueuing, it logs the error and sends a notification.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - queue *Queue: The queue to which the transactions will be enqueued.
// - originalTransaction *model.Transaction: The original transaction to be enqueued if no split transactions are provided.
// - splitTransactions []*model.Transaction: A slice of split transactions to be enqueued.
//
// Returns:
// - error: An error if any of the transactions could not be enqueued.
func enqueueTransactions(ctx context.Context, queue *Queue, originalTransaction *model.Transaction, splitTransactions []*model.Transaction) error {
	transactionsToEnqueue := splitTransactions
	if len(transactionsToEnqueue) == 0 {
		transactionsToEnqueue = []*model.Transaction{originalTransaction}
	}

	for _, txn := range transactionsToEnqueue {
		if err := queue.Enqueue(ctx, txn); err != nil {
			notification.NotifyError(err)
			logrus.WithError(err).Error("failed to queue transaction")
			return err
		}
	}

	return nil
}
