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
	"math/big"
	"strings"

	blnkhooks "github.com/blnkfinance/blnk/internal/hooks"
	redlock "github.com/blnkfinance/blnk/internal/lock"
	"github.com/blnkfinance/blnk/internal/notification"
	"github.com/blnkfinance/blnk/internal/search"
	"github.com/blnkfinance/blnk/model"
	"github.com/lib/pq"
	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel/trace"
)

// updateTransactionDetails updates the details of a transaction, including source and destination balances and status.
// It starts a tracing span, creates a new transaction object with updated details, and records relevant events.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - transaction *model.Transaction: The original transaction to be updated.
// - sourceBalance *model.Balance: The source balance for the transaction.
// - destinationBalance *model.Balance: The destination balance for the transaction.
//
// Returns:
// - *model.Transaction: A pointer to the new transaction object with updated details.
func (l *Blnk) updateTransactionDetails(ctx context.Context, transaction *model.Transaction, sourceBalance, destinationBalance *model.Balance) *model.Transaction {
	_, span := tracer.Start(ctx, "Updating Transaction Details")
	defer span.End()

	// Create a new transaction object with updated details (immutable pattern)
	newTransaction := *transaction // Copy the original transaction
	newTransaction.Source = sourceBalance.BalanceID
	newTransaction.Destination = destinationBalance.BalanceID

	// Update the status based on the current status and inflight flag
	applicableStatus := map[string]string{
		StatusQueued:    StatusApplied,
		StatusApplied:   StatusApplied,
		StatusScheduled: StatusApplied,
		StatusCommit:    StatusApplied,
		StatusVoid:      StatusVoid,
	}
	newTransaction.Status = applicableStatus[transaction.Status]
	if transaction.Inflight {
		newTransaction.Status = StatusInflight
	}

	span.AddEvent("Transaction details updated")
	return &newTransaction
}

// postTransactionActions performs post-processing actions for a transaction.
// It starts a tracing span, queues the transaction and balance data for indexing in dependency order,
// sends a webhook notification, and processes fund lineage if applicable.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - transaction *model.Transaction: The transaction for which to perform post-processing actions.
// - sourceBalance *model.Balance: The source balance (can be nil for rejected transactions).
// - destinationBalance *model.Balance: The destination balance (can be nil for rejected transactions).
func (l *Blnk) postTransactionActions(ctx context.Context, transaction *model.Transaction, sourceBalance, destinationBalance *model.Balance) {
	_, span := tracer.Start(ctx, "Post Transaction Actions")
	defer span.End()
	go func() {
		// Create an index batch to ensure balances are indexed before the transaction
		batch := search.NewIndexBatch(transaction.TransactionID)

		// Add balances as dependencies (indexed first) if they exist
		if sourceBalance != nil {
			batch.AddDependency("balances", sourceBalance.BalanceID, sourceBalance)
		}
		if destinationBalance != nil {
			batch.AddDependency("balances", destinationBalance.BalanceID, destinationBalance)
		}

		// Set transaction as the primary item (indexed after dependencies)
		batch.SetPrimary(l.Config().Transaction.IndexQueuePrefix, transaction.TransactionID, transaction)

		// Queue the batch for indexing
		err := l.queue.queueIndexBatch(batch)
		if err != nil {
			span.RecordError(err)
			notification.NotifyError(err)
		}

		// Send webhook notification
		err = l.SendWebhook(NewWebhook{
			Event:   getEventFromStatus(transaction.Status),
			Payload: transaction,
		})
		if err != nil {
			span.RecordError(err)
			notification.NotifyError(err)
		}

		span.AddEvent("Post-transaction actions completed")
	}()
}

// validateTxn validates a transaction by checking if its reference has already been used.
// It starts a tracing span, checks the existence of the transaction reference, and records relevant events and errors.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - transaction *model.Transaction: The transaction to be validated.
//
// Returns:
// - error: An error if the transaction reference has already been used or if there was an issue checking the reference.
func (l *Blnk) validateTxn(ctx context.Context, transaction *model.Transaction) error {
	ctx, span := tracer.Start(ctx, "Validating Transaction Reference")
	defer span.End()

	// Check if a transaction with the same reference already exists
	txn, err := l.datasource.TransactionExistsByRef(ctx, transaction.Reference)
	if err != nil {
		return err
	}

	// If the transaction reference already exists, return an error
	if txn {
		err := fmt.Errorf("reference %s has already been used", transaction.Reference)
		span.RecordError(err)
		return err
	}

	span.AddEvent("Transaction validated")
	return nil
}

func IsDuplicateReferenceError(err error) bool {
	if err == nil {
		return false
	}

	var unresolved *queuedReferenceResolutionError
	if errors.As(err, &unresolved) {
		return false
	}
	var pqErr *pq.Error
	if errors.As(err, &pqErr) {
		return pqErr.Code == "23505" && strings.Contains(strings.ToLower(pqErr.Constraint), "reference")
	}

	msg := strings.ToLower(err.Error())
	if strings.Contains(msg, "duplicate key value violates unique constraint") && strings.Contains(msg, "reference") {
		return true
	}
	return strings.Contains(msg, "reference") && strings.Contains(msg, "already been used")
}

// applyTransactionToBalances applies a transaction to the provided balances.
// It starts a tracing span, calculates new balances, and updates the balances based on the transaction status.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - balances []*model.Balance: A slice of Balance models to be updated. The first balance is the source, and the second is the destination.
// - transaction *model.Transaction: The transaction to be applied to the balances.
//
// Returns:
// - error: An error if the balances could not be updated.
func (l *Blnk) applyTransactionToBalances(ctx context.Context, balances []*model.Balance, transaction *model.Transaction) error {
	_, span := tracer.Start(ctx, "Applying Transaction to Balances")
	defer span.End()

	// Safety net for every path that applies a transaction, including the
	// coalesced batch and dry-run paths that load balances themselves.
	if err := checkTransactionUnits(transaction, balances[0], balances[1]); err != nil {
		span.RecordError(err)
		return err
	}

	span.AddEvent("Calculating new balances")

	// Handle committed inflight transactions.
	if transaction.Status == StatusCommit {
		if err := balances[0].CommitInflightDebit(transaction); err != nil {
			span.RecordError(err)
			return fmt.Errorf("commit inflight debit failed: %w", err)
		}
		if err := balances[1].CommitInflightCredit(transaction); err != nil {
			span.RecordError(err)
			return fmt.Errorf("commit inflight credit failed: %w", err)
		}
		span.AddEvent("Committed inflight balances")
		return nil
	}

	transactionAmount := transaction.PreciseAmount

	// Handle voided transactions.
	if transaction.Status == StatusVoid {
		if err := balances[0].RollbackInflightDebit(transactionAmount); err != nil {
			span.RecordError(err)
			return fmt.Errorf("void inflight debit failed: %w", err)
		}
		if err := balances[1].RollbackInflightCredit(transactionAmount); err != nil {
			span.RecordError(err)
			return fmt.Errorf("void inflight credit failed: %w", err)
		}
		span.AddEvent("Rolled back inflight balances")
		return nil
	}

	// Update balances for other transaction statuses
	err := model.UpdateBalances(transaction, balances[0], balances[1])
	if err != nil {
		span.RecordError(err)
		return err
	}

	span.AddEvent("Balances updated")
	return nil
}

// GetRefundableTransactionsByParentID retrieves refundable transactions by their parent transaction ID.
// It starts a tracing span, fetches the transactions from the datasource, and records relevant events and errors.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - parentTransactionID string: The ID of the parent transaction.
// - batchSize int: The number of transactions to retrieve in a batch.
// - offset int64: The offset for pagination.
//
// Returns:
// - []*model.Transaction: A slice of pointers to the retrieved Transaction models.
// - error: An error if the transactions could not be retrieved.

func (r transactionExecutionResult) usedCoalescing() bool {
	return r.mode == transactionExecutionModeQueuedBatch || r.mode == transactionExecutionModeHotQueuedBatch
}

// processQueuedTransaction routes queued work through the shared executor so the planner can
// choose between normal queued batching, hot-lane batching, and single-transaction fallback.
func (l *Blnk) processQueuedTransaction(ctx context.Context, transaction *model.Transaction, hotLane bool) (transactionExecutionResult, error) {
	if transaction.Status == StatusCommit {
		committed, err := l.recordQueuedInflightCommit(ctx, transaction)
		return transactionExecutionResult{mode: transactionExecutionModeSingle, transaction: committed}, err
	}

	mode := transactionExecutionModeQueuedBatch
	if hotLane {
		mode = transactionExecutionModeHotQueuedBatch
	}
	outcome, err := l.tryRecordQueuedTransactionBatch(ctx, transaction, hotLane)
	if err != nil {
		return transactionExecutionResult{}, err
	}
	if outcome != nil {
		return transactionExecutionResult{mode: mode, transaction: outcome}, nil
	}

	recorded, err := l.applyPosting(ctx, posting{legs: []*model.Transaction{transaction}, queued: true})
	if errors.Is(err, ErrZeroAmount) {
		// A QUEUED parent with no terminal child is picked up by stuck-queue
		// recovery forever, so its zero leg is recorded as REJECTED.
		rejected, err := l.RejectTransaction(ctx, transaction, ErrZeroAmount.Error())
		return transactionExecutionResult{mode: transactionExecutionModeSingle, transaction: rejected}, err
	}
	if err != nil {
		if IsDuplicateReferenceError(err) {
			resolved, resErr := l.finishQueuedReference(ctx, transaction, "queued execution reference belongs to another transaction")
			return transactionExecutionResult{mode: transactionExecutionModeSingle, transaction: resolved}, resErr
		}
		return transactionExecutionResult{}, err
	}
	return transactionExecutionResult{mode: transactionExecutionModeSingle, transaction: recorded[0]}, nil
}

// RefundWorker processes refund transactions from the jobs channel and sends the results to the results channel.
// It starts a tracing span, processes each transaction, and records relevant events and errors.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - jobs <-chan *model.Transaction: A channel from which transactions are received for processing.
// - results chan<- BatchJobResult: A channel to which the results of the processing are sent.
// - wg *sync.WaitGroup: A wait group to synchronize the completion of the worker.
// - amount float64: The amount to be processed in the transaction.

func (l *Blnk) ProcessQueuedTransaction(ctx context.Context, transaction *model.Transaction, hotLane bool) (*model.Transaction, error) {
	result, err := l.processQueuedTransaction(ctx, transaction, hotLane)
	if err != nil {
		return nil, err
	}
	return result.transaction, nil
}

// RecordTransaction records a transaction by validating, processing balances, and finalizing the transaction.
// It starts a tracing span, acquires a lock, and performs the necessary steps to record the transaction.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - transaction *model.Transaction: The transaction to be recorded.
//
// Returns:
// - *model.Transaction: A pointer to the recorded Transaction model.
// - error: An error if the transaction could not be recorded.
func (l *Blnk) RecordTransaction(ctx context.Context, transaction *model.Transaction) (*model.Transaction, error) {
	recorded, err := l.applyPosting(ctx, posting{legs: []*model.Transaction{transaction}})
	if err != nil {
		return nil, err
	}
	return recorded[0], nil
}

// processBalances processes the source and destination balances by applying the transaction in-memory.
// It starts a tracing span, applies the transaction to the balances, and records relevant events and errors.
// Note: The actual database update of balances is done atomically with the transaction persistence
// step to ensure consistency.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - transaction *model.Transaction: The transaction to be applied to the balances.
// - sourceBalance *model.Balance: The source balance to be updated.
// - destinationBalance *model.Balance: The destination balance to be updated.
//
// Returns:
// - error: An error if the transaction could not be applied to the balances.
func (l *Blnk) processBalances(ctx context.Context, transaction *model.Transaction, sourceBalance, destinationBalance *model.Balance) error {
	ctx, span := tracer.Start(ctx, "ProcessBalances")
	defer span.End()

	// Apply the transaction to the source and destination balances (in-memory only)
	if err := l.applyTransactionToBalances(ctx, []*model.Balance{sourceBalance, destinationBalance}, transaction); err != nil {
		span.RecordError(err)
		return l.logAndRecordError(span, "failed to apply transaction to balances", err)
	}

	span.AddEvent("Balances calculated")
	return nil
}

// buildTransactionExecutionWork converts an in-memory-applied transaction into the shared
// persistence and post-commit work shape used by both single and batched execution paths.
func (l *Blnk) buildTransactionExecutionWork(ctx context.Context, transaction *model.Transaction, sourceBalance, destinationBalance *model.Balance) (postedLeg, bool) {
	settlementStatus := transaction.Status
	transaction = l.updateTransactionDetails(ctx, transaction, sourceBalance, destinationBalance)
	if transaction.PreciseAmount != nil && transaction.PreciseAmount.Cmp(big.NewInt(0)) == 0 {
		return postedLeg{
			transaction:        transaction,
			sourceBalance:      sourceBalance,
			destinationBalance: destinationBalance,
		}, true
	}

	var outbox *model.LineageOutbox
	transaction.SettlesHold = settlementStatus == StatusCommit || settlementStatus == StatusVoid
	if transaction.SettlesHold {
		outbox = l.prepareSettlementShadowOutbox(transaction, sourceBalance, destinationBalance, settlementStatus)
	} else {
		outbox = l.prepareTransactionOutbox(ctx, transaction, sourceBalance, destinationBalance)
	}
	clearTerminalInflightMetadata(transaction)

	return postedLeg{
		transaction:        transaction,
		sourceBalance:      sourceBalance,
		destinationBalance: destinationBalance,
		outbox:             outbox,
	}, false
}

func (l *Blnk) prepareTransactionOutbox(ctx context.Context, transaction *model.Transaction, sourceBalance, destinationBalance *model.Balance) *model.LineageOutbox {
	if transaction.Status != StatusApplied && transaction.Status != StatusInflight {
		return nil
	}

	// Skip lineage for commits of inflight transactions - lineage was already created for the original.
	// A commit carries the hold's inflight flag in its meta_data but is not
	// inflight itself. A row that is inflight is a hold, even when it has a
	// parent: the queue copy of a queued hold has the QUEUED placeholder as its
	// parent. It records the hold's lineage, as a hold applied directly does.
	// The hold a refund reopens is not a commit either: the void released the
	// original's shadow reservations, so the new hold has to reserve them again.
	isInflightCommit := transaction.ParentTransaction != "" && transaction.MetaData != nil && transaction.MetaData["inflight"] == true &&
		!transaction.Inflight && !isRefundOfParent(transaction)
	if isInflightCommit {
		return nil
	}

	return l.PrepareLineageOutbox(ctx, transaction, sourceBalance, destinationBalance)
}

// runTransactionPostCommitWork runs what follows a commit: monitor checks once
// per balance, then post-hooks, indexing and webhooks for each transaction.
func (l *Blnk) runTransactionPostCommitWork(ctx context.Context, span trace.Span, balances []*model.Balance, postCommitWork []postedLeg) {
	monitorCtx := context.WithoutCancel(ctx)
	for _, balance := range balances {
		// Bound concurrent monitor checks instead of spawning one unbounded
		// goroutine per balance; acquiring the semaphore applies backpressure
		// outside the locked persistence path.
		balanceMonitorSem <- struct{}{}
		go func() {
			defer func() { <-balanceMonitorSem }()
			l.checkBalanceMonitors(monitorCtx, balance)
		}()
	}
	if len(postCommitWork) == 0 {
		return
	}

	var postHooks []*blnkhooks.Hook
	if l.Hooks != nil {
		var err error
		if postHooks, err = l.Hooks.ListHooks(ctx, blnkhooks.PostTransaction); err != nil {
			span.RecordError(err)
			logrus.WithError(err).Error("failed to list post-transaction hooks")
		}
	}
	for _, work := range postCommitWork {
		if l.Hooks != nil {
			if err := l.Hooks.ExecuteHooks(ctx, postHooks, blnkhooks.PostTransaction, work.transaction.TransactionID, work.transaction); err != nil {
				span.RecordError(err)
				logrus.WithError(err).Error("post-transaction hooks failed")
			}
		}
		l.postTransactionActions(ctx, work.transaction, work.sourceBalance, work.destinationBalance)
	}
}

func (l *Blnk) releaseLock(ctx context.Context, locker *redlock.MultiLocker) {
	ctx, span := tracer.Start(ctx, "ReleaseLock")
	defer span.End()

	// Attempt to release all locks
	if err := locker.Unlock(ctx); err != nil {
		span.RecordError(err)
		logrus.WithError(err).Error("failed to release lock")
	}
	span.AddEvent("Locks released")
}

// logAndRecordError logs an error message and records the error in the tracing span.
// It returns a formatted error message combining the provided message and the original error.
//
// Parameters:
// - span trace.Span: The tracing span to record the error.
// - msg string: The error message to log and include in the formatted error.
// - err error: The original error to be logged and recorded.
//
// Returns:
// - error: A formatted error message combining the provided message and the original error.
func (l *Blnk) logAndRecordError(span trace.Span, msg string, err error) error {
	span.RecordError(err)
	logrus.WithError(err).Error(msg)
	return fmt.Errorf("%s: %w", msg, err)
}
