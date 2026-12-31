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
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/blnkfinance/blnk/internal/apierror"
	redlock "github.com/blnkfinance/blnk/internal/lock"
	"github.com/blnkfinance/blnk/internal/metrics"
	"github.com/blnkfinance/blnk/internal/notification"
	"github.com/blnkfinance/blnk/model"
	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

const (
	StatusInflight = "INFLIGHT"
	StatusVoid     = "VOID"
	StatusCommit   = "COMMIT"
)

// ErrInflightPending means the queued transaction has not booked its hold yet.
// Workers must retry it; another transaction's balance-level hold is not proof
// that this transaction can be settled.
var ErrInflightPending = errors.New("inflight transaction is waiting for its queued hold to be recorded")

// errInvalidQueuedCommit means a queued commit can never settle its hold.
var errInvalidQueuedCommit = errors.New("invalid queued commit")

// inflightSnapshotLimit lets parent actions read their complete candidate set
// in one PostgreSQL snapshot through the existing paginated datasource method.
const inflightSnapshotLimit = math.MaxInt32

// GetInflightTransactionsByParentID retrieves inflight transactions by their parent transaction ID.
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
func (l *Blnk) GetInflightTransactionsByParentID(ctx context.Context, parentTransactionID string, batchSize int, offset int64) ([]*model.Transaction, error) {
	ctx, span := tracer.Start(ctx, "GetInflightTransactionsByParentID")
	defer span.End()

	transactions, err := l.datasource.GetInflightTransactionsByParentID(ctx, parentTransactionID, batchSize, offset)
	if err != nil {
		span.RecordError(err)
		return nil, err
	}
	span.SetAttributes(attribute.String("parent_transaction_id", parentTransactionID))
	span.AddEvent("Inflight transactions retrieved")
	return transactions, nil
}

// IsInflightTransaction checks whether a transaction is considered "inflight" based on its status and metadata.
// A transaction is considered inflight if:
// 1. It has a status of StatusInflight, OR
// 2. It has a status of StatusQueued AND has the inflight flag set to true in its metadata
//
// Parameters:
// - transaction *model.Transaction: The transaction to check
//
// Returns:
// - bool: true if the transaction is considered inflight, false otherwise
func IsInflightTransaction(transaction *model.Transaction) bool {
	return transaction != nil && (transaction.Status == StatusInflight ||
		(transaction.Status == StatusQueued &&
			transaction.MetaData != nil &&
			transaction.MetaData["inflight"] == true))
}

func clearTerminalInflightMetadata(transaction *model.Transaction) {
	if transaction == nil || transaction.Status == StatusInflight {
		return
	}

	transaction.Inflight = false
	if transaction.MetaData != nil {
		delete(transaction.MetaData, "inflight")
	}
}

// CommitWorker processes commit transactions from the jobs channel and sends the results to the results channel.
// It starts a tracing span, processes each transaction, and records relevant events and errors.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - jobs <-chan *model.Transaction: A channel from which transactions are received for processing.
// - results chan<- BatchJobResult: A channel to which the results of the processing are sent.
// - wg *sync.WaitGroup: A wait group to synchronize the completion of the worker.
// - amount *big.Int: The amount to be processed in the transaction.
func (l *Blnk) CommitWorker(ctx context.Context, jobs <-chan *model.Transaction, results chan<- BatchJobResult, wg *sync.WaitGroup, amount *big.Int) {
	l.InflightWorker(InflightActionCommit, "")(ctx, jobs, results, wg, amount)
}

// VoidWorker processes void transactions from the jobs channel and sends the results to the results channel.
// It starts a tracing span, processes each transaction, and records relevant events and errors.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - jobs <-chan *model.Transaction: A channel from which transactions are received for processing.
// - results chan<- BatchJobResult: A channel to which the results of the processing are sent.
// - wg *sync.WaitGroup: A wait group to synchronize the completion of the worker.
// - amount *big.Int: The amount to be processed in the transaction.
func (l *Blnk) VoidWorker(ctx context.Context, jobs <-chan *model.Transaction, results chan<- BatchJobResult, wg *sync.WaitGroup, amount *big.Int) {
	l.InflightWorker(InflightActionVoid, "")(ctx, jobs, results, wg, amount)
}

// InflightActionOptions holds optional fields for an inflight commit or void.
type InflightActionOptions struct {
	// MetaData is merged onto the metadata the committed or voided child
	// inherits from the hold, with these keys winning on conflict.
	// Server-owned execution flags keep the hold's values.
	MetaData map[string]interface{}
}

// mergeInflightActionMetadata returns the metadata for a committed or voided
// child: the hold's metadata with the caller's keys merged over it. It builds
// a new map so the hold's map is left untouched. Server-owned execution flags
// keep the hold's values, the same rule UpdateTransactionMetadata applies: the
// inherited inflight flag, for one, tells prepareTransactionOutbox to skip the
// lineage the hold already recorded. Engine-owned keys follow the same rule.
func mergeInflightActionMetadata(inherited, patch map[string]interface{}) map[string]interface{} {
	if len(patch) == 0 {
		return inherited
	}
	merged := cloneMetadata(inherited)
	for k, v := range patch {
		merged[k] = v
	}
	for _, key := range slices.Concat(serverOwnedTransactionFlagKeys, engineOwnedTransactionMetadataKeys) {
		if v, ok := inherited[key]; ok {
			merged[key] = v
		} else {
			delete(merged, key)
		}
	}
	return merged
}

// InflightWorker returns a worker that commits or voids every inflight leg it
// receives. A non-empty actionID gives each leg a deterministic reference, so
// repeating the same action replays the original result instead of applying
// it again.
func (l *Blnk) InflightWorker(action, actionID string) transactionWorker {
	return l.InflightWorkerWithOptions(action, actionID, InflightActionOptions{})
}

// InflightWorkerWithOptions is InflightWorker with options, such as meta_data
// for the committed or voided children.
func (l *Blnk) InflightWorkerWithOptions(action, actionID string, opts InflightActionOptions) transactionWorker {
	return func(ctx context.Context, jobs <-chan *model.Transaction, results chan<- BatchJobResult, wg *sync.WaitGroup, amount *big.Int) {
		ctx, span := tracer.Start(ctx, "InflightWorker")
		defer span.End()

		defer wg.Done()
		for leg := range jobs {
			if !IsInflightTransaction(leg) {
				err := fmt.Errorf("transaction is not in inflight status")
				results <- BatchJobResult{Error: err}
				span.RecordError(err)
				continue
			}
			txn, err := l.applyInflightActionToLeg(ctx, leg, action, amount, actionID, opts.MetaData)
			if err != nil {
				results <- BatchJobResult{Error: err}
				span.RecordError(err)
				continue
			}
			results <- BatchJobResult{Txn: txn}
			span.AddEvent("Inflight action processed", trace.WithAttributes(
				attribute.String("action", action),
				attribute.String("transaction.id", txn.TransactionID),
			))
		}
	}
}

// releaseSingleLock releases a single distributed lock.
// This is used for operations that lock on a single key (e.g., inflight transaction operations).
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - locker *redlock.Locker: The Locker object representing the acquired lock.
func (l *Blnk) releaseSingleLock(ctx context.Context, locker *redlock.Locker) {
	ctx, span := tracer.Start(ctx, "ReleaseSingleLock")
	defer span.End()

	if err := locker.Unlock(ctx); err != nil {
		span.RecordError(err)
		logrus.WithError(err).Error("failed to release lock")
	}
	span.AddEvent("Lock released")
}

// CommitInflightTransaction commits an inflight transaction by validating and updating its amount, and finalizing the commitment.
// It starts a tracing span, fetches and validates the inflight transaction, updates the amount, and finalizes the commitment.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - transactionID string: The ID of the inflight transaction to be committed.
// - amount float64: The amount to be validated and updated in the transaction.
//
// Returns:
// - *model.Transaction: A pointer to the committed Transaction model.
// - error: An error if the transaction could not be committed.
func (l *Blnk) CommitInflightTransaction(ctx context.Context, transactionID string, amount *big.Int) (*model.Transaction, error) {
	return l.CommitInflightTransactionWithRef(ctx, transactionID, amount, "")
}

// CommitInflightTransactionWithRef commits an inflight transaction using a
// caller-supplied reference for the committed child. A non-empty reference makes
// asynq retries idempotent: a retry that re-commits the same amount collides on
// the unique reference index. An empty reference preserves the legacy behavior
// of generating a random reference.
func (l *Blnk) CommitInflightTransactionWithRef(ctx context.Context, transactionID string, amount *big.Int, reference string) (*model.Transaction, error) {
	return l.commitInflightTransaction(ctx, transactionID, amount, reference, nil)
}

func (l *Blnk) commitInflightTransaction(ctx context.Context, transactionID string, amount *big.Int, reference string, metaData map[string]interface{}) (*model.Transaction, error) {
	ctx, span := tracer.Start(ctx, "CommitInflightTransaction")
	defer span.End()

	transaction, err := l.resolveInflightTransaction(ctx, transactionID)
	if err != nil {
		return nil, err
	}
	transactionID = transaction.TransactionID
	lockKey := fmt.Sprintf("inflight-commit:%s", transactionID)
	locker := redlock.NewLocker(l.redis, lockKey, model.GenerateUUIDWithSuffix("loc"))

	err = locker.Lock(ctx, l.Config().Transaction.LockDuration)
	if err != nil {
		span.RecordError(err)
		return nil, fmt.Errorf("failed to acquire lock for inflight commit: %w", err)
	}
	defer l.releaseSingleLock(ctx, locker)

	if existing, err := l.findInflightActionByRef(ctx, transaction, InflightActionCommit, amount, reference); err != nil || existing != nil {
		if err == nil {
			if shadowErr := l.queueShadowWork(ctx, transactionID, existing, model.LineageTypeShadowCommit); shadowErr != nil {
				return existing, shadowErr
			}
		}
		return existing, err
	}

	if err := l.validateInflightTransaction(ctx, transaction); err != nil {
		span.RecordError(err)
		return nil, err
	}

	if err := l.validateAndUpdateAmount(ctx, transaction, amount); err != nil {
		span.RecordError(err)
		return nil, err
	}

	span.AddEvent("Inflight transaction committed", trace.WithAttributes(attribute.String("transaction.id", transaction.TransactionID)))
	metrics.InflightCommitTotal.Add(ctx, 1)

	committedTxn, err := l.finalizeCommitment(ctx, transaction, false, reference, metaData)
	if err != nil {
		return nil, err
	}

	if err := l.queueShadowWork(ctx, transactionID, transaction, model.LineageTypeShadowCommit); err != nil {
		logrus.WithError(err).WithField("transaction_id", transactionID).Error("failed to queue shadow commit")
	}

	return committedTxn, nil
}

func (l *Blnk) CommitInflightTransactionWithQueue(ctx context.Context, transactionID string, amount *big.Int) (*model.Transaction, error) {
	ctx, span := tracer.Start(ctx, "CommitInflightTransactionWithQueue")
	defer span.End()

	transaction, err := l.resolveInflightTransaction(ctx, transactionID)
	if err != nil {
		return nil, err
	}
	transactionID = transaction.TransactionID
	lockKey := fmt.Sprintf("inflight-commit:%s", transactionID)
	locker := redlock.NewLocker(l.redis, lockKey, model.GenerateUUIDWithSuffix("loc"))

	err = locker.Lock(ctx, l.Config().Transaction.LockDuration)
	if err != nil {
		span.RecordError(err)
		return nil, fmt.Errorf("failed to acquire lock for inflight commit: %w", err)
	}
	defer l.releaseSingleLock(ctx, locker)

	if err := l.validateInflightTransaction(ctx, transaction); err != nil {
		span.RecordError(err)
		return nil, err
	}

	if err := l.validateAndUpdateAmount(ctx, transaction, amount); err != nil {
		span.RecordError(err)
		return nil, err
	}

	span.AddEvent("Inflight transaction committed", trace.WithAttributes(attribute.String("transaction.id", transaction.TransactionID)))

	committedTxn, err := l.finalizeCommitment(ctx, transaction, true, "", nil)
	if err != nil {
		return nil, err
	}

	return committedTxn, nil
}

// recordQueuedInflightCommit revalidates legacy queued COMMIT payloads when
// they actually execute. Enqueuing a commitment does not reserve any part of
// the hold: another commitment or void may have settled it in the meantime.
// Keep the hold lock through recording so aggregate balance holds cannot let
// a stale payload spend a different transaction's reserved funds.
func (l *Blnk) recordQueuedInflightCommit(ctx context.Context, transaction *model.Transaction) (*model.Transaction, error) {
	hold, err := l.resolveInflightTransaction(ctx, transaction.ParentTransaction)
	if err != nil {
		return nil, err
	}
	// A queued commit carries a specific amount and movement, including on
	// redelivery. Check both before looking up an earlier posting by reference.
	if transaction.PreciseAmount == nil || transaction.PreciseAmount.Sign() <= 0 {
		return nil, fmt.Errorf("%w: amount must be positive", errInvalidQueuedCommit)
	}
	if transaction.ParentTransaction != hold.TransactionID || transaction.Inflight ||
		transaction.Source != hold.Source || transaction.Destination != hold.Destination ||
		transaction.Currency != hold.Currency || transaction.Precision != hold.Precision {
		return nil, fmt.Errorf("%w: it does not match its inflight transaction", errInvalidQueuedCommit)
	}
	locker := redlock.NewLocker(l.redis, "inflight-commit:"+hold.TransactionID, model.GenerateUUIDWithSuffix("loc"))
	if err := locker.Lock(ctx, l.Config().Transaction.LockDuration); err != nil {
		return nil, fmt.Errorf("failed to acquire lock for inflight commit: %w", err)
	}
	defer l.releaseSingleLock(ctx, locker)

	committed, err := l.findInflightActionByRef(ctx, hold, InflightActionCommit, transaction.PreciseAmount, transaction.Reference)
	if err != nil {
		return nil, err
	}
	if committed == nil {
		if err := l.validateInflightTransaction(ctx, hold); err != nil {
			return nil, err
		}
		if err := l.validateAndUpdateAmount(ctx, hold, transaction.PreciseAmount); err != nil {
			return nil, err
		}
		committed, err = l.RecordTransaction(ctx, transaction)
		if err != nil {
			return nil, err
		}
	}
	// The main posting may have succeeded while shadow processing or its
	// outbox write failed. Replay the idempotent shadow work using the durable
	// child's ID and amount, without applying the main movement again.
	if err := l.queueShadowWork(ctx, hold.TransactionID, committed, model.LineageTypeShadowCommit); err != nil {
		return committed, err
	}
	return committed, nil
}

// validateAndUpdateAmount validates the amount to be committed for a transaction and updates the transaction's amount.
// It orchestrates the validation and update process by calling more specialized functions.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - transaction *model.Transaction: The transaction to be validated and updated.
// - amount float64: The amount to be validated and updated in the transaction.
//
// Returns:
// - error: An error if the amount validation or update fails.
func (l *Blnk) validateAndUpdateAmount(ctx context.Context, transaction *model.Transaction, amount *big.Int) error {
	ctx, span := tracer.Start(ctx, "ValidateAndUpdateAmount")
	defer span.End()

	amountLeft, err := l.calculateRemainingAmount(ctx, transaction)
	if err != nil {
		span.RecordError(err)
		return err
	}

	if err := l.checkTransactionCommitStatus(amountLeft); err != nil {
		span.RecordError(err)
		return err
	}

	if err := l.validateRequestedAmount(transaction, amount, amountLeft); err != nil {
		span.RecordError(err)
		return err
	}

	l.updateTransactionAmount(transaction, amount, amountLeft)

	amountLeftValue := l.convertPreciseToFloat(amountLeft, transaction.Precision)
	span.AddEvent("Amount validated and updated", trace.WithAttributes(attribute.Float64("amount.left", amountLeftValue)))
	return nil
}

// checkTransactionCommitStatus checks if a transaction can be committed based on its remaining amount.
//
// Parameters:
// - amountLeft *big.Int: The remaining amount that can be committed.
//
// Returns:
// - error: An error if the transaction is already fully committed.
func (l *Blnk) checkTransactionCommitStatus(amountLeft *big.Int) error {
	if amountLeft.Cmp(big.NewInt(0)) == 0 {
		return errors.New("cannot commit. Transaction already committed")
	}
	return nil
}

// validateRequestedAmount validates that the requested amount is within allowed limits.
//
// Parameters:
// - transaction *model.Transaction: The transaction being validated.
// - amount *big.Int: The requested precise amount to commit.
// - amountLeft *big.Int: The remaining amount that can be committed.
//
// Returns:
// - error: An error if the requested amount exceeds allowed limits.
func (l *Blnk) validateRequestedAmount(transaction *model.Transaction, amount *big.Int, amountLeft *big.Int) error {
	// A missing amount has the same full-remaining meaning as zero, including
	// when an asynchronous caller reaches the synchronous settlement path.
	if amount == nil {
		return nil
	}
	if amount.Sign() < 0 {
		return fmt.Errorf("commit amount cannot be negative")
	}
	// Zero is the sentinel for "commit the full remaining amount".
	if amount.Sign() == 0 {
		return nil
	}

	requestedAmount := amount
	requestedValue := l.convertPreciseToFloat(requestedAmount, transaction.Precision)

	if requestedAmount.Cmp(transaction.PreciseAmount) > 0 {
		return fmt.Errorf("cannot commit more than the original transaction amount. Original: %s%.2f, Requested: %s%.2f",
			transaction.Currency, transaction.Amount, transaction.Currency, requestedValue)
	}

	if requestedAmount.Cmp(amountLeft) > 0 {
		amountLeftValue := l.convertPreciseToFloat(amountLeft, transaction.Precision)
		return fmt.Errorf("cannot commit more than the remaining amount. Available: %s%.2f, Requested: %s%.2f",
			transaction.Currency, amountLeftValue, transaction.Currency, requestedValue)
	}

	return nil
}

// updateTransactionAmount updates the transaction with the specified amount or the full remaining amount.
//
// Parameters:
// - transaction *model.Transaction: The transaction to update.
// - amount float64: The amount to commit (0 means commit the full remaining amount).
// - amountLeft *big.Int: The remaining amount that can be committed.
func (l *Blnk) updateTransactionAmount(transaction *model.Transaction, amount *big.Int, amountLeft *big.Int) {
	if amount != nil && amount.Sign() != 0 {
		transaction.PreciseAmount = amount
	} else {
		transaction.Amount = l.convertPreciseToFloat(amountLeft, transaction.Precision)
		transaction.PreciseAmount = amountLeft
	}
}

// convertPreciseToFloat converts a precise amount (big.Int) to a floating-point representation.
//
// Parameters:
// - preciseAmount *big.Int: The precise amount to convert.
// - precision float64: The precision factor (e.g., 100 for 2 decimal places).
//
// Returns:
// - float64: The floating-point representation of the precise amount.
func (l *Blnk) convertPreciseToFloat(preciseAmount *big.Int, precision float64) float64 {
	precisionBigInt := new(big.Float).SetFloat64(precision)
	amountFloat := new(big.Float).SetInt(preciseAmount)
	result, _ := new(big.Float).Quo(amountFloat, precisionBigInt).Float64()
	return result
}

// finalizeCommitment finalizes the commitment of a transaction by updating its status and generating new identifiers.
// It starts a tracing span, updates the transaction details, queues the transaction, and records relevant events and errors.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - transaction *model.Transaction: The transaction to be finalized.
//
// Returns:
// - *model.Transaction: A pointer to the finalized Transaction model.
// - error: An error if the transaction could not be queued.
func (l *Blnk) finalizeCommitment(ctx context.Context, transaction *model.Transaction, withQueue bool, reference string, metaData map[string]interface{}) (*model.Transaction, error) {
	ctx, span := tracer.Start(ctx, "FinalizeCommitment")
	defer span.End()

	transaction.Status = StatusCommit
	transaction.ScheduledFor = time.Time{}
	transaction.Inflight = false
	transaction.ParentTransaction = transaction.TransactionID
	transaction.CreatedAt = time.Now()
	if transaction.EffectiveDate == nil {
		transaction.EffectiveDate = &transaction.CreatedAt
	}
	transaction.TransactionID = model.GenerateUUIDWithSuffix("txn")
	if reference != "" {
		transaction.Reference = reference
	} else {
		transaction.Reference = model.GenerateUUIDWithSuffix("ref")
	}
	transaction.MetaData = mergeInflightActionMetadata(transaction.MetaData, metaData)
	transaction.Hash = transaction.HashTxn()

	if withQueue {
		if err := l.queue.Enqueue(ctx, transaction); err != nil {
			notification.NotifyError(err)
			span.RecordError(err)
			return nil, l.logAndRecordError(span, "failed to enqueue transaction", err)
		}
	} else {
		transaction, err := l.RecordTransaction(ctx, transaction)
		if err != nil {
			span.RecordError(err)
			return nil, l.logAndRecordError(span, "saving transaction to db error", err)
		}
		return transaction, nil
	}

	clearTerminalInflightMetadata(transaction)
	transaction.Status = StatusApplied

	span.AddEvent("Commitment finalized", trace.WithAttributes(attribute.String("transaction.id", transaction.TransactionID)))
	return transaction, nil
}

// VoidInflightTransaction voids an inflight transaction by validating it, calculating the remaining amount, and finalizing the void.
// It starts a tracing span, fetches and validates the inflight transaction, calculates the remaining amount, and finalizes the void.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - transactionID string: The ID of the inflight transaction to be voided.
//
// Returns:
// - *model.Transaction: A pointer to the voided Transaction model.
// - error: An error if the transaction could not be voided.
func (l *Blnk) VoidInflightTransaction(ctx context.Context, transactionID string) (*model.Transaction, error) {
	return l.VoidInflightTransactionWithRef(ctx, transactionID, "")
}

// VoidInflightTransactionWithRef voids an inflight transaction using a
// caller-supplied reference for the voided child, making asynq retries
// idempotent. An empty reference preserves the legacy random-reference behavior.
func (l *Blnk) VoidInflightTransactionWithRef(ctx context.Context, transactionID string, reference string) (*model.Transaction, error) {
	return l.voidInflightTransaction(ctx, transactionID, reference, nil)
}

func (l *Blnk) voidInflightTransaction(ctx context.Context, transactionID string, reference string, metaData map[string]interface{}) (*model.Transaction, error) {
	ctx, span := tracer.Start(ctx, "VoidInflightTransaction")
	defer span.End()

	transaction, err := l.resolveInflightTransaction(ctx, transactionID)
	if err != nil {
		return nil, err
	}
	transactionID = transaction.TransactionID
	lockKey := fmt.Sprintf("inflight-commit:%s", transactionID)
	locker := redlock.NewLocker(l.redis, lockKey, model.GenerateUUIDWithSuffix("loc"))

	err = locker.Lock(ctx, l.Config().Transaction.LockDuration)
	if err != nil {
		span.RecordError(err)
		return nil, fmt.Errorf("failed to acquire lock for inflight void: %w", err)
	}
	defer l.releaseSingleLock(ctx, locker)

	if existing, err := l.findInflightActionByRef(ctx, transaction, InflightActionVoid, nil, reference); err != nil || existing != nil {
		if err == nil {
			if shadowErr := l.queueShadowWork(ctx, transactionID, existing, model.LineageTypeShadowVoid); shadowErr != nil {
				return existing, shadowErr
			}
		}
		return existing, err
	}

	if err := l.validateInflightTransaction(ctx, transaction); err != nil {
		span.RecordError(err)
		return nil, err
	}

	amountLeft, err := l.calculateRemainingAmount(ctx, transaction)
	if err != nil {
		span.RecordError(err)
		return nil, err
	}

	if amountLeft.Cmp(big.NewInt(0)) == 0 {
		err := errors.New("cannot void. Transaction already committed")
		span.RecordError(err)
		return transaction, err
	}
	span.AddEvent("Inflight transaction voided", trace.WithAttributes(attribute.String("transaction.id", transaction.TransactionID)))
	metrics.InflightVoidTotal.Add(ctx, 1)

	voidedTxn, err := l.finalizeVoidTransaction(ctx, transaction, amountLeft, reference, metaData)
	if err != nil {
		return nil, err
	}

	if err := l.queueShadowWork(ctx, transactionID, transaction, model.LineageTypeShadowVoid); err != nil {
		logrus.WithError(err).WithField("transaction_id", transactionID).Error("failed to queue shadow void")
	}

	return voidedTxn, nil
}

// fetchAndValidateInflightTransaction fetches and validates an inflight transaction by its ID.
// It starts a tracing span, attempts to retrieve the transaction from the database or queue, and validates its status.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - transactionID string: The ID of the inflight transaction to be fetched and validated.
//
// Returns:
// - *model.Transaction: A pointer to the validated Transaction model.
// - error: An error if the transaction could not be fetched or validated.
func (l *Blnk) fetchAndValidateInflightTransaction(ctx context.Context, transactionID string) (*model.Transaction, error) {
	transaction, err := l.resolveInflightTransaction(ctx, transactionID)
	if err != nil {
		return transaction, err
	}
	return transaction, l.validateInflightTransaction(ctx, transaction)
}

// resolveInflightTransaction resolves a queued placeholder to the persisted
// hold created by its worker. The placeholder has never moved money and must
// never be used as the parent of a commit or void. Resolve before locking so
// calls through the placeholder and the hold share the same settlement lock.
func (l *Blnk) resolveInflightTransaction(ctx context.Context, transactionID string) (*model.Transaction, error) {
	ctx, span := tracer.Start(ctx, "FetchAndValidateInflightTransaction")
	defer span.End()

	var transaction *model.Transaction

	dbTransaction, err := l.datasource.GetTransaction(ctx, transactionID)
	switch {
	case err == nil:
		transaction = dbTransaction
	case isTransactionLookupNotFound(err, transactionID):
		queuedTxn, err := l.queue.GetTransactionFromQueue(transactionID)
		if err != nil {
			span.RecordError(err)
			return &model.Transaction{}, err
		}
		if queuedTxn == nil {
			err := fmt.Errorf("transaction not found")
			span.RecordError(err)
			return nil, err
		}
		transaction = queuedTxn
	default:
		span.RecordError(err)
		return &model.Transaction{}, err
	}

	if !IsInflightTransaction(transaction) {
		err := fmt.Errorf("transaction is not in inflight status")
		span.RecordError(err)
		return nil, err
	}

	if transaction.Status == StatusQueued {
		child, err := l.datasource.GetTransactionByRef(ctx, transaction.Reference+"_q")
		if err != nil {
			if classifyInflightError(err) == "NOT_FOUND" {
				return transaction, fmt.Errorf("%w: %s", ErrInflightPending, transactionID)
			}
			return nil, err
		}
		// References alone do not prove lineage: a caller may have used the
		// same suffix for an unrelated transaction.
		if child.ParentTransaction != transactionID || child.Status != StatusInflight {
			return nil, fmt.Errorf("transaction is not in inflight status")
		}
		// GetTransactionByRef omits precision; the full hold is required for
		// amount validation and for rendering the resulting settlement.
		return l.datasource.GetTransaction(ctx, child.TransactionID)
	}
	return transaction, nil
}

func isTransactionLookupNotFound(err error, transactionID string) bool {
	if errors.Is(err, sql.ErrNoRows) {
		return true
	}
	var value apierror.APIError
	if errors.As(err, &value) {
		return value.Code == apierror.ErrNotFound
	}
	var pointer *apierror.APIError
	if errors.As(err, &pointer) && pointer != nil {
		return pointer.Code == apierror.ErrNotFound
	}
	return err != nil && err.Error() == fmt.Sprintf("Transaction with ID '%s' not found", transactionID)
}

// validateInflightTransaction runs under the resolved hold's lock when settling.
// Holds are immutable rows; their commit and void children carry their state.
func (l *Blnk) validateInflightTransaction(ctx context.Context, transaction *model.Transaction) error {
	ctx, span := tracer.Start(ctx, "ValidateInflightTransaction")
	defer span.End()
	if transaction == nil || transaction.Status != StatusInflight {
		return fmt.Errorf("transaction is not in inflight status")
	}
	parentVoided, err := l.datasource.IsParentTransactionVoid(ctx, transaction.TransactionID)
	if err != nil {
		span.RecordError(err)
		return l.logAndRecordError(span, "error checking parent transaction status", err)
	}

	if parentVoided {
		err := fmt.Errorf("transaction has already been voided")
		span.RecordError(err)
		return err
	}

	span.AddEvent("Inflight transaction validated", trace.WithAttributes(attribute.String("transaction.id", transaction.TransactionID)))
	return nil
}

// calculateRemainingAmount calculates the remaining amount for an inflight transaction by subtracting the committed amount from the precise amount.
// It starts a tracing span, fetches the total committed amount, calculates the remaining amount, and records relevant events and errors.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - transaction *model.Transaction: The transaction for which to calculate the remaining amount.
//
// Returns:
// - *big.Int: The nonnegative amount of the hold still available to settle.
// - error: An error if the committed amount could not be fetched.
func (l *Blnk) calculateRemainingAmount(ctx context.Context, transaction *model.Transaction) (*big.Int, error) {
	ctx, span := tracer.Start(ctx, "CalculateRemainingAmount")
	defer span.End()

	committedAmount, err := l.datasource.GetTotalCommittedTransactions(ctx, transaction.TransactionID)
	if err != nil {
		span.RecordError(err)
		return big.NewInt(0), l.logAndRecordError(span, "error fetching committed amount", err)
	}

	remainingAmount := new(big.Int).Sub(transaction.PreciseAmount, committedAmount)
	// An overcommitted hold has nothing left to settle. A negative amount
	// would reverse the direction of a commit or increase the hold on void.
	if remainingAmount.Sign() < 0 {
		remainingAmount.SetInt64(0)
	}

	span.AddEvent("Remaining amount calculated", trace.WithAttributes(attribute.Int64("amount.remaining", remainingAmount.Int64())))
	return remainingAmount, nil
}

// finalizeVoidTransaction finalizes the voiding of a transaction by updating its status and generating new identifiers.
// It starts a tracing span, updates the transaction details, queues the transaction, and records relevant events and errors.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - transaction *model.Transaction: The transaction to be voided.
// - amountLeft int64: The remaining amount to be set in the transaction.
//
// Returns:
// - *model.Transaction: A pointer to the voided Transaction model.
// - error: An error if the transaction could not be queued.
func (l *Blnk) finalizeVoidTransaction(ctx context.Context, transaction *model.Transaction, amountLeft *big.Int, reference string, metaData map[string]interface{}) (*model.Transaction, error) {
	ctx, span := tracer.Start(ctx, "FinalizeVoidTransaction")
	defer span.End()

	transaction.Status = StatusVoid
	transaction.ScheduledFor = time.Time{}
	transaction.Inflight = false
	transaction.PreciseAmount = amountLeft
	transaction.CreatedAt = time.Now()
	if transaction.EffectiveDate == nil {
		transaction.EffectiveDate = &transaction.CreatedAt
	}
	transaction.ParentTransaction = transaction.TransactionID
	transaction.TransactionID = model.GenerateUUIDWithSuffix("txn")
	if reference != "" {
		transaction.Reference = reference
	} else {
		transaction.Reference = model.GenerateUUIDWithSuffix("ref")
	}
	transaction.MetaData = mergeInflightActionMetadata(transaction.MetaData, metaData)
	transaction.Hash = transaction.HashTxn()
	model.ApplyPrecision(transaction)

	transaction, err := l.RecordTransaction(ctx, transaction)
	if err != nil {
		span.RecordError(err)
		return nil, l.logAndRecordError(span, "saving transaction to db error", err)
	}

	span.AddEvent("Void transaction finalized", trace.WithAttributes(attribute.String("transaction.id", transaction.TransactionID)))
	return transaction, nil
}

// inflightActionReference derives the deterministic reference for a committed or
// voided leg from the action ID carried in the queued task. The same actionID
// on an asynq retry reproduces the same reference, so a re-applied leg collides
// on the unique reference index. An empty actionID yields "" (random reference).
func inflightActionReference(legTransactionID, action, actionID string) string {
	if actionID == "" {
		return ""
	}
	return fmt.Sprintf("%s_%s_%s", legTransactionID, action, actionID)
}

// isTerminalInflightError reports whether an inflight commit/void error is
// terminal — the action cannot succeed on retry and the queued task should be
// acked rather than retried.
func (l *Blnk) isTerminalInflightError(err error) bool {
	if IsDuplicateReferenceError(err) {
		return true
	}
	switch classifyInflightError(err) {
	case "ALREADY_COMMITTED", "ALREADY_VOIDED", "NOT_INFLIGHT", "INVALID_AMOUNT":
		return true
	default:
		return false
	}
}

// collectInflightLegs snapshots every candidate under a parent in one database
// query. Multiple OFFSET queries can miss a sibling if a worker rejects an
// earlier queued leg between pages. PostgreSQL gives this single query one
// consistent snapshot; the complete set was already materialized in memory by
// the callers, so it does not increase their memory requirement.
func (l *Blnk) collectInflightLegs(ctx context.Context, parentTransactionID string) ([]*model.Transaction, error) {
	return l.GetInflightTransactionsByParentID(ctx, parentTransactionID, inflightSnapshotLimit, 0)
}

// findInflightActionByRef returns the child that an earlier commit or void of
// transactionID recorded under reference, or nil if the reference is unused.
// Reusing the reference for another transaction, action or amount is a
// duplicate-reference error. A zero or nil amount means "the full remaining
// amount" and matches any earlier commit.
func (l *Blnk) findInflightActionByRef(ctx context.Context, hold *model.Transaction, action string, amount *big.Int, reference string) (*model.Transaction, error) {
	if reference == "" {
		return nil, nil
	}
	exists, err := l.datasource.TransactionExistsByRef(ctx, reference)
	if err != nil || !exists {
		return nil, err
	}
	byRef, err := l.datasource.GetTransactionByRef(ctx, reference)
	if err != nil {
		return nil, err
	}

	status := StatusApplied
	if action == InflightActionVoid {
		status = StatusVoid
	}
	// The reference projection omits precision. Verify the persisted child
	// against the hold before treating an existing payment as a replay.
	child, err := l.datasource.GetTransaction(ctx, byRef.TransactionID)
	if err != nil {
		return nil, err
	}
	if child == nil || child.ParentTransaction != hold.TransactionID || child.Reference != reference || child.Status != status ||
		child.Source != hold.Source || child.Destination != hold.Destination || child.Currency != hold.Currency || child.Precision != hold.Precision ||
		child.PreciseAmount == nil || child.PreciseAmount.Sign() <= 0 ||
		(action == InflightActionCommit && amount != nil && amount.Sign() != 0 && amount.Cmp(child.PreciseAmount) != 0) {
		return nil, fmt.Errorf("reference %s has already been used", reference)
	}
	return child, nil
}

// applyInflightActionToLeg commits or voids a single inflight leg using the
// deterministic reference derived from actionID, so repeating the same action
// replays the leg's original child instead of applying it again.
func (l *Blnk) applyInflightActionToLeg(ctx context.Context, leg *model.Transaction, action string, amount *big.Int, actionID string, metaData map[string]interface{}) (*model.Transaction, error) {
	if leg.Status == StatusQueued {
		// A child may become visible after the parent query. Resolve it before
		// choosing the reference so the next retry uses the same action key.
		var err error
		leg, err = l.resolveInflightTransaction(ctx, leg.TransactionID)
		if err != nil {
			return nil, err
		}
	}
	ref := inflightActionReference(leg.TransactionID, action, actionID)
	if action == InflightActionVoid {
		return l.voidInflightTransaction(ctx, leg.TransactionID, ref, metaData)
	}
	return l.commitInflightTransaction(ctx, leg.TransactionID, amount, ref, metaData)
}

// replayInflightAction returns the first leg's child when an earlier action
// with actionID already processed every leg under transactionID, and nil when
// any leg is still pending.
func (l *Blnk) replayInflightAction(ctx context.Context, transactionID, action string, amount *big.Int, actionID string) (*model.Transaction, error) {
	legs, err := l.collectInflightLegs(ctx, transactionID)
	if err != nil {
		return nil, err
	}
	var first *model.Transaction
	for _, leg := range legs {
		ref := inflightActionReference(leg.TransactionID, action, actionID)
		txn, err := l.findInflightActionByRef(ctx, leg, action, amount, ref)
		if err != nil || txn == nil {
			return nil, err
		}
		if first == nil {
			first = txn
		}
	}
	return first, nil
}

// RunInflightActionByParent commits or voids every inflight leg under a parent
// transaction — the same expansion the synchronous endpoint performs — and is
// the queued worker's entrypoint.
//
// retryable is true when at least one leg failed with a transient error (lock
// contention, fetch failure, not-yet-visible), so the asynq task should retry;
// already-finalized legs are terminal, skipped, and never block the ack.
func (l *Blnk) RunInflightActionByParent(ctx context.Context, parentTransactionID, action string, amount *big.Int, actionID string) (retryable bool, err error) {
	return l.RunInflightActionByParentWithOptions(ctx, parentTransactionID, action, amount, actionID, InflightActionOptions{})
}

// RunInflightActionByParentWithOptions is RunInflightActionByParent with
// options, such as meta_data for the committed or voided children.
func (l *Blnk) RunInflightActionByParentWithOptions(ctx context.Context, parentTransactionID, action string, amount *big.Int, actionID string, opts InflightActionOptions) (retryable bool, err error) {
	ctx, span := tracer.Start(ctx, "RunInflightActionByParent")
	defer span.End()

	legs, err := l.collectInflightLegs(ctx, parentTransactionID)
	if err != nil {
		span.RecordError(err)
		return true, err // a fetch failure is transient
	}
	if len(legs) == 0 {
		// Nothing inflight under this parent: already finalized or never existed.
		span.AddEvent("No inflight legs to process")
		return false, nil
	}

	var applied, skipped int
	var lastTransientErr error
	for _, leg := range legs {
		switch _, err := l.applyInflightActionToLeg(ctx, leg, action, amount, actionID, opts.MetaData); {
		case err == nil:
			applied++
		case l.isTerminalInflightError(err):
			// Expected on a retry once a leg is already finalized; benign.
			skipped++
			logrus.WithFields(logrus.Fields{
				"transaction_id": leg.TransactionID,
				"reason":         classifyInflightError(err),
			}).Debug("inflight leg already finalized; skipping (idempotent)")
		default:
			span.RecordError(err)
			lastTransientErr = err
		}
	}

	if lastTransientErr != nil {
		return true, lastTransientErr
	}

	logrus.WithFields(logrus.Fields{
		"parent_transaction_id": parentTransactionID,
		"action":                action,
		"applied":               applied,
		"skipped":               skipped,
	}).Info("inflight action processed")
	return false, nil
}

// preValidateInflightAction performs the read-only checks an inflight commit/void
// would perform, without mutating or persisting anything. It lets the API reject
// an obviously-invalid request (not inflight, already finalized, amount too high)
// synchronously before enqueuing, while the worker remains the authority.
//
// When transactionID is a multi-source / multi-destination parent or a bulk
// batch_id, there is often no INFLIGHT row for that id itself — only child legs.
// Sync commit already expands via GetInflightTransactionsByParentID; this
// pre-check does the same so queued commit does not 404 on a valid parent.
func (l *Blnk) preValidateInflightAction(ctx context.Context, transactionID, action string, amount *big.Int) (*model.Transaction, error) {
	transaction, err := l.fetchAndValidateInflightTransaction(ctx, transactionID)
	if err == nil {
		return l.validateInflightActionAmount(ctx, transaction, action, amount)
	}

	pending := errors.Is(err, ErrInflightPending)
	if !pending && !shouldExpandInflightParent(err) {
		return nil, err
	}

	legs, legErr := l.collectInflightLegs(ctx, transactionID)
	if legErr != nil {
		return nil, legErr
	}
	if pending && !hasBookedInflightLeg(legs) {
		// The hold is still queued. Do not enqueue a commit or void: the
		// caller retries after the worker books it.
		return nil, err
	}
	if len(legs) == 0 {
		return nil, err
	}

	remaining, remErr := l.anyInflightLegRemaining(ctx, legs)
	if remErr != nil {
		return nil, remErr
	}
	if !remaining {
		if action == InflightActionVoid {
			return nil, errors.New("cannot void. Transaction already committed")
		}
		return nil, errors.New("cannot commit. Transaction already committed")
	}

	// Response stand-in: first leg's fields, but the id the client committed
	// against (parent / batch id) so the queued payload matches the request.
	representative := *legs[0]
	representative.TransactionID = transactionID
	return &representative, nil
}

// hasBookedInflightLeg reports whether any collected leg has reached INFLIGHT.
// Queued placeholders are included in the parent snapshot so a worker can wait
// for them, but an API commit or void must not be accepted until a hold exists.
func hasBookedInflightLeg(legs []*model.Transaction) bool {
	for _, leg := range legs {
		if leg != nil && leg.Status == StatusInflight {
			return true
		}
	}
	return false
}

// shouldExpandInflightParent reports whether a fetch/validate failure should
// fall back to looking up inflight legs under transactionID as a parent.
func shouldExpandInflightParent(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, sql.ErrNoRows) {
		return true
	}
	switch classifyInflightError(err) {
	case "NOT_FOUND", "NOT_INFLIGHT":
		return true
	default:
		return false
	}
}

// anyInflightLegRemaining reports whether at least one leg still has an
// uncommitted amount left.
func (l *Blnk) anyInflightLegRemaining(ctx context.Context, legs []*model.Transaction) (bool, error) {
	for _, leg := range legs {
		amountLeft, err := l.calculateRemainingAmount(ctx, leg)
		if err != nil {
			return false, err
		}
		if amountLeft.Sign() != 0 {
			return true, nil
		}
	}
	return false, nil
}

// validateInflightActionAmount runs the single-transaction amount checks used
// when the commit/void target is itself an INFLIGHT row.
func (l *Blnk) validateInflightActionAmount(ctx context.Context, transaction *model.Transaction, action string, amount *big.Int) (*model.Transaction, error) {
	amountLeft, err := l.calculateRemainingAmount(ctx, transaction)
	if err != nil {
		return nil, err
	}

	if err := l.checkTransactionCommitStatus(amountLeft); err != nil {
		return nil, err
	}

	if action == InflightActionCommit && amount != nil {
		if err := l.validateRequestedAmount(transaction, amount, amountLeft); err != nil {
			return nil, err
		}
	}

	return transaction, nil
}

// QueueInflightAction pre-validates a commit/void and enqueues it for the worker.
// It returns the still-inflight parent transaction (for the API response) with
// queued set, and ErrInflightActionQueued if an action for the same transaction
// is already queued.
//
// A non-empty reference is the action's idempotency key. When an earlier action
// with that reference already processed every leg, nothing is queued and the
// original child is returned with queued unset; reusing it for a different
// action or amount is a duplicate-reference error.
func (l *Blnk) QueueInflightAction(ctx context.Context, transactionID string, amount *big.Int, action, reference string) (txn *model.Transaction, queued bool, err error) {
	return l.QueueInflightActionWithOptions(ctx, transactionID, amount, action, reference, InflightActionOptions{})
}

// QueueInflightActionWithOptions is QueueInflightAction with options, such as
// meta_data for the committed or voided children. The options travel with the
// queued task.
func (l *Blnk) QueueInflightActionWithOptions(ctx context.Context, transactionID string, amount *big.Int, action, reference string, opts InflightActionOptions) (txn *model.Transaction, queued bool, err error) {
	ctx, span := tracer.Start(ctx, "QueueInflightAction")
	defer span.End()

	actionID := reference
	if actionID != "" {
		replayed, err := l.replayInflightAction(ctx, transactionID, action, amount, actionID)
		if err != nil || replayed != nil {
			return replayed, false, err
		}
	} else {
		actionID = model.GenerateUUIDWithSuffix("act")
	}

	transaction, err := l.preValidateInflightAction(ctx, transactionID, action, amount)
	if err != nil {
		span.RecordError(err)
		return nil, false, err
	}

	preciseAmount := "0"
	if amount != nil {
		preciseAmount = amount.String()
	}

	payload := InflightActionPayload{
		TransactionID: transactionID,
		Action:        action,
		PreciseAmount: preciseAmount,
		ActionID:      actionID,
		MetaData:      opts.MetaData,
	}
	if err := l.queue.EnqueueInflightAction(ctx, payload); err != nil {
		span.RecordError(err)
		return nil, false, err
	}

	return transaction, true, nil
}

// BulkInflightAction discriminates between the two operations supported by
// BulkInflightUpdate.
type BulkInflightAction int

const (
	BulkInflightVoid BulkInflightAction = iota
	BulkInflightCommit
)

// BulkInflightItem is the internal per-item shape consumed by
// BulkInflightUpdate. For void calls only TransactionID is used.
type BulkInflightItem struct {
	TransactionID string
	Amount        *big.Int
}

// BulkInflightOutcome is the per-item outcome from BulkInflightUpdate.
// On success Err is nil; on failure Code carries a stable classification
// (see classifyInflightError) and Err preserves the original message.
type BulkInflightOutcome struct {
	TransactionID string
	Txn           *model.Transaction
	Err           error
	Code          string
}

// classifyInflightError maps the unstructured errors emitted by
// CommitInflightTransaction / VoidInflightTransaction to stable codes so
// bulk callers can branch on them programmatically instead of regex-matching
// human-readable messages.
//
// Codes are intentionally action-agnostic where possible. ALREADY_VOIDED and
// ALREADY_COMMITTED are reported as observed — a void on an already-committed
// txn surfaces ALREADY_COMMITTED, and vice versa.
// ClassifyInflightError maps an inflight commit/void error to a stable code
// (see classifyInflightError) so callers outside this package — e.g. the queued
// bulk API path — can report per-item codes without regex-matching messages.
func ClassifyInflightError(err error) string {
	return classifyInflightError(err)
}

func classifyInflightError(err error) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	switch {
	case errors.Is(err, ErrInflightPending):
		return "PENDING"
	case strings.Contains(msg, "transaction not found"),
		strings.Contains(msg, "no rows in result set"),
		strings.Contains(msg, "not found"):
		return "NOT_FOUND"
	case strings.Contains(msg, "has already been voided"):
		return "ALREADY_VOIDED"
	case strings.Contains(msg, "Transaction already committed"),
		strings.Contains(msg, "cannot void. Transaction already committed"):
		return "ALREADY_COMMITTED"
	case strings.Contains(msg, "not in inflight status"):
		return "NOT_INFLIGHT"
	case strings.Contains(msg, "cannot commit more than"):
		return "INVALID_AMOUNT"
	case strings.Contains(msg, "failed to acquire lock"):
		return "LOCKED"
	default:
		return "INTERNAL_ERROR"
	}
}

// BulkInflightUpdate voids or commits a list of independently-created
// inflight transactions in parallel.
//
// Each id is processed in its own goroutine via a worker pool of size
// `maxWorkers` (clamped to [1, 16]). Per-item failures are reported in the
// returned result slice and do not abort the rest of the batch; the returned
// error is non-nil only for input validation failures (empty list, too many
// items).
//
// Idempotency: bulk has no batch-wide idempotency key. Retries that include
// already-processed ids will see those ids surface as ALREADY_VOIDED /
// ALREADY_COMMITTED, which callers should treat as success-equivalent for
// retry semantics.
//
// Results are returned in the same order as the input.
func (l *Blnk) BulkInflightUpdate(ctx context.Context, action BulkInflightAction, items []BulkInflightItem, maxWorkers int) ([]BulkInflightOutcome, error) {
	if len(items) == 0 {
		return nil, errors.New("transaction_ids cannot be empty")
	}
	if maxWorkers < 1 {
		maxWorkers = 4
	}
	if maxWorkers > 16 {
		maxWorkers = 16
	}
	if maxWorkers > len(items) {
		maxWorkers = len(items)
	}

	results := make([]BulkInflightOutcome, len(items))
	type job struct {
		idx  int
		item BulkInflightItem
	}
	jobs := make(chan job, len(items))
	for i, it := range items {
		jobs <- job{idx: i, item: it}
	}
	close(jobs)

	var wg sync.WaitGroup
	for w := 0; w < maxWorkers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				var txn *model.Transaction
				var err error
				switch action {
				case BulkInflightCommit:
					txn, err = l.CommitInflightTransaction(ctx, j.item.TransactionID, j.item.Amount)
				case BulkInflightVoid:
					txn, err = l.VoidInflightTransaction(ctx, j.item.TransactionID)
				default:
					err = fmt.Errorf("unknown bulk inflight action: %d", action)
				}
				results[j.idx] = BulkInflightOutcome{
					TransactionID: j.item.TransactionID,
					Txn:           txn,
					Err:           err,
					Code:          classifyInflightError(err),
				}
			}
		}()
	}
	wg.Wait()
	return results, nil
}
