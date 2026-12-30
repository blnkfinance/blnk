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
	"sync"
	"time"

	"github.com/blnkfinance/blnk/internal/hotpairs"
	"github.com/blnkfinance/blnk/model"
	"github.com/sirupsen/logrus"
)

const (
	recoveryStatusRecovered        = "recovered"
	recoveryStatusFailed           = "failed"
	recoveryStatusAlreadyProcessed = "already_processed"
)

type QueuedTransactionRecoveryProcessor struct {
	blnk                     *Blnk
	batchSize                int
	maxWorkers               int
	pollInterval             time.Duration
	stuckThreshold           time.Duration
	maxRecoveryAttempts      int
	cancel                   context.CancelFunc
	done                     chan struct{}
	running                  bool
	mu                       sync.Mutex
	processQueuedTransaction func(ctx context.Context, txn *model.Transaction, hotLane bool) (transactionExecutionResult, error)
}

// NewQueuedTransactionRecoveryProcessor creates the stuck queued-transaction recovery loop
// with conservative single-worker defaults to avoid recovery-induced lock storms.
func NewQueuedTransactionRecoveryProcessor(blnk *Blnk) *QueuedTransactionRecoveryProcessor {
	return &QueuedTransactionRecoveryProcessor{
		blnk:                     blnk,
		batchSize:                100,
		maxWorkers:               1,
		pollInterval:             30 * time.Minute,
		stuckThreshold:           2 * time.Hour,
		maxRecoveryAttempts:      3,
		processQueuedTransaction: blnk.processQueuedTransaction,
	}
}

// Start begins the background recovery loop for stuck queued transactions.
func (p *QueuedTransactionRecoveryProcessor) Start(ctx context.Context) {
	p.mu.Lock()
	if p.running {
		p.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	p.running = true
	p.cancel = cancel
	p.done = done
	p.mu.Unlock()

	go func() {
		defer func() {
			cancel()
			p.mu.Lock()
			p.running = false
			p.cancel = nil
			close(done)
			p.mu.Unlock()
		}()
		p.run(ctx)
	}()

	logrus.Info("Queued transaction recovery processor started")
}

// Stop shuts down the background recovery loop and waits for the worker goroutine to exit.
func (p *QueuedTransactionRecoveryProcessor) Stop() {
	p.mu.Lock()
	if !p.running {
		p.mu.Unlock()
		return
	}
	cancel, done := p.cancel, p.done
	cancel()
	p.mu.Unlock()

	// Wait for this generation only. Keeping running true until it exits
	// prevents a concurrent Start from overlapping an in-progress recovery.
	<-done
	logrus.Info("Queued transaction recovery processor stopped")
}

// IsRunning reports whether the recovery processor is currently active.
func (p *QueuedTransactionRecoveryProcessor) IsRunning() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.running
}

// run executes the poll loop that periodically scans for stuck queued transactions.
func (p *QueuedTransactionRecoveryProcessor) run(ctx context.Context) {
	ticker := time.NewTicker(p.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			logrus.Info("Queued transaction recovery processor context cancelled")
			return
		case <-ticker.C:
			p.processBatch(ctx)
		}
	}
}

// processBatch performs one periodic stuck-queue recovery pass using the configured threshold.
func (p *QueuedTransactionRecoveryProcessor) processBatch(ctx context.Context) {
	recovered, err := p.recoverWithThreshold(ctx, p.stuckThreshold)
	if err != nil {
		logrus.Errorf("stuck queue recovery pass recovered %d with failures: %v", recovered, err)
	}
}

// RecoverQueuedTransactions triggers an immediate recovery of stuck queued transactions
// using the provided threshold. This is exposed for the manual trigger API endpoint.
// recovered is the number of stuck rows successfully resolved; err is non-nil when
// any row in the batch could not be recovered.
func (b *Blnk) RecoverQueuedTransactions(ctx context.Context, threshold time.Duration) (int, error) {
	if threshold < 2*time.Minute {
		threshold = 2 * time.Minute
	}

	processor := NewQueuedTransactionRecoveryProcessor(b)
	return processor.recoverWithThreshold(ctx, threshold)
}

// recoverWithThreshold goes through every currently stuck transaction once, a page at a time, and
// reprocesses them serially, oldest first. The items of a queued atomic batch are recovered together.
func (p *QueuedTransactionRecoveryProcessor) recoverWithThreshold(ctx context.Context, threshold time.Duration) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	stuckTxns, err := p.blnk.datasource.GetStuckQueuedTransactions(ctx, threshold, nil, p.batchSize)
	if err != nil {
		logrus.Errorf("failed to get stuck queued transactions: %v", err)
		return 0, err
	}

	if len(stuckTxns) == 0 {
		return 0, nil
	}

	logrus.Infof("Processing %d stuck queued transactions with %d workers (threshold=%v)", len(stuckTxns), p.maxWorkers, threshold)

	var recovered, seen int
	var failures []error
	batches := make(map[string]error) // outcome of the atomic batches recovered in this pass
	for len(stuckTxns) > 0 {
		seen += len(stuckTxns)
		for _, txn := range stuckTxns {
			if err := ctx.Err(); err != nil {
				return recovered, errors.Join(append(failures, err)...)
			}
			restoreTransactionFlagsFromMetadata(txn)
			batchID, atomicItem := queuedAtomicBatchID(txn)
			atomicItem = atomicItem && txn.Status != StatusInflight
			if batchErr, done := batches[batchID]; atomicItem && done {
				// Recovering its first stuck item settled the whole batch.
				if batchErr == nil {
					recovered++
				}
				continue
			}
			err := p.processStuckTransaction(ctx, txn)
			if atomicItem {
				batches[batchID] = err
			}
			if err != nil {
				logrus.Errorf("failed to process stuck transaction %s: %v", txn.TransactionID, err)
				failures = append(failures, fmt.Errorf("%s: %w", txn.TransactionID, err))
				continue
			}
			recovered++
		}
		// Read on past this page, not from the start: transactions that failed
		// are still stuck and must not hide the ones after them. A short page is
		// not the last one, as rows with unreadable metadata are left out of it.
		stuckTxns, err = p.blnk.datasource.GetStuckQueuedTransactions(ctx, threshold, stuckTxns[len(stuckTxns)-1], p.batchSize)
		if err != nil {
			failures = append(failures, err)
			break
		}
	}

	if len(failures) > 0 {
		return recovered, fmt.Errorf("recovery failed for %d of %d stuck transactions: %w", len(failures), seen, errors.Join(failures...))
	}
	return recovered, nil
}

// processStuckTransaction replays one stuck queued transaction, preserving the existing recovery
// attempt tracking and rejection semantics while preferring the shared queued executor path.
// An item of a queued atomic bulk request is recovered together with the rest of its batch.
func (p *QueuedTransactionRecoveryProcessor) processStuckTransaction(ctx context.Context, stuckTxn *model.Transaction) error {
	restoreTransactionFlagsFromMetadata(stuckTxn)
	if stuckTxn.Status == StatusInflight {
		return p.settleOverdueHold(ctx, stuckTxn)
	}
	if batchID, ok := queuedAtomicBatchID(stuckTxn); ok {
		return p.recoverQueuedAtomicBatch(ctx, batchID)
	}
	return p.recoverStuckTransaction(ctx, stuckTxn, createQueueCopy(stuckTxn, stuckTxn.Reference))
}

// settleOverdueHold does what the hold's first timer should have done: commit what is left of it,
// or void it. A hold settled since it was read is done.
func (p *QueuedTransactionRecoveryProcessor) settleOverdueHold(ctx context.Context, hold *model.Transaction) error {
	action := InflightActionVoid
	if !hold.InflightCommitDate.IsZero() && (hold.InflightExpiryDate.IsZero() || !hold.InflightExpiryDate.Before(hold.InflightCommitDate)) {
		action = InflightActionCommit
	}
	_, err := p.blnk.applyInflightActionToLeg(ctx, hold, action, new(big.Int), InflightTimerActionID, nil)
	if err != nil && !p.blnk.isTerminalInflightError(err) {
		return err
	}
	logrus.Infof("Recovered overdue %s of inflight transaction %s", action, hold.TransactionID)
	return nil
}

// recoverQueuedAtomicBatch applies every item of a queued atomic batch that is still waiting as
// one posting, or rejects them all. Items a worker applied one by one before its task was lost
// are kept when the rest can be applied, and rolled back when it cannot. A worker that still has
// the batch's task takes the same batch lock, and whichever comes second finds the items recorded.
func (p *QueuedTransactionRecoveryProcessor) recoverQueuedAtomicBatch(ctx context.Context, batchID string) error {
	pending, err := p.blnk.datasource.GetPendingAtomicBatchTransactions(ctx, batchID)
	if err != nil {
		return err
	}
	attempts := 0
	var originals, copies []*model.Transaction
	for _, original := range pending {
		if original.Status == StatusScheduled && original.ScheduledFor.After(time.Now()) {
			continue
		}
		restoreTransactionFlagsFromMetadata(original)
		attempts = max(attempts, nextRecoveryAttempt(original))
		originals = append(originals, original)
		copies = append(copies, createQueueCopy(original, original.Reference))
	}
	if len(copies) == 0 {
		return nil
	}

	rejected := false
	err = p.blnk.ProcessQueuedAtomicBatch(ctx, batchID, copies, func(item *model.Transaction, err error) error {
		// As for a single transaction: retry what may pass, and never reject
		// for an infrastructure failure.
		if !errors.Is(err, ErrAtomicBatchFailed) && !cannotPostOnRetry(err) &&
			(attempts <= p.maxRecoveryAttempts || !IsBusinessRejection(err)) {
			return err
		}
		logrus.WithError(err).WithField("batch_id", batchID).Warnf("Rejecting stuck transaction %s of an atomic batch", item.ParentTransaction)
		rejected = true
		_, rejectErr := p.blnk.RejectTransaction(ctx, item, err.Error())
		return rejectErr
	})
	if rejected {
		return err
	}
	status := recoveryStatusRecovered
	if err != nil {
		status = recoveryStatusFailed
	}
	for _, original := range originals {
		p.updateRecoveryMetadata(ctx, original, attempts, status)
	}
	return err
}

// nextRecoveryAttempt numbers the recovery attempt about to be made.
func nextRecoveryAttempt(txn *model.Transaction) int {
	switch attempts := txn.MetaData["recovery_attempts"].(type) {
	case float64:
		return int(attempts) + 1
	case int:
		return attempts + 1
	}
	return 1
}

// cannotPostOnRetry reports a refusal that depends only on the transaction, so it is final at once.
func cannotPostOnRetry(err error) bool {
	return errors.Is(err, model.ErrOverdraftLimitExceeded) || errors.Is(err, model.ErrCurrencyMismatch) || errors.Is(err, model.ErrPrecisionMismatch) || errors.Is(err, ErrZeroAmount)
}

func (p *QueuedTransactionRecoveryProcessor) recoverStuckTransaction(ctx context.Context, stuckTxn, queueCopy *model.Transaction) error {
	attempts := nextRecoveryAttempt(stuckTxn)

	if isZeroPreciseAmount(stuckTxn) {
		logrus.Warnf("Stuck transaction %s has a zero amount, rejecting", stuckTxn.TransactionID)
		return p.rejectStuckTransaction(ctx, stuckTxn, "zero amount")
	}

	if stuckTxn.Atomic {
		if parentID, ok := stuckTxn.MetaData["QUEUED_PARENT_TRANSACTION"].(string); ok && parentID != "" {
			// A leg of an atomic split, whose legs have a task each. Redis
			// markers may expire or be lost, so use durable rejection evidence.
			rejected, err := p.blnk.datasource.BatchHasRejectedTransaction(ctx, parentID)
			if err != nil {
				return err
			}
			if rejected {
				logrus.Infof("Rejecting stuck transaction %s: an atomic sibling is REJECTED", stuckTxn.TransactionID)
				return p.rejectStuckTransaction(ctx, stuckTxn, ErrAtomicBatchFailed.Error())
			}
		}
	}

	result, err := p.tryRecordRecoveredTransaction(ctx, queueCopy)
	if err != nil {
		if isReferenceAlreadyUsedError(err) {
			logrus.Infof("Stuck transaction %s already processed (reference %s already used)", stuckTxn.TransactionID, queueCopy.Reference)
			p.updateRecoveryMetadata(ctx, stuckTxn, attempts, recoveryStatusAlreadyProcessed)
			return nil
		}
		// Same handling as the queue worker: an overdraft limit, currency or
		// precision will not change on a retry, other business failures get a
		// few, and an infrastructure failure never rejects the transaction.
		if cannotPostOnRetry(err) ||
			(attempts > p.maxRecoveryAttempts && IsBusinessRejection(err)) {
			logrus.Warnf("Stuck transaction %s cannot be posted, rejecting: %v", stuckTxn.TransactionID, err)
			return p.rejectStuckTransaction(ctx, stuckTxn, err.Error())
		}

		p.updateRecoveryMetadata(ctx, stuckTxn, attempts, recoveryStatusFailed)
		return err
	}

	if result.usedCoalescing() {
		logrus.Infof("Successfully recovered stuck transaction %s via coalesced batch", stuckTxn.TransactionID)
	} else {
		logrus.Infof("Successfully recovered stuck transaction %s via queue copy %s", stuckTxn.TransactionID, queueCopy.TransactionID)
	}
	p.updateRecoveryMetadata(ctx, stuckTxn, attempts, recoveryStatusRecovered)
	return nil
}

// rejectStuckTransaction writes a REJECTED child for a stuck QUEUED parent.
// A failed write is returned so the parent stays in the stuck set (QUEUED,
// no child) and recovery can retry. Do not metadata-exclude a parent that
// still has no terminal child: that would leave it QUEUED forever with no
// lineage and no automatic retry.
func (p *QueuedTransactionRecoveryProcessor) rejectStuckTransaction(ctx context.Context, stuckTxn *model.Transaction, reason string) error {
	rejectionCopy := createQueueCopy(stuckTxn, stuckTxn.Reference)
	_, err := p.blnk.RejectTransaction(ctx, rejectionCopy, reason)
	if err != nil {
		if isReferenceAlreadyUsedError(err) {
			return nil
		}
		logrus.Errorf("failed to reject stuck transaction %s: %v; leaving QUEUED so recovery can retry", stuckTxn.TransactionID, err)
		return err
	}
	return nil
}

// tryRecordRecoveredTransaction routes stuck-transaction replay through the shared queued
// processing path, selecting hot-lane execution when the queued metadata requires it.
func (p *QueuedTransactionRecoveryProcessor) tryRecordRecoveredTransaction(ctx context.Context, queueCopy *model.Transaction) (transactionExecutionResult, error) {
	hotLane := hotpairs.QueueLaneFromMetadata(queueCopy.MetaData) == hotpairs.LaneHot
	return p.processQueuedTransaction(ctx, queueCopy, hotLane)
}

// updateRecoveryMetadata stores recovery attempt and status information on the stuck parent
// transaction so later recovery passes can make bounded retry decisions.
func (p *QueuedTransactionRecoveryProcessor) updateRecoveryMetadata(ctx context.Context, txn *model.Transaction, attempts int, status string) {
	// Write a new map. A post-commit webhook may still be encoding the map
	// this transaction held when it was applied.
	meta := cloneMetadata(txn.MetaData)
	meta["recovery_attempts"] = attempts
	meta["recovery_status"] = status
	meta["recovery_last_attempt"] = time.Now().UTC().Format(time.RFC3339)
	txn.MetaData = meta

	if err := p.blnk.datasource.UpdateTransactionMetadata(ctx, txn.TransactionID, meta); err != nil {
		logrus.Errorf("failed to update recovery metadata for transaction %s: %v", txn.TransactionID, err)
		return
	}
}

func isReferenceAlreadyUsedError(err error) bool {
	return IsDuplicateReferenceError(err)
}

func isZeroPreciseAmount(txn *model.Transaction) bool {
	return txn != nil && txn.PreciseAmount != nil && txn.PreciseAmount.Sign() <= 0
}
