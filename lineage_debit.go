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
	"fmt"
	"math/big"

	redlock "github.com/blnkfinance/blnk/internal/lock"
	"github.com/blnkfinance/blnk/model"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

func (l *Blnk) processLineageDebit(ctx context.Context, txn *model.Transaction, sourceBalance, destinationBalance *model.Balance) error {
	ctx, span := tracer.Start(ctx, "ProcessLineageDebit")
	defer span.End()

	// Get mappings first (before locking) to know which shadow balances we need
	mappings, err := l.datasource.GetLineageMappings(ctx, sourceBalance.BalanceID)
	if err != nil {
		return fmt.Errorf("failed to get lineage mappings: %w", err)
	}

	if len(mappings) == 0 {
		// Check if there are pending credit outbox entries for this balance
		// If so, retry later after those credits are processed
		hasPending, err := l.datasource.HasPendingCreditOutbox(ctx, sourceBalance.BalanceID)
		if err != nil {
			return fmt.Errorf("failed to check pending credit outbox for balance %s: %w", sourceBalance.BalanceID, err)
		}
		if hasPending {
			return fmt.Errorf("pending credit outbox entries exist for balance %s, retry later", sourceBalance.BalanceID)
		}
		return nil
	}

	// Lock the actual movement endpoints recorded for each provider.
	lockKeys := make([]string, 0, 2*len(mappings))
	for _, m := range mappings {
		lockKeys = append(lockKeys, m.ShadowBalanceID, m.AggregateBalanceID)
	}

	// Pre-create destination lineage balances (if destination tracks lineage) BEFORE acquiring locks
	var destLineageBalances map[string]model.LineageMapping
	if destinationBalance != nil && destinationBalance.TrackFundLineage && destinationBalance.IdentityID != "" {
		destLineageBalances, err = l.prepareDestinationLineageBalances(ctx, mappings, destinationBalance)
		if err != nil {
			return fmt.Errorf("failed to prepare destination lineage balances: %w", err)
		}
		for _, info := range destLineageBalances {
			lockKeys = append(lockKeys, info.ShadowBalanceID)
			lockKeys = append(lockKeys, info.AggregateBalanceID)
		}
	}

	locker, err := l.acquireLineageLocks(ctx, lockKeys)
	if err != nil {
		span.RecordError(err)
		return err
	}
	defer l.releaseLock(ctx, locker)

	priorAllocations, remaining, err := l.priorLineageReleases(ctx, txn, mappings)
	if err != nil {
		return err
	}

	// A release and its destination receive are separate database commits.
	// Repair the receive (and mapping) from the persisted release amount before
	// deciding whether this debit has any funds left to release.
	releasedShadows := make(map[string]bool, len(priorAllocations))
	for _, alloc := range priorAllocations {
		releasedShadows[alloc.BalanceID] = true
		mapping := l.findMappingByShadowID(mappings, alloc.BalanceID)
		if err := l.processDestinationLineage(ctx, txn, alloc, mapping, sourceBalance, destinationBalance, destLineageBalances); err != nil {
			return fmt.Errorf("failed to repair destination lineage: %w", err)
		}
	}
	if remaining.Sign() <= 0 {
		l.updateFundAllocationMetadata(ctx, txn, priorAllocations, mappings)
		span.AddEvent("Lineage debit already fully released; destination lineage repaired")
		return nil
	}

	// Each provider has one stable release reference. Exclude providers already
	// released, including those with funds left after a proportional allocation.
	pendingMappings := make([]model.LineageMapping, 0, len(mappings))
	for _, mapping := range mappings {
		if !releasedShadows[mapping.ShadowBalanceID] {
			pendingMappings = append(pendingMappings, mapping)
		}
	}
	sources, err := l.getLineageSources(ctx, pendingMappings)
	if err != nil {
		return fmt.Errorf("failed to get lineage sources: %w", err)
	}
	allocations := l.calculateAllocation(sources, remaining, sourceBalance.AllocationStrategy)

	if err := l.processAllocations(ctx, txn, allocations, mappings, sourceBalance, destinationBalance, destLineageBalances); err != nil {
		return err
	}
	l.updateFundAllocationMetadata(ctx, txn, append(priorAllocations, allocations...), mappings)

	span.AddEvent("Lineage debit processed", trace.WithAttributes(attribute.Int("allocations", len(allocations))))
	return nil
}

// releaseReference and receiveReference build a provider's shadow transaction
// references, keyed on the parent reference and provider so they are stable
// across retries.
func releaseReference(parentRef, provider string) string {
	return fmt.Sprintf("%s_release_%s", parentRef, provider)
}

func receiveReference(parentRef, provider string) string {
	return fmt.Sprintf("%s_receive_%s", parentRef, provider)
}

// remainingDebitAmount returns the original debit amount minus any releases
// already persisted for this transaction's providers.
func (l *Blnk) remainingDebitAmount(ctx context.Context, txn *model.Transaction, mappings []model.LineageMapping) (*big.Int, error) {
	_, remaining, err := l.priorLineageReleases(ctx, txn, mappings)
	return remaining, err
}

// priorLineageReleases returns durable provider allocations so retries can
// finish their receives without reallocating or releasing the same funds again.
func (l *Blnk) priorLineageReleases(ctx context.Context, txn *model.Transaction, mappings []model.LineageMapping) ([]Allocation, *big.Int, error) {
	var allocations []Allocation
	released := big.NewInt(0)
	for _, m := range mappings {
		ref := releaseReference(txn.Reference, m.Provider)
		exists, err := l.datasource.TransactionExistsByRef(ctx, ref)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to check release idempotency: %w", err)
		}
		if !exists {
			continue
		}
		prior, err := l.datasource.GetTransactionByRef(ctx, ref)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to load prior release %s: %w", ref, err)
		}
		if prior.PreciseAmount == nil || prior.PreciseAmount.Sign() <= 0 {
			return nil, nil, fmt.Errorf("invalid amount in prior release %s", ref)
		}
		if prior.Status != StatusApplied && prior.Status != StatusInflight && prior.Status != StatusCommit {
			return nil, nil, fmt.Errorf("prior release %s has not been applied: %s", ref, prior.Status)
		}
		if err := validateLineageReleaseIdentity(&prior, txn, &m); err != nil {
			return nil, nil, err
		}
		released.Add(released, prior.PreciseAmount)
		allocations = append(allocations, Allocation{BalanceID: m.ShadowBalanceID, Amount: new(big.Int).Set(prior.PreciseAmount)})
	}
	remaining := new(big.Int).Sub(txn.PreciseAmount, released)
	if remaining.Sign() < 0 {
		return nil, nil, fmt.Errorf("prior lineage releases exceed debit amount for %s", txn.Reference)
	}
	return allocations, remaining, nil
}

// A reference collision alone does not prove this debit released its funds.
// Verify the persisted movement and lineage metadata before counting its amount
// or using it to repair a destination receive.
func validateLineageReleaseIdentity(prior, txn *model.Transaction, mapping *model.LineageMapping) error {
	if prior.Source != mapping.AggregateBalanceID || prior.Destination != mapping.ShadowBalanceID ||
		prior.Currency != txn.Currency || prior.MetaData["_shadow_for"] != txn.TransactionID ||
		prior.MetaData["_provider"] != mapping.Provider || prior.MetaData["_lineage_type"] != "release" ||
		prior.MetaData["_main_balance"] != mapping.BalanceID {
		return fmt.Errorf("prior release for provider %s does not match lineage debit", mapping.Provider)
	}
	return nil
}

// prepareDestinationLineageBalances pre-creates destination shadow and aggregate balances for all providers.
// This is called BEFORE acquiring locks to avoid nested lock acquisition deadlocks.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - mappings []model.LineageMapping: The source lineage mappings (one per provider).
// - destinationBalance *model.Balance: The destination balance.
//
// Returns:
// - map[string]model.LineageMapping: Map of provider to destination lineage balances.
// - error: An error if any balance could not be created.
func (l *Blnk) prepareDestinationLineageBalances(ctx context.Context, mappings []model.LineageMapping, destinationBalance *model.Balance) (map[string]model.LineageMapping, error) {
	existing, err := l.datasource.GetLineageMappings(ctx, destinationBalance.BalanceID)
	if err != nil {
		return nil, err
	}
	result := make(map[string]model.LineageMapping, len(mappings))

	for _, mapping := range mappings {
		destMapping, err := l.resolveDestinationMapping(ctx, destinationBalance, mapping.Provider, existing)
		if err != nil {
			return nil, fmt.Errorf("failed to prepare destination lineage for provider %s: %w", mapping.Provider, err)
		}
		result[mapping.Provider] = destMapping
	}

	return result, nil
}

// acquireLineageLocks acquires distributed locks for multiple shadow balances using MultiLocker.
// MultiLocker handles sorting (prevents deadlock) and deduplication automatically.
// This is used for both credit and debit lineage processing to prevent race conditions.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - balanceIDs []string: The balance IDs to lock.
//
// Returns:
// - *redlock.MultiLocker: The acquired multi-lock.
// - error: An error if the locks could not be acquired.
func (l *Blnk) acquireLineageLocks(ctx context.Context, balanceIDs []string) (*redlock.MultiLocker, error) {
	// Prefix all keys to avoid collision with main transaction locks
	lockKeys := make([]string, 0, len(balanceIDs))
	for _, id := range balanceIDs {
		lockKeys = append(lockKeys, fmt.Sprintf("lineage:%s", id))
	}

	// MultiLocker handles deduplication and sorts keys lexicographically
	locker := redlock.NewMultiLocker(l.redis, lockKeys, model.GenerateUUIDWithSuffix("loc"))

	err := locker.Lock(ctx, l.Config().Transaction.LockDuration)
	if err != nil {
		return nil, fmt.Errorf("failed to acquire lineage locks: %w", err)
	}

	return locker, nil
}

// processAllocations processes fund allocations by queuing release and receive transactions.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - txn *model.Transaction: The original transaction.
// - allocations []Allocation: The calculated allocations.
// - mappings []model.LineageMapping: The lineage mappings.
// - sourceBalance *model.Balance: The source balance.
// - destinationBalance *model.Balance: The destination balance.
// - destLineageBalances map[string]model.LineageMapping: Pre-created destination lineage balances (may be nil).
func (l *Blnk) processAllocations(ctx context.Context, txn *model.Transaction, allocations []Allocation, mappings []model.LineageMapping, sourceBalance, destinationBalance *model.Balance, destLineageBalances map[string]model.LineageMapping) error {
	for _, alloc := range allocations {
		if alloc.Amount.Cmp(big.NewInt(0)) == 0 {
			continue
		}

		mapping := l.findMappingByShadowID(mappings, alloc.BalanceID)
		if mapping == nil {
			continue
		}

		exists, err := l.datasource.TransactionExistsByRef(ctx, releaseReference(txn.Reference, mapping.Provider))
		if err != nil {
			return fmt.Errorf("failed to check release idempotency: %w", err)
		}
		if exists {
			prior, err := l.datasource.GetTransactionByRef(ctx, releaseReference(txn.Reference, mapping.Provider))
			if err != nil {
				return fmt.Errorf("failed to load prior release: %w", err)
			}
			if prior.PreciseAmount == nil || prior.PreciseAmount.Sign() <= 0 {
				return fmt.Errorf("invalid amount in prior release for provider %s", mapping.Provider)
			}
			if prior.Status != StatusApplied && prior.Status != StatusInflight && prior.Status != StatusCommit {
				return fmt.Errorf("prior release for provider %s has not been applied", mapping.Provider)
			}
			if prior.PreciseAmount.Cmp(alloc.Amount) != 0 {
				return fmt.Errorf("prior release amount changed for provider %s; retry lineage debit", mapping.Provider)
			}
			if err := validateLineageReleaseIdentity(&prior, txn, mapping); err != nil {
				return err
			}
		} else if err := l.queueReleaseTransaction(ctx, txn, alloc, mapping, sourceBalance); err != nil {
			return fmt.Errorf("failed to queue release transaction: %w", err)
		}

		if err := l.processDestinationLineage(ctx, txn, alloc, mapping, sourceBalance, destinationBalance, destLineageBalances); err != nil {
			return fmt.Errorf("failed to process destination lineage: %w", err)
		}
	}
	return nil
}

// queueReleaseTransaction queues a transaction to release funds from the aggregate balance back to a shadow balance.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - txn *model.Transaction: The original transaction.
// - alloc Allocation: The allocation details.
// - mapping *model.LineageMapping: The lineage mapping for the provider.
// - sourceBalance *model.Balance: The source balance.
// - index int: The allocation index for reference uniqueness.
//
// Returns:
// - error: An error if the transaction could not be queued.
func (l *Blnk) queueReleaseTransaction(ctx context.Context, txn *model.Transaction, alloc Allocation, mapping *model.LineageMapping, sourceBalance *model.Balance) error {
	releaseTxn := &model.Transaction{
		Source:        mapping.AggregateBalanceID,
		Destination:   alloc.BalanceID,
		PreciseAmount: new(big.Int).Set(alloc.Amount),
		Currency:      sourceBalance.Currency,
		Precision:     txn.Precision,
		Reference:     releaseReference(txn.Reference, mapping.Provider),
		Description:   fmt.Sprintf("Release %s funds", mapping.Provider),
		MetaData: map[string]interface{}{
			"_shadow_for":   txn.TransactionID,
			"_provider":     mapping.Provider,
			"_lineage_type": "release",
			"_main_balance": sourceBalance.BalanceID,
			"_allocation":   sourceBalance.AllocationStrategy,
		},
		SkipQueue: true,
		Inflight:  txn.Inflight,
	}

	_, err := l.QueueTransaction(ctx, releaseTxn)
	return err
}

// processDestinationLineage processes lineage tracking for the destination balance when it also tracks fund lineage.
// Uses pre-created destination balances to avoid nested lock acquisition (locks are already held by caller).
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - txn *model.Transaction: The original transaction.
// - alloc Allocation: The allocation details.
// - mapping *model.LineageMapping: The lineage mapping for the provider.
// - sourceBalance *model.Balance: The source balance.
// - destinationBalance *model.Balance: The destination balance.
// - destLineageBalances map[string]model.LineageMapping: Pre-created destination lineage balances (may be nil).
// - index int: The allocation index for reference uniqueness.
//
// Returns:
// - error: An error if destination lineage processing fails.
func (l *Blnk) processDestinationLineage(ctx context.Context, txn *model.Transaction, alloc Allocation, mapping *model.LineageMapping, sourceBalance, destinationBalance *model.Balance, destLineageBalances map[string]model.LineageMapping) error {
	if destinationBalance == nil || !destinationBalance.TrackFundLineage || destinationBalance.IdentityID == "" {
		return nil
	}

	// Use pre-created destination balances (locks already held by caller)
	if destLineageBalances == nil {
		return fmt.Errorf("destination lineage balances were not prepared")
	}

	destMapping, ok := destLineageBalances[mapping.Provider]
	if !ok {
		return fmt.Errorf("destination lineage balances missing for provider %s", mapping.Provider)
	}

	if err := l.queueReceiveTransaction(ctx, txn, alloc, destMapping, sourceBalance, destinationBalance); err != nil {
		return fmt.Errorf("failed to queue receive transaction: %w", err)
	}

	if err := l.datasource.UpsertLineageMapping(ctx, destMapping); err != nil {
		return fmt.Errorf("failed to upsert destination lineage mapping: %w", err)
	}

	return nil
}

// queueReceiveTransaction queues a transaction to receive funds into the destination's shadow balance.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - txn *model.Transaction: The original transaction.
// - alloc Allocation: The allocation details.
// - mapping model.LineageMapping: The receiving provider mapping.
// - sourceBalance *model.Balance: The source balance.
// - destinationBalance *model.Balance: The destination balance.
//
// Returns:
// - error: An error if the transaction could not be queued.
func (l *Blnk) queueReceiveTransaction(ctx context.Context, txn *model.Transaction, alloc Allocation, mapping model.LineageMapping, sourceBalance, destinationBalance *model.Balance) error {
	receiveTxn := &model.Transaction{
		Source:        mapping.ShadowBalanceID,
		Destination:   mapping.AggregateBalanceID,
		PreciseAmount: new(big.Int).Set(alloc.Amount),
		Currency:      destinationBalance.Currency,
		Precision:     txn.Precision,
		Reference:     receiveReference(txn.Reference, mapping.Provider),
		Description:   fmt.Sprintf("Receive %s funds", mapping.Provider),
		MetaData: map[string]interface{}{
			"_shadow_for":   txn.TransactionID,
			"_provider":     mapping.Provider,
			"_lineage_type": "receive",
			"_main_balance": destinationBalance.BalanceID,
			"_from_balance": sourceBalance.BalanceID,
		},
		AllowOverdraft: true,
		SkipQueue:      true,
		Inflight:       txn.Inflight,
	}

	_, err := l.QueueTransaction(ctx, receiveTxn)
	if IsDuplicateReferenceError(err) {
		prior, readErr := l.datasource.GetTransactionByRef(ctx, receiveTxn.Reference)
		if readErr != nil {
			return fmt.Errorf("failed to load prior receive: %w", readErr)
		}
		// Only the matching durable receive satisfies this retry. A collision
		// with an unrelated or rejected transaction must not complete the outbox.
		if prior.Source != receiveTxn.Source || prior.Destination != receiveTxn.Destination ||
			prior.Currency != receiveTxn.Currency || prior.PreciseAmount == nil ||
			prior.PreciseAmount.Cmp(alloc.Amount) != 0 || prior.MetaData["_shadow_for"] != txn.TransactionID ||
			(prior.Status != StatusApplied && prior.Status != StatusInflight && prior.Status != StatusCommit) {
			return fmt.Errorf("prior receive %s does not match lineage allocation", receiveTxn.Reference)
		}
		return nil
	}
	return err
}

// updateFundAllocationMetadata updates the transaction metadata with fund allocation details.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - txn *model.Transaction: The transaction to update.
// - allocations []Allocation: The calculated allocations.
// - mappings []model.LineageMapping: The lineage mappings.
