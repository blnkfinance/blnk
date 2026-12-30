package blnk

import (
	"context"
	"fmt"
	"math/big"
	"strings"

	"github.com/blnkfinance/blnk/model"
)

// This shape only captures durable work with the main posting. The worker
// validates the persisted refund chain before using any original allocations.
func lineageRefundCandidate(txn *model.Transaction) bool {
	if isRefundOfParent(txn) {
		return true
	}
	// A queued execution points to its placeholder. Check the reference shape
	// here and verify the placeholder's parent and movement in the worker.
	ref, queued := strings.CutSuffix(txn.Reference, "_q")
	i := strings.LastIndex(ref, model.RefundReferenceSuffix)
	return queued && txn.ParentTransaction != "" && i > 0 && model.IsRefundReference(ref[:i], ref)
}

func sameLineageRefundMovement(left, right *model.Transaction) bool {
	return left != nil && right != nil && left.Source == right.Source && left.Destination == right.Destination &&
		left.Currency == right.Currency && left.Precision == right.Precision &&
		left.PreciseAmount != nil && right.PreciseAmount != nil && left.PreciseAmount.Cmp(right.PreciseAmount) == 0
}

// resolveLineageRefund follows the extra QUEUED original for asynchronous
// refunds. A normal payment may coincidentally end in _refund_q; its noncanonical
// parent must retain ordinary lineage processing.
func (l *Blnk) resolveLineageRefund(ctx context.Context, refund *model.Transaction) (*model.Transaction, error) {
	if refund.Status != StatusApplied || !lineageRefundCandidate(refund) {
		return nil, nil
	}
	originalID := refund.ParentTransaction
	if !isRefundOfParent(refund) {
		queued, err := l.datasource.GetTransaction(ctx, refund.ParentTransaction)
		if err != nil {
			if isTransactionLookupNotFound(err, refund.ParentTransaction) {
				return nil, nil
			}
			return nil, fmt.Errorf("failed to read queued refund: %w", err)
		}
		if queued.Status != StatusQueued || !isRefundOfParent(queued) || refund.Reference != queued.Reference+"_q" {
			return nil, nil
		}
		if !sameLineageRefundMovement(refund, queued) {
			return nil, fmt.Errorf("refund execution does not match its queued original")
		}
		originalID = queued.ParentTransaction
	}
	original, err := l.datasource.GetTransaction(ctx, originalID)
	if err != nil {
		return nil, fmt.Errorf("failed to read lineage refund original: %w", err)
	}
	if original.Status != StatusApplied || original.Source != refund.Destination || original.Destination != refund.Source ||
		original.Currency != refund.Currency || original.Precision != refund.Precision ||
		original.PreciseAmount == nil || refund.PreciseAmount == nil || refund.PreciseAmount.Sign() <= 0 ||
		original.PreciseAmount.Cmp(refund.PreciseAmount) != 0 {
		return nil, fmt.Errorf("refund does not reverse its original transaction")
	}
	return original, nil
}

// processRefundLineage restores tracked-to-untracked debits from their durable
// release movements. Settlements use their exact saved shadow commitment plan.
func (l *Blnk) processRefundLineage(ctx context.Context, refund *model.Transaction, source, destination *model.Balance) (bool, error) {
	if source == nil || source.TrackFundLineage || destination == nil || !destination.TrackFundLineage {
		return false, nil
	}
	if source.BalanceID != refund.Source || destination.BalanceID != refund.Destination {
		return true, fmt.Errorf("refund lineage balances do not match the persisted refund")
	}
	original, err := l.resolveLineageRefund(ctx, refund)
	if err != nil || original == nil {
		return false, err
	}
	initial, err := l.datasource.GetOutboxByTransactionID(ctx, original.TransactionID)
	if err != nil {
		return false, fmt.Errorf("failed to read original debit lineage: %w", err)
	}
	if initial == nil {
		releases, handled, err := l.settlementRefundReleases(ctx, original)
		if err != nil || !handled {
			return handled, err
		}
		return true, l.restoreRefundLineageReleases(ctx, refund, releases)
	}
	if initial.LineageType != model.LineageTypeDebit || initial.Inflight {
		return false, nil
	}
	if initial.SourceBalanceID != original.Source || initial.DestinationBalanceID != original.Destination {
		return true, fmt.Errorf("original lineage outbox does not match refunded debit")
	}
	if err := initialLineageStatus(initial, original.TransactionID); err != nil {
		return true, err
	}

	mappings, err := l.datasource.GetLineageMappings(ctx, original.Source)
	if err != nil {
		return true, fmt.Errorf("failed to read refunded debit mappings: %w", err)
	}
	// Validate the entire plan before the first restoration. Allocation metadata
	// on the main refund can be supplied by the caller and is never consulted.
	// Look up immutable references rather than searching by mutable _shadow_for
	// metadata, which could hide a release that must be validated here.
	releases := make([]model.Transaction, 0, len(mappings))
	seen := make(map[string]bool, len(mappings))
	total := new(big.Int)
	for _, mapping := range mappings {
		ref := releaseReference(original.Reference, mapping.Provider)
		exists, err := l.datasource.TransactionExistsByRef(ctx, ref)
		if err != nil {
			return true, fmt.Errorf("failed to locate refunded debit release: %w", err)
		}
		if !exists {
			continue
		}
		row, err := l.datasource.GetTransactionByRef(ctx, ref)
		if err != nil {
			return true, fmt.Errorf("failed to read refunded debit release: %w", err)
		}
		// Reference lookups omit precision; validate the full durable movement.
		release, err := l.datasource.GetTransaction(ctx, row.TransactionID)
		if err != nil {
			return true, fmt.Errorf("failed to read complete refunded debit release: %w", err)
		}
		provider := mapping.Provider
		if provider == "" || seen[provider] || mapping.BalanceID != original.Source || release.Status != StatusApplied ||
			release.PreciseAmount == nil || release.PreciseAmount.Sign() <= 0 ||
			release.Reference != ref || release.Precision != original.Precision {
			return true, fmt.Errorf("invalid durable release for refunded debit %s", original.TransactionID)
		}
		if err := validateLineageReleaseIdentity(release, original, &mapping); err != nil {
			return true, err
		}
		seen[provider] = true
		total.Add(total, release.PreciseAmount)
		releases = append(releases, *release)
	}
	if total.Cmp(original.PreciseAmount) > 0 {
		return true, fmt.Errorf("refunded lineage releases exceed original debit amount")
	}
	return true, l.restoreRefundLineageReleases(ctx, refund, releases)
}

func (l *Blnk) restoreRefundLineageReleases(ctx context.Context, refund *model.Transaction, releases []model.Transaction) error {
	if len(releases) == 0 {
		return nil
	}
	// Credit and debit allocation share these operation locks. Hold the whole
	// provider set so a debit cannot observe only part of a multi-provider refund.
	lockIDs := make([]string, 0, 2*len(releases))
	for _, release := range releases {
		lockIDs = append(lockIDs, release.Source, release.Destination)
	}
	locker, err := l.acquireLineageLocks(ctx, lockIDs)
	if err != nil {
		return err
	}
	defer l.releaseLock(ctx, locker)
	// Part of the original debit may have had no known provider. Restore only
	// the attributed portion instead of inventing attribution for that remainder.
	for _, release := range releases {
		if err := l.restoreRefundLineageRelease(ctx, refund, &release); err != nil {
			return err
		}
	}
	return nil
}

func refundLineageReference(refundID, releaseID string) string {
	return refundID + "_restore_" + releaseID
}

func (l *Blnk) restoreRefundLineageRelease(ctx context.Context, refund, release *model.Transaction) error {
	provider, _ := release.MetaData["_provider"].(string)
	restored := &model.Transaction{
		Source: release.Destination, Destination: release.Source,
		Reference:     refundLineageReference(refund.TransactionID, release.TransactionID),
		PreciseAmount: new(big.Int).Set(release.PreciseAmount), Precision: refund.Precision, Currency: refund.Currency,
		SkipQueue: true, AllowOverdraft: true,
		MetaData: map[string]interface{}{
			"_shadow_for": refund.TransactionID, "_refund_of": release.TransactionID,
			"_provider": provider, "_lineage_type": "refund", "_main_balance": refund.Destination,
		},
	}
	_, err := l.QueueTransaction(ctx, restored)
	if !IsDuplicateReferenceError(err) {
		return err
	}
	row, err := l.datasource.GetTransactionByRef(ctx, restored.Reference)
	if err != nil {
		return fmt.Errorf("failed to read prior refund restoration: %w", err)
	}
	prior, err := l.datasource.GetTransaction(ctx, row.TransactionID)
	if err != nil {
		return fmt.Errorf("failed to read complete prior refund restoration: %w", err)
	}
	if prior.Status != StatusApplied || prior.Source != restored.Source || prior.Destination != restored.Destination ||
		prior.Reference != restored.Reference || prior.Currency != restored.Currency || prior.Precision != restored.Precision ||
		prior.PreciseAmount == nil || prior.PreciseAmount.Cmp(restored.PreciseAmount) != 0 ||
		prior.MetaData["_shadow_for"] != refund.TransactionID || prior.MetaData["_refund_of"] != release.TransactionID ||
		prior.MetaData["_provider"] != provider || prior.MetaData["_lineage_type"] != "refund" || prior.MetaData["_main_balance"] != refund.Destination {
		return fmt.Errorf("prior refund restoration %s does not match its release", restored.Reference)
	}
	return nil
}
