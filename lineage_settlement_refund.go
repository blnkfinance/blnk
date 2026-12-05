package blnk

import (
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"sort"

	"github.com/blnkfinance/blnk/model"
)

// settlementRefundReleases identifies the APPLIED provider movements belonging
// to this one main commitment. Current balances and caller-supplied allocation
// metadata cannot reconstruct a partial commitment after later settlements.
func (l *Blnk) settlementRefundReleases(ctx context.Context, commit *model.Transaction) ([]model.Transaction, bool, error) {
	if commit.ParentTransaction == "" {
		return nil, false, nil
	}
	hold, err := l.datasource.GetTransaction(ctx, commit.ParentTransaction)
	if err != nil {
		if isTransactionLookupNotFound(err, commit.ParentTransaction) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("failed to read refunded commitment's hold: %w", err)
	}
	if hold == nil || hold.Status != StatusInflight {
		return nil, false, nil
	}
	if hold.TransactionID != commit.ParentTransaction || commit.Status != StatusApplied ||
		commit.Source != hold.Source || commit.Destination != hold.Destination ||
		commit.Currency != hold.Currency || commit.Precision != hold.Precision ||
		commit.PreciseAmount == nil || commit.PreciseAmount.Sign() <= 0 ||
		hold.PreciseAmount == nil || commit.PreciseAmount.Cmp(hold.PreciseAmount) > 0 {
		return nil, true, fmt.Errorf("refunded commitment does not match its inflight hold")
	}
	initial, err := l.datasource.GetOutboxByTransactionID(ctx, hold.TransactionID)
	if err != nil {
		return nil, true, fmt.Errorf("failed to read refunded hold lineage: %w", err)
	}
	if initial == nil {
		return nil, true, fmt.Errorf("%w for refunded hold %s", errInitialLineagePending, hold.TransactionID)
	}
	if initial.LineageType != model.LineageTypeDebit || !initial.Inflight ||
		initial.TransactionID != hold.TransactionID || initial.SourceBalanceID != hold.Source || initial.DestinationBalanceID != hold.Destination {
		return nil, true, fmt.Errorf("initial lineage does not match refunded commitment's debit hold")
	}
	if initial.Status != model.OutboxStatusCompleted {
		return nil, true, fmt.Errorf("%w for refunded hold %s (status %s)", errInitialLineagePending, hold.TransactionID, initial.Status)
	}
	workID := settlementShadowWork(hold.TransactionID, commit, model.LineageTypeShadowCommit, nil).TransactionID
	work, err := l.datasource.GetOutboxByTransactionID(ctx, workID)
	if err != nil {
		return nil, true, fmt.Errorf("failed to read refunded shadow commitment: %w", err)
	}
	if work == nil {
		return nil, true, fmt.Errorf("%w for refunded commitment %s", errPriorShadowCommitPending, commit.TransactionID)
	}
	var payload shadowWorkPayload
	if err := json.Unmarshal(work.Payload, &payload); err != nil {
		return nil, true, fmt.Errorf("failed to read refunded shadow plan: %w", err)
	}
	if work.TransactionID != workID || work.LineageType != model.LineageTypeShadowCommit ||
		payload.ParentTransactionID != hold.TransactionID || payload.CommitID != commit.TransactionID {
		return nil, true, fmt.Errorf("shadow plan does not identify refunded commitment")
	}
	if payload.Amount != "" {
		amount, valid := new(big.Int).SetString(payload.Amount, 10)
		if !valid || amount.Cmp(commit.PreciseAmount) != 0 {
			return nil, true, fmt.Errorf("shadow plan amount does not match refunded commitment")
		}
	}
	if work.Status != model.OutboxStatusCompleted {
		return nil, true, fmt.Errorf("%w for refunded commitment %s (status %s)", errPriorShadowCommitPending, commit.TransactionID, work.Status)
	}
	amounts, err := decodeShadowPlan(payload)
	if err != nil {
		return nil, true, err
	}
	mappings, err := l.datasource.GetLineageMappings(ctx, hold.Source)
	if err != nil {
		return nil, true, fmt.Errorf("failed to read refunded commitment's provider mappings: %w", err)
	}
	if amounts == nil {
		// Empty maps in old outbox payloads were omitted. An unattributed hold
		// legitimately has no provider work, but existing releases require an
		// exact plan; neither a completed flag nor refund metadata supplies it.
		for _, mapping := range mappings {
			exists, err := l.datasource.TransactionExistsByRef(ctx, releaseReference(hold.Reference, mapping.Provider))
			if err != nil {
				return nil, true, fmt.Errorf("failed to locate refunded hold release: %w", err)
			}
			if exists {
				return nil, true, fmt.Errorf("%w: completed shadow commitment has no durable provider plan", errPriorShadowCommitPending)
			}
		}
		return nil, true, nil
	}
	ids := make([]string, 0, len(amounts))
	for id, amount := range amounts {
		if amount.Sign() > 0 {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	releases := make([]model.Transaction, 0, len(ids))
	total := new(big.Int)
	seenProviders := make(map[string]bool, len(ids))
	for _, id := range ids {
		amount := amounts[id]
		releaseHold, err := l.loadShadowCommitHold(ctx, id, amount)
		if err != nil {
			return nil, true, err
		}
		provider, err := settlementRefundProvider(hold, releaseHold, mappings)
		if err != nil {
			return nil, true, err
		}
		if seenProviders[provider] {
			return nil, true, fmt.Errorf("refunded shadow plan repeats provider %s", provider)
		}
		seenProviders[provider] = true
		receipt, err := l.findShadowCommitReceipt(ctx, releaseHold, commit.TransactionID, amount)
		if err != nil {
			return nil, true, fmt.Errorf("invalid refunded shadow commitment receipt: %w", err)
		}
		if receipt == nil {
			return nil, true, fmt.Errorf("%w: missing provider receipt for refunded commitment %s", errPriorShadowCommitPending, commit.TransactionID)
		}
		total.Add(total, amount)
		if total.Cmp(commit.PreciseAmount) > 0 {
			return nil, true, fmt.Errorf("refunded provider commitments exceed main commitment amount")
		}
		// The canonical reference and durable mapping identify the provider.
		// Metadata labels on a shadow can be edited after its money moved.
		restoredRelease := receipt.Clone()
		if restoredRelease.MetaData == nil {
			restoredRelease.MetaData = make(map[string]interface{})
		}
		restoredRelease.MetaData["_provider"] = provider
		releases = append(releases, *restoredRelease)
	}
	return releases, true, nil
}

func settlementRefundProvider(hold, release *model.Transaction, mappings []model.LineageMapping) (string, error) {
	if release.Currency != hold.Currency || release.Precision != hold.Precision {
		return "", fmt.Errorf("refunded provider hold does not match main hold's currency and precision")
	}
	provider := ""
	for _, mapping := range mappings {
		if mapping.Provider != "" && mapping.BalanceID == hold.Source &&
			mapping.AggregateBalanceID == release.Source && mapping.ShadowBalanceID == release.Destination &&
			release.Reference == releaseReference(hold.Reference, mapping.Provider) {
			if provider != "" {
				return "", fmt.Errorf("ambiguous refunded provider mapping")
			}
			provider = mapping.Provider
		}
	}
	if provider == "" {
		return "", fmt.Errorf("refunded shadow plan contains a hold outside its canonical provider releases")
	}
	return provider, nil
}
