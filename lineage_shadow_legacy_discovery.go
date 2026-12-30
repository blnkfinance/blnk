package blnk

import (
	"context"
	"fmt"

	"github.com/blnkfinance/blnk/model"
)

// Older synchronous lineage has no initial outbox to identify its shadows.
// Recover canonical movements from both balances' provider mappings instead of
// treating editable _shadow_for labels as the complete set of holds.
func (l *Blnk) legacySettlementShadows(ctx context.Context, parentID string) ([]model.Transaction, error) {
	parent, err := l.datasource.GetTransaction(ctx, parentID)
	if err != nil {
		return nil, fmt.Errorf("failed to read legacy settlement parent: %w", err)
	}
	if parent == nil || parent.TransactionID != parentID || parent.Reference == "" ||
		parent.Source == "" || parent.Destination == "" {
		return nil, fmt.Errorf("legacy settlement does not identify its inflight movement")
	}
	source, err := l.datasource.GetBalanceByIDLite(parent.Source)
	if err != nil {
		return nil, fmt.Errorf("failed to read legacy settlement source: %w", err)
	}
	destination, err := l.datasource.GetBalanceByIDLite(parent.Destination)
	if err != nil {
		return nil, fmt.Errorf("failed to read legacy settlement destination: %w", err)
	}
	if source == nil || source.BalanceID != parent.Source || destination == nil || destination.BalanceID != parent.Destination {
		return nil, fmt.Errorf("legacy settlement balances do not match its parent")
	}
	entry := model.LineageOutbox{TransactionID: parentID, Inflight: true, LineageType: model.LineageTypeDebit,
		SourceBalanceID: parent.Source, DestinationBalanceID: parent.Destination}
	records, err := l.discoverInitialShadowHolds(ctx, entry, parent, source, destination, true)
	if err != nil {
		return nil, err
	}
	received := make(map[string]bool)
	for _, record := range records {
		if record.Kind == "receive" {
			received[record.Provider] = true
		}
	}
	// Credit providers cannot be read from the parent's mutable metadata. The
	// destination mappings and canonical credit references identify them. Also
	// reject an orphan receive instead of accepting an incomplete transfer.
	mappings, err := l.datasource.GetLineageMappings(ctx, parent.Destination)
	if err != nil {
		return nil, fmt.Errorf("failed to read legacy settlement destination mappings: %w", err)
	}
	for _, mapping := range mappings {
		if mapping.BalanceID != parent.Destination || mapping.Provider == "" {
			return nil, fmt.Errorf("invalid legacy settlement destination mapping")
		}
		hasReceive, err := l.datasource.TransactionExistsByRef(ctx, receiveReference(parent.Reference, mapping.Provider))
		if err != nil {
			return nil, err
		}
		if hasReceive && !received[mapping.Provider] {
			return nil, fmt.Errorf("legacy settlement receive has no matching provider release")
		}
		hasCredit, err := l.datasource.TransactionExistsByRef(ctx, fmt.Sprintf("%s_shadow_%s", parent.Reference, mapping.Provider))
		if err != nil {
			return nil, err
		}
		if !hasCredit {
			continue
		}
		if len(records) != 0 {
			return nil, fmt.Errorf("legacy settlement has ambiguous credit and release movements")
		}
		entry.LineageType, entry.Provider = model.LineageTypeCredit, mapping.Provider
		records, err = l.discoverInitialShadowHolds(ctx, entry, parent, source, destination, true)
		if err != nil {
			return nil, err
		}
	}
	// No canonical movements means a genuinely unattributed hold. Existing
	// settlement workers persist that empty plan before acknowledging the work.
	return l.loadInitialShadowHolds(ctx, parentID, records)
}
