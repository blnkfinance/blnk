package blnk

import (
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"sort"

	"github.com/blnkfinance/blnk/model"
)

// The initial outbox records the actual holds before it can complete. A pointer
// distinguishes an explicitly empty allocation from older work without a plan.
// Roles and allocation policy are captured here because transaction metadata
// can be edited after posting.
type shadowHoldRecord struct {
	ID          string  `json:"id"`
	Reference   string  `json:"reference"`
	Source      string  `json:"source"`
	Destination string  `json:"destination"`
	Currency    string  `json:"currency"`
	Precision   float64 `json:"precision"`
	Amount      string  `json:"amount"`
	Kind        string  `json:"kind"`
	Provider    string  `json:"provider"`
	Allocation  string  `json:"allocation,omitempty"`
}

func initialShadowKind(kind string) bool {
	return kind == model.LineageTypeCredit || kind == model.LineageTypeDebit || kind == model.LineageTypeBoth
}

func (l *Blnk) saveInitialShadowHolds(ctx context.Context, entry model.LineageOutbox, txn *model.Transaction, source, destination *model.Balance) error {
	if !entry.Inflight || !initialShadowKind(entry.LineageType) {
		return nil
	}
	var payload LineageOutboxPayload
	if err := json.Unmarshal(entry.Payload, &payload); err != nil {
		return fmt.Errorf("invalid initial lineage payload: %w", err)
	}
	// A stale delivery must not replace a manifest using newly edited labels.
	current, err := l.datasource.GetOutboxByTransactionID(ctx, entry.TransactionID)
	if err != nil {
		return err
	}
	if current != nil {
		if err := json.Unmarshal(current.Payload, &payload); err != nil {
			return err
		}
	}
	if payload.ShadowHolds != nil {
		return nil
	}
	var holds []shadowHoldRecord
	if payload.InitialPlan != nil {
		if err := validateInitialLineagePlan(entry, txn, payload.InitialPlan); err != nil {
			return err
		}
		holds, err = l.initialPlanShadowHolds(ctx, payload.InitialPlan)
	} else {
		holds, err = l.discoverInitialShadowHolds(ctx, entry, txn, source, destination, false)
	}
	if err != nil {
		return err
	}
	payload.ShadowHolds = &holds
	encoded, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return l.datasource.UpdateLineageOutboxPayload(ctx, entry.TransactionID, encoded)
}

// Old completed outboxes are reconstructed from immutable references and
// movement endpoints, never from the editable _shadow_for discovery label.
func (l *Blnk) discoverInitialShadowHolds(ctx context.Context, entry model.LineageOutbox, txn *model.Transaction, source, destination *model.Balance, rebuilding bool) ([]shadowHoldRecord, error) {
	holds := make([]shadowHoldRecord, 0)
	if txn == nil || txn.TransactionID != entry.TransactionID || txn.Status != StatusInflight ||
		txn.PreciseAmount == nil || txn.PreciseAmount.Sign() <= 0 ||
		(entry.SourceBalanceID != "" && txn.Source != entry.SourceBalanceID) ||
		(entry.DestinationBalanceID != "" && txn.Destination != entry.DestinationBalanceID) {
		return nil, fmt.Errorf("initial lineage does not identify its inflight movement")
	}
	add := func(ref, kind, provider, from, to, allocation string, required bool, expected *big.Int) (*model.Transaction, error) {
		exists, err := l.datasource.TransactionExistsByRef(ctx, ref)
		if err != nil {
			return nil, err
		}
		if !exists {
			if required {
				return nil, fmt.Errorf("missing initial %s shadow %s", kind, ref)
			}
			return nil, nil
		}
		candidate, err := l.datasource.GetTransactionByRef(ctx, ref)
		if err != nil {
			return nil, err
		}
		hold, err := l.datasource.GetTransaction(ctx, candidate.TransactionID)
		if err != nil {
			return nil, err
		}
		if hold == nil || hold.TransactionID == "" || hold.Status != StatusInflight || hold.Reference != ref ||
			hold.Source != from || hold.Destination != to || hold.Currency != txn.Currency || hold.Precision != txn.Precision ||
			hold.PreciseAmount == nil || hold.PreciseAmount.Sign() <= 0 || hold.PreciseAmount.Cmp(txn.PreciseAmount) > 0 ||
			(expected != nil && hold.PreciseAmount.Cmp(expected) != 0) {
			return nil, fmt.Errorf("initial %s shadow %s does not match its movement", kind, ref)
		}
		holds = append(holds, shadowHoldRecord{ID: hold.TransactionID, Reference: ref, Source: from, Destination: to,
			Currency: hold.Currency, Precision: hold.Precision, Amount: hold.PreciseAmount.String(), Kind: kind, Provider: provider, Allocation: allocation})
		return hold, nil
	}
	if entry.LineageType == model.LineageTypeCredit {
		if entry.Provider == "" || destination == nil {
			return nil, fmt.Errorf("initial credit is missing its provider or destination")
		}
		mapping, err := l.datasource.GetLineageMappingByProvider(ctx, entry.DestinationBalanceID, entry.Provider)
		if err != nil {
			return nil, err
		}
		if mapping == nil {
			return nil, fmt.Errorf("initial credit provider mapping is missing")
		}
		_, err = add(fmt.Sprintf("%s_shadow_%s", txn.Reference, entry.Provider), "credit", entry.Provider,
			mapping.ShadowBalanceID, mapping.AggregateBalanceID, "", true, txn.PreciseAmount)
		return holds, err
	}
	if source == nil {
		return nil, fmt.Errorf("initial debit source is missing")
	}
	mappings, err := l.datasource.GetLineageMappings(ctx, entry.SourceBalanceID)
	if err != nil {
		return nil, err
	}
	total := new(big.Int)
	for _, mapping := range mappings {
		release, err := add(releaseReference(txn.Reference, mapping.Provider), "release", mapping.Provider,
			mapping.AggregateBalanceID, mapping.ShadowBalanceID, source.AllocationStrategy, false, nil)
		if err != nil {
			return nil, err
		}
		if release == nil {
			continue
		}
		total.Add(total, release.PreciseAmount)
		needsReceive := destination != nil && destination.TrackFundLineage && destination.IdentityID != ""
		if rebuilding {
			// A destination's identity may have changed since the original
			// processing. Existing canonical receipts establish its old shape.
			needsReceive, err = l.datasource.TransactionExistsByRef(ctx, receiveReference(txn.Reference, mapping.Provider))
			if err != nil {
				return nil, err
			}
		}
		if needsReceive {
			receiver, err := l.datasource.GetLineageMappingByProvider(ctx, entry.DestinationBalanceID, mapping.Provider)
			if err != nil {
				return nil, err
			}
			if receiver == nil {
				return nil, fmt.Errorf("initial receive provider mapping is missing")
			}
			if _, err := add(receiveReference(txn.Reference, mapping.Provider), "receive", mapping.Provider,
				receiver.ShadowBalanceID, receiver.AggregateBalanceID, "", true, release.PreciseAmount); err != nil {
				return nil, err
			}
		}
	}
	if total.Cmp(txn.PreciseAmount) > 0 {
		return nil, fmt.Errorf("initial shadow releases exceed their main hold")
	}
	return holds, nil
}

func (l *Blnk) settlementShadows(ctx context.Context, parentID string) ([]model.Transaction, error) {
	initial, err := l.datasource.GetOutboxByTransactionID(ctx, parentID)
	if err != nil {
		return nil, err
	}
	if initial == nil || !initial.Inflight || !initialShadowKind(initial.LineageType) {
		return l.legacySettlementShadows(ctx, parentID)
	}
	if initial.Status != model.OutboxStatusCompleted {
		return nil, fmt.Errorf("%w for %s", errInitialLineagePending, parentID)
	}
	var payload LineageOutboxPayload
	if err := json.Unmarshal(initial.Payload, &payload); err != nil {
		return nil, err
	}
	if payload.ShadowHolds == nil {
		parent, err := l.datasource.GetTransaction(ctx, parentID)
		if err != nil {
			return nil, err
		}
		source, err := l.datasource.GetBalanceByIDLite(initial.SourceBalanceID)
		if err != nil {
			return nil, err
		}
		destination, err := l.datasource.GetBalanceByIDLite(initial.DestinationBalanceID)
		if err != nil {
			return nil, err
		}
		holds, err := l.discoverInitialShadowHolds(ctx, *initial, parent, source, destination, true)
		if err != nil {
			return nil, err
		}
		payload.ShadowHolds = &holds
		encoded, err := json.Marshal(payload)
		if err != nil {
			return nil, err
		}
		if err := l.datasource.UpdateLineageOutboxPayload(ctx, parentID, encoded); err != nil {
			return nil, err
		}
	}
	return l.loadInitialShadowHolds(ctx, parentID, *payload.ShadowHolds)
}

func (l *Blnk) loadInitialShadowHolds(ctx context.Context, parentID string, records []shadowHoldRecord) ([]model.Transaction, error) {
	shadows := make([]model.Transaction, 0, len(records))
	seen := make(map[string]bool)
	for _, record := range records {
		amount, ok := new(big.Int).SetString(record.Amount, 10)
		if !ok || seen[record.ID] || record.Provider == "" ||
			(record.Kind != "credit" && record.Kind != "release" && record.Kind != "receive") {
			return nil, fmt.Errorf("invalid initial shadow manifest for %s", parentID)
		}
		hold, err := l.loadShadowCommitHold(ctx, record.ID, amount)
		if err != nil {
			return nil, err
		}
		if hold.Reference != record.Reference || hold.Source != record.Source || hold.Destination != record.Destination ||
			hold.Currency != record.Currency || hold.Precision != record.Precision || hold.PreciseAmount.Cmp(amount) != 0 {
			return nil, fmt.Errorf("initial shadow %s changed its recorded movement", record.ID)
		}
		seen[record.ID] = true
		if hold.MetaData == nil {
			hold.MetaData = make(map[string]interface{})
		}
		hold.MetaData["_shadow_for"], hold.MetaData["_lineage_type"] = parentID, record.Kind
		hold.MetaData["_provider"], hold.MetaData["_allocation"] = record.Provider, record.Allocation
		shadows = append(shadows, *hold)
	}
	sort.Slice(shadows, func(i, j int) bool {
		if shadows[i].CreatedAt.Equal(shadows[j].CreatedAt) {
			return shadows[i].TransactionID < shadows[j].TransactionID
		}
		return shadows[i].CreatedAt.Before(shadows[j].CreatedAt)
	})
	return shadows, nil
}
