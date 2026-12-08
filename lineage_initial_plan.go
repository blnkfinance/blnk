package blnk

import (
	"context"
	"encoding/json"
	"fmt"
	"math/big"

	redlock "github.com/blnkfinance/blnk/internal/lock"
	"github.com/blnkfinance/blnk/model"
)

// Freeze the intended movements before the first shadow write. Redis leases
// coordinate workers, but only this first-writer-wins plan survives a worker
// resuming after its lease expired. An explicit empty Holds slice is final.
type initialLineagePlan struct {
	Holds []initialLineageHold `json:"holds"`
}

type initialLineageHold struct {
	shadowHoldRecord
	Mapping model.LineageMapping `json:"mapping"`
}

func initialPlanLockIDs(plan *initialLineagePlan) []string {
	ids := make([]string, 0, 2*len(plan.Holds))
	for _, hold := range plan.Holds {
		ids = append(ids, hold.Source, hold.Destination)
	}
	return ids
}

func (l *Blnk) processInitialLineage(ctx context.Context, entry model.LineageOutbox, txn *model.Transaction, source, destination *model.Balance) error {
	if err := validateInitialLineageParent(entry, txn); err != nil {
		return err
	}
	var payload LineageOutboxPayload
	if err := json.Unmarshal(entry.Payload, &payload); err != nil {
		return err
	}
	plan := payload.InitialPlan
	var locker *redlock.MultiLocker
	var lockedIDs []string
	var err error
	if plan == nil {
		plan, locker, lockedIDs, err = l.prepareInitialLineagePlan(ctx, entry, txn, source, destination)
	} else {
		if err = validateInitialLineagePlan(entry, txn, plan); err != nil {
			return err
		}
		lockedIDs = initialPlanLockIDs(plan)
		if len(lockedIDs) > 0 {
			locker, err = l.acquireLineageLocks(ctx, lockedIDs)
		}
	}
	if err != nil {
		return err
	}
	if locker != nil {
		defer l.releaseLock(ctx, locker)
	}
	if err := validateInitialLineagePlan(entry, txn, plan); err != nil {
		return err
	}
	encoded, err := json.Marshal(plan)
	if err != nil {
		return err
	}
	winning, err := l.datasource.SaveInitialLineagePlan(ctx, entry.TransactionID, encoded)
	if err != nil {
		return fmt.Errorf("failed to freeze initial lineage plan: %w", err)
	}
	payload = LineageOutboxPayload{}
	if err := json.Unmarshal(winning, &payload); err != nil {
		return err
	}
	if payload.ShadowHolds != nil {
		_, err := l.loadInitialShadowHolds(ctx, entry.TransactionID, *payload.ShadowHolds)
		return err
	}
	if err := validateInitialLineagePlan(entry, txn, payload.InitialPlan); err != nil {
		return err
	}
	// A competing worker may have frozen a different provider set. Retry with
	// its exact locks instead of writing under this candidate's incomplete set.
	locked := make(map[string]bool, len(lockedIDs))
	for _, id := range lockedIDs {
		locked[id] = true
	}
	for _, id := range initialPlanLockIDs(payload.InitialPlan) {
		if !locked[id] {
			return fmt.Errorf("%w: initial provider plan changed", errInitialLineagePending)
		}
	}
	// Check the complete destination set before moving the first leg. The
	// guarded database repair below closes the race with a concurrent remap.
	for _, hold := range payload.InitialPlan.Holds {
		if hold.Kind == "release" {
			continue
		}
		mapping, err := l.datasource.GetLineageMappingByProvider(ctx, hold.Mapping.BalanceID, hold.Provider)
		if err != nil {
			return err
		}
		if mapping != nil && (mapping.ShadowBalanceID != hold.Mapping.ShadowBalanceID || mapping.AggregateBalanceID != hold.Mapping.AggregateBalanceID) {
			return fmt.Errorf("initial lineage plan conflicts with current provider mapping")
		}
	}
	var allocations []Allocation
	var mappings []model.LineageMapping
	for _, hold := range payload.InitialPlan.Holds {
		if err := l.executeInitialLineageHold(ctx, txn, hold); err != nil {
			return err
		}
		if hold.Kind == "release" {
			amount, _ := new(big.Int).SetString(hold.Amount, 10)
			allocations = append(allocations, Allocation{BalanceID: hold.Destination, Amount: amount})
			mappings = append(mappings, hold.Mapping)
		}
	}
	if len(allocations) > 0 {
		l.updateFundAllocationMetadata(ctx, txn, allocations, mappings)
	}
	return nil
}

// Preparing destination balances changes no money. Allocation reads and plan
// publication stay inside the existing provider locks, as ordinary debits do.
func (l *Blnk) prepareInitialLineagePlan(ctx context.Context, entry model.LineageOutbox, txn *model.Transaction, source, destination *model.Balance) (plan *initialLineagePlan, locker *redlock.MultiLocker, lockIDs []string, err error) {
	plan = &initialLineagePlan{Holds: make([]initialLineageHold, 0)}
	defer func() {
		if err != nil && locker != nil {
			l.releaseLock(ctx, locker)
		}
	}()
	makeHold := func(kind, provider, from, to, amount, allocation string, mapping model.LineageMapping) initialLineageHold {
		ref := releaseReference(txn.Reference, provider)
		if kind == "credit" {
			ref = fmt.Sprintf("%s_shadow_%s", txn.Reference, provider)
		} else if kind == "receive" {
			ref = receiveReference(txn.Reference, provider)
		}
		return initialLineageHold{shadowHoldRecord: shadowHoldRecord{Reference: ref, Source: from, Destination: to,
			Currency: txn.Currency, Precision: txn.Precision, Amount: amount, Kind: kind, Provider: provider, Allocation: allocation}, Mapping: mapping}
	}
	if entry.LineageType == model.LineageTypeCredit {
		if destination == nil || !destination.TrackFundLineage || destination.IdentityID == "" || entry.Provider == "" {
			return nil, nil, nil, fmt.Errorf("initial credit is missing its tracked destination or provider")
		}
		mapping, lookupErr := l.creditLineageMapping(ctx, destination, entry.Provider)
		if lookupErr != nil {
			return nil, nil, nil, lookupErr
		}
		plan.Holds = append(plan.Holds, makeHold("credit", entry.Provider, mapping.ShadowBalanceID, mapping.AggregateBalanceID, txn.PreciseAmount.String(), "", mapping))
		lockIDs = initialPlanLockIDs(plan)
		locker, err = l.acquireLineageLocks(ctx, lockIDs)
		return
	}
	if source == nil || !source.TrackFundLineage {
		return nil, nil, nil, fmt.Errorf("initial debit source does not track lineage")
	}
	mappings, err := l.datasource.GetLineageMappings(ctx, source.BalanceID)
	if err != nil {
		return nil, nil, nil, err
	}
	if len(mappings) == 0 {
		pending, lookupErr := l.datasource.HasPendingCreditOutbox(ctx, source.BalanceID)
		if lookupErr != nil {
			return nil, nil, nil, lookupErr
		}
		if pending {
			return nil, nil, nil, fmt.Errorf("pending credit outbox entries exist for balance %s, retry later", source.BalanceID)
		}
		return plan, nil, nil, nil
	}
	var receivers map[string]model.LineageMapping
	if destination != nil && destination.TrackFundLineage && destination.IdentityID != "" {
		receivers, err = l.prepareDestinationLineageBalances(ctx, mappings, destination)
		if err != nil {
			return nil, nil, nil, err
		}
		for _, receiver := range receivers {
			lockIDs = append(lockIDs, receiver.ShadowBalanceID, receiver.AggregateBalanceID)
		}
	}
	for _, mapping := range mappings {
		lockIDs = append(lockIDs, mapping.ShadowBalanceID, mapping.AggregateBalanceID)
	}
	locker, err = l.acquireLineageLocks(ctx, lockIDs)
	if err != nil {
		return nil, nil, nil, err
	}
	allocations, remaining, err := l.priorLineageReleases(ctx, txn, mappings)
	if err != nil {
		return nil, locker, lockIDs, err
	}
	released := make(map[string]bool, len(allocations))
	for _, allocation := range allocations {
		released[allocation.BalanceID] = true
	}
	if remaining.Sign() > 0 {
		var pending []model.LineageMapping
		for _, mapping := range mappings {
			if !released[mapping.ShadowBalanceID] {
				pending = append(pending, mapping)
			}
		}
		sources, lookupErr := l.getLineageSources(ctx, pending)
		if lookupErr != nil {
			return nil, locker, lockIDs, lookupErr
		}
		allocations = append(allocations, l.calculateAllocation(sources, remaining, source.AllocationStrategy)...)
	}
	for _, allocation := range allocations {
		if allocation.Amount == nil || allocation.Amount.Sign() <= 0 {
			continue
		}
		mapping := l.findMappingByShadowID(mappings, allocation.BalanceID)
		if mapping == nil {
			return nil, locker, lockIDs, fmt.Errorf("initial allocation has no provider mapping")
		}
		plan.Holds = append(plan.Holds, makeHold("release", mapping.Provider, mapping.AggregateBalanceID, mapping.ShadowBalanceID,
			allocation.Amount.String(), source.AllocationStrategy, *mapping))
		if receiver, ok := receivers[mapping.Provider]; ok {
			plan.Holds = append(plan.Holds, makeHold("receive", mapping.Provider, receiver.ShadowBalanceID, receiver.AggregateBalanceID,
				allocation.Amount.String(), "", receiver))
		}
	}
	return plan, locker, lockIDs, nil
}

func validateInitialLineageParent(entry model.LineageOutbox, txn *model.Transaction) error {
	if txn == nil || txn.TransactionID != entry.TransactionID || txn.Status != StatusInflight ||
		txn.Source != entry.SourceBalanceID || txn.Destination != entry.DestinationBalanceID ||
		txn.PreciseAmount == nil || txn.PreciseAmount.Sign() <= 0 {
		return fmt.Errorf("initial lineage does not identify its inflight movement")
	}
	return nil
}

func validateInitialLineagePlan(entry model.LineageOutbox, txn *model.Transaction, plan *initialLineagePlan) error {
	if err := validateInitialLineageParent(entry, txn); err != nil {
		return err
	}
	if plan == nil || plan.Holds == nil {
		return fmt.Errorf("invalid initial lineage plan")
	}
	seen := make(map[string]bool)
	releases := make(map[string]string)
	total := new(big.Int)
	for _, hold := range plan.Holds {
		amount, ok := new(big.Int).SetString(hold.Amount, 10)
		if !ok || amount.Sign() <= 0 || amount.Cmp(txn.PreciseAmount) > 0 || hold.Provider == "" || hold.ID != "" ||
			hold.Currency != txn.Currency || hold.Precision != txn.Precision || hold.Source == "" || hold.Destination == "" ||
			seen[hold.Reference] || hold.Mapping.Provider != hold.Provider {
			return fmt.Errorf("invalid initial provider movement")
		}
		seen[hold.Reference] = true
		mapping := hold.Mapping
		switch hold.Kind {
		case "credit":
			if entry.LineageType != model.LineageTypeCredit || len(plan.Holds) != 1 || hold.Provider != entry.Provider ||
				hold.Reference != fmt.Sprintf("%s_shadow_%s", txn.Reference, hold.Provider) || amount.Cmp(txn.PreciseAmount) != 0 ||
				mapping.BalanceID != txn.Destination || hold.Source != mapping.ShadowBalanceID || hold.Destination != mapping.AggregateBalanceID || mapping.IdentityID == "" {
				return fmt.Errorf("initial credit plan does not match its main hold")
			}
		case "release":
			if entry.LineageType == model.LineageTypeCredit || hold.Reference != releaseReference(txn.Reference, hold.Provider) ||
				mapping.BalanceID != txn.Source || hold.Source != mapping.AggregateBalanceID || hold.Destination != mapping.ShadowBalanceID {
				return fmt.Errorf("initial release plan does not match its main hold")
			}
			releases[hold.Provider] = hold.Amount
			total.Add(total, amount)
		case "receive":
			if entry.LineageType == model.LineageTypeCredit || hold.Reference != receiveReference(txn.Reference, hold.Provider) ||
				mapping.BalanceID != txn.Destination || hold.Source != mapping.ShadowBalanceID || hold.Destination != mapping.AggregateBalanceID || mapping.IdentityID == "" {
				return fmt.Errorf("initial receive plan does not match its main hold")
			}
		default:
			return fmt.Errorf("invalid initial shadow kind")
		}
	}
	if entry.LineageType == model.LineageTypeCredit && len(plan.Holds) != 1 || total.Cmp(txn.PreciseAmount) > 0 {
		return fmt.Errorf("initial provider plan does not match its main amount")
	}
	for _, hold := range plan.Holds {
		if hold.Kind == "receive" && releases[hold.Provider] != hold.Amount {
			return fmt.Errorf("initial receive plan does not match its release")
		}
	}
	return nil
}

// Publication uses the same exact movements as execution. Current balance
// configuration, mappings, and editable shadow metadata cannot omit a planned
// receive or substitute a different provider after a partially landed attempt.
func (l *Blnk) initialPlanShadowHolds(ctx context.Context, plan *initialLineagePlan) ([]shadowHoldRecord, error) {
	records := make([]shadowHoldRecord, 0, len(plan.Holds))
	for _, planned := range plan.Holds {
		row, err := l.datasource.GetTransactionByRef(ctx, planned.Reference)
		if err != nil {
			return nil, err
		}
		amount, _ := new(big.Int).SetString(planned.Amount, 10)
		hold, err := l.loadShadowCommitHold(ctx, row.TransactionID, amount)
		if err != nil {
			return nil, err
		}
		if hold.ParentTransaction != "" || hold.Reference != planned.Reference || hold.Source != planned.Source || hold.Destination != planned.Destination ||
			hold.Currency != planned.Currency || hold.Precision != planned.Precision || hold.PreciseAmount.Cmp(amount) != 0 {
			return nil, fmt.Errorf("initial shadow does not match its frozen movement")
		}
		record := planned.shadowHoldRecord
		record.ID = hold.TransactionID
		records = append(records, record)
	}
	return records, nil
}

func (l *Blnk) executeInitialLineageHold(ctx context.Context, parent *model.Transaction, hold initialLineageHold) error {
	amount, _ := new(big.Int).SetString(hold.Amount, 10)
	metadata := map[string]interface{}{"_shadow_for": parent.TransactionID, "_provider": hold.Provider,
		"_lineage_type": hold.Kind, "_main_balance": hold.Mapping.BalanceID}
	if hold.Kind == "credit" {
		metadata["_identity_id"] = hold.Mapping.IdentityID
	} else if hold.Kind == "release" {
		metadata["_allocation"] = hold.Allocation
	} else {
		metadata["_from_balance"] = parent.Source
	}
	shadow := &model.Transaction{Source: hold.Source, Destination: hold.Destination, PreciseAmount: amount,
		Currency: hold.Currency, Precision: hold.Precision, Reference: hold.Reference,
		Description: fmt.Sprintf("Shadow %s from %s", hold.Kind, hold.Provider), MetaData: metadata,
		SkipQueue: true, Inflight: true, AllowOverdraft: hold.Kind != "release"}
	_, err := l.QueueTransaction(ctx, shadow)
	if IsDuplicateReferenceError(err) {
		row, readErr := l.datasource.GetTransactionByRef(ctx, hold.Reference)
		if readErr != nil {
			return readErr
		}
		prior, readErr := l.datasource.GetTransaction(ctx, row.TransactionID)
		if readErr != nil {
			return readErr
		}
		if prior == nil || prior.ParentTransaction != "" || prior.Status != StatusInflight || prior.Reference != hold.Reference ||
			prior.Source != hold.Source || prior.Destination != hold.Destination || prior.Currency != hold.Currency ||
			prior.Precision != hold.Precision || prior.PreciseAmount == nil || prior.PreciseAmount.Cmp(amount) != 0 {
			return fmt.Errorf("existing initial shadow does not match its frozen plan")
		}
		err = nil
	}
	if err != nil {
		return err
	}
	if hold.Kind != "release" {
		if err := l.datasource.EnsureInitialLineageMapping(ctx, hold.Mapping); err != nil {
			return fmt.Errorf("failed to repair initial lineage mapping: %w", err)
		}
	}
	return nil
}
