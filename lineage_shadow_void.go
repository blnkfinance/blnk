package blnk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"sort"

	"github.com/blnkfinance/blnk/internal/filter"
	"github.com/blnkfinance/blnk/model"
)

func shadowVoidReference(parentID, shadowID string) string {
	return parentID + "_" + model.LineageTypeShadowVoid + "_" + shadowID
}

func validateShadowVoidReceipt(hold, child *model.Transaction, amount *big.Int, reference string) error {
	if hold == nil || child == nil || hold.TransactionID == "" || child.TransactionID == "" ||
		child.Status != StatusVoid || child.ParentTransaction != hold.TransactionID || child.Reference == "" ||
		child.Source != hold.Source || child.Destination != hold.Destination ||
		child.Currency != hold.Currency || child.Precision != hold.Precision ||
		amount == nil || amount.Sign() <= 0 || child.PreciseAmount == nil || child.PreciseAmount.Cmp(amount) != 0 ||
		(reference != "" && child.Reference != reference) {
		return fmt.Errorf("shadow void receipt does not match its planned movement")
	}
	return nil
}

// Read actual VOID children without the cached parent listing. A legacy random
// reference is valid only when its complete movement releases the verified
// remainder. A second child or an incomplete result cannot prove completion.
func (l *Blnk) findShadowVoidReceipt(ctx context.Context, hold *model.Transaction, amount *big.Int) (*model.Transaction, error) {
	filters := &filter.QueryFilterSet{LogicalOperator: filter.LogicalAnd, Filters: []filter.QueryFilter{
		{Field: "parent_transaction", Operator: filter.OpEqual, Value: hold.TransactionID},
		{Field: "status", Operator: filter.OpEqual, Value: StatusVoid},
	}}
	opts := &filter.QueryOptions{IncludeCount: true, SortBy: "transaction_id", SortOrder: filter.SortAsc}
	children, count, err := l.datasource.GetAllTransactionsWithFilterAndOptions(ctx, filters, opts, 2, 0)
	if err != nil {
		return nil, fmt.Errorf("failed to read shadow void receipts for %s: %w", hold.TransactionID, err)
	}
	// The repository's window count is absent when the query returns no rows.
	if (count == nil && len(children) != 0) || (count != nil && *count != int64(len(children))) || len(children) > 1 {
		return nil, fmt.Errorf("ambiguous shadow void receipts for %s", hold.TransactionID)
	}
	if len(children) == 0 {
		return nil, nil
	}
	if err := validateShadowVoidReceipt(hold, &children[0], amount, ""); err != nil {
		return nil, fmt.Errorf("invalid shadow void receipt for %s: %w", hold.TransactionID, err)
	}
	return &children[0], nil
}

type shadowVoidLeg struct {
	hold   *model.Transaction
	amount *big.Int
	landed bool
}

// Verify every hold and receipt before the first release. Saved hold IDs remain
// authoritative after metadata edits; before a plan exists the initial lineage
// manifest supplies those IDs. Full commitments also need verified receipts.
func (l *Blnk) prepareShadowVoidPlan(ctx context.Context, parentID string, amounts map[string]*big.Int) ([]shadowVoidLeg, map[string]*big.Int, error) {
	planned := amounts != nil
	if !planned {
		shadows, err := l.settlementShadows(ctx, parentID)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to get shadow transactions: %w", err)
		}
		amounts = make(map[string]*big.Int)
		for _, shadow := range shadows {
			if shadow.Status == StatusInflight {
				amounts[shadow.TransactionID] = nil
			}
		}
	}
	ids := make([]string, 0, len(amounts))
	for id := range amounts {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	legs := make([]shadowVoidLeg, 0, len(ids))
	for _, id := range ids {
		hold, err := l.loadShadowCommitHold(ctx, id, big.NewInt(1))
		if err != nil {
			return nil, nil, err
		}
		remaining, err := l.verifiedLegacyShadowRemainder(ctx, hold)
		if err != nil {
			return nil, nil, err
		}
		if planned && (amounts[id] == nil || amounts[id].Cmp(remaining) != 0) {
			return nil, nil, fmt.Errorf("shadow void remainder for %s no longer matches its durable plan", id)
		}
		amounts[id] = remaining
		prior, err := l.findShadowVoidReceipt(ctx, hold, remaining)
		if err != nil {
			return nil, nil, err
		}
		if prior == nil && remaining.Sign() > 0 {
			occupied, err := l.datasource.TransactionExistsByRef(ctx, shadowVoidReference(parentID, id))
			if err != nil {
				return nil, nil, err
			}
			if occupied {
				return nil, nil, fmt.Errorf("shadow void reference for %s is occupied without a matching receipt", id)
			}
		}
		legs = append(legs, shadowVoidLeg{hold: hold, amount: remaining, landed: prior != nil})
	}
	return legs, amounts, nil
}

func (l *Blnk) runShadowVoid(ctx context.Context, parentID string) error {
	locker, err := l.lockShadowSettlement(ctx, parentID)
	if err != nil {
		return err
	}
	defer l.releaseSingleLock(ctx, locker)
	work := settlementShadowWork(parentID, nil, model.LineageTypeShadowVoid, nil)
	entry, err := l.datasource.GetOutboxByTransactionID(ctx, work.TransactionID)
	if err != nil {
		return err
	}
	if entry != nil && entry.Status == model.OutboxStatusCompleted {
		return nil
	}
	if err := l.requireShadowCommitsLanded(ctx, parentID); err != nil {
		return err
	}
	var amounts map[string]*big.Int
	if entry != nil {
		var payload shadowWorkPayload
		if err := json.Unmarshal(entry.Payload, &payload); err != nil {
			return fmt.Errorf("failed to read durable shadow void plan: %w", err)
		}
		if payload.ParentTransactionID != parentID || payload.CommitID != "" {
			return fmt.Errorf("shadow void recovery work does not match its settlement")
		}
		amounts, err = decodeShadowPlan(payload)
		if err != nil {
			return err
		}
	}
	hasDurablePlan := amounts != nil
	legs, amounts, err := l.prepareShadowVoidPlan(ctx, parentID, amounts)
	if err != nil {
		return err
	}
	if !hasDurablePlan {
		encodedAmounts := make(map[string]string, len(amounts))
		for id, amount := range amounts {
			encodedAmounts[id] = amount.String()
		}
		// Keep an explicit empty map: an unattributed hold is a completed empty
		// plan, not permission to rediscover a different allocation on retry.
		work.Payload, err = json.Marshal(struct {
			ParentID string            `json:"parent_transaction_id"`
			Amounts  map[string]string `json:"amounts"`
		}{parentID, encodedAmounts})
		if err != nil {
			return err
		}
		if entry == nil {
			if err := l.datasource.InsertLineageOutbox(ctx, work); err != nil {
				return err
			}
			entry = work
		} else if err := l.datasource.UpdateLineageOutboxPayload(ctx, work.TransactionID, work.Payload); err != nil {
			return err
		}
	}
	var failures []error
	for _, leg := range legs {
		if leg.landed || leg.amount.Sign() == 0 {
			continue
		}
		reference := shadowVoidReference(parentID, leg.hold.TransactionID)
		child, err := l.VoidInflightTransactionWithRef(ctx, leg.hold.TransactionID, reference)
		if err == nil {
			err = validateShadowVoidReceipt(leg.hold, child, leg.amount, reference)
		}
		if err != nil {
			failures = append(failures, fmt.Errorf("failed to void shadow transaction %s: %w", leg.hold.TransactionID, err))
		}
	}
	if len(failures) > 0 {
		return errors.Join(failures...)
	}
	return l.datasource.MarkOutboxCompleted(ctx, entry.ID)
}
