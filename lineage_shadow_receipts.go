package blnk

import (
	"context"
	"fmt"
	"math"
	"math/big"

	"github.com/blnkfinance/blnk/internal/filter"
	"github.com/blnkfinance/blnk/model"
)

// A saved plan identifies holds by immutable transaction ID. Metadata discovery
// may omit them after an operator edits a label; it cannot change which amounts
// this work still owes.
func (l *Blnk) loadShadowCommitHold(ctx context.Context, shadowID string, amount *big.Int) (*model.Transaction, error) {
	hold, err := l.datasource.GetTransaction(ctx, shadowID)
	if err != nil {
		return nil, fmt.Errorf("failed to load planned shadow hold %s: %w", shadowID, err)
	}
	if hold == nil || hold.TransactionID != shadowID || hold.Status != StatusInflight ||
		hold.Source == "" || hold.Destination == "" || hold.Currency == "" ||
		!(hold.Precision > 0) || math.IsInf(hold.Precision, 0) ||
		hold.PreciseAmount == nil || hold.PreciseAmount.Sign() <= 0 ||
		amount == nil || amount.Sign() <= 0 || amount.Cmp(hold.PreciseAmount) > 0 {
		return nil, fmt.Errorf("invalid planned shadow commitment for %s", shadowID)
	}
	return hold.Clone(), nil
}

// validateShadowCommitReceipt accepts only the exact persisted movement this
// plan requested. Mutable provider labels and _shadow_for metadata are not
// evidence that money moved, and editing them does not invalidate a receipt.
func validateShadowCommitReceipt(hold, child *model.Transaction, commitID string, amount *big.Int) error {
	if !sameShadowCommitMovement(hold, child, amount) || commitID == "" ||
		child.Reference != shadowCommitReference(commitID, hold.TransactionID) {
		return fmt.Errorf("shadow commit receipt does not match its planned movement")
	}
	return nil
}

func sameShadowCommitMovement(hold, child *model.Transaction, amount *big.Int) bool {
	return hold != nil && child != nil && hold.TransactionID != "" && child.TransactionID != "" &&
		child.Status == StatusApplied && child.ParentTransaction == hold.TransactionID &&
		child.Source == hold.Source && child.Destination == hold.Destination &&
		child.Currency == hold.Currency && child.Precision == hold.Precision &&
		amount != nil && amount.Sign() > 0 && child.PreciseAmount != nil && child.PreciseAmount.Cmp(amount) == 0
}

func (l *Blnk) findShadowCommitReceipt(ctx context.Context, hold *model.Transaction, commitID string, amount *big.Int) (*model.Transaction, error) {
	child, err := l.findInflightActionByRef(ctx, hold.TransactionID, InflightActionCommit, amount, shadowCommitReference(commitID, hold.TransactionID))
	if err != nil || child == nil {
		return nil, err
	}
	if err := validateShadowCommitReceipt(hold, child, commitID, amount); err != nil {
		return nil, err
	}
	return child, nil
}

func legacyShadowCommitID(parentID string) string {
	return parentID + "_" + model.LineageTypeShadowCommit
}

func (l *Blnk) remainingShadowCommitAmount(ctx context.Context, shadow *model.Transaction, commitID string) (*big.Int, error) {
	if commitID == "" {
		hold, err := l.loadShadowCommitHold(ctx, shadow.TransactionID, shadow.PreciseAmount)
		if err != nil {
			return nil, err
		}
		// Even a fully committed hold needs proof before an old plan omits it.
		return l.verifiedLegacyShadowRemainder(ctx, hold)
	}
	done, err := l.datasource.GetTotalCommittedTransactions(ctx, shadow.TransactionID)
	if err != nil {
		return nil, fmt.Errorf("failed to get committed amount for shadow transaction %s: %w", shadow.TransactionID, err)
	}
	return new(big.Int).Sub(shadow.PreciseAmount, done), nil
}

// Older full-commit work had no commit ID and wrote randomly referenced
// children. Verify those movements before accepting full completion or posting
// the remaining plan. New writes use one stable reference across retries.
func (l *Blnk) commitLegacyShadowAmount(ctx context.Context, parentID string, hold *model.Transaction, amount *big.Int) error {
	commitID := legacyShadowCommitID(parentID)
	if child, err := l.findShadowCommitReceipt(ctx, hold, commitID, amount); err != nil || child != nil {
		return err
	}
	remaining, err := l.verifiedLegacyShadowRemainder(ctx, hold)
	if err != nil {
		return err
	}
	if remaining.Sign() == 0 {
		return nil
	}
	if amount.Cmp(remaining) != 0 {
		return fmt.Errorf("legacy shadow commitment for %s is ambiguous: planned %s, remaining %s", hold.TransactionID, amount, remaining)
	}
	child, err := l.CommitInflightTransactionWithRef(ctx, hold.TransactionID, amount, shadowCommitReference(commitID, hold.TransactionID))
	if err != nil {
		return err
	}
	return validateShadowCommitReceipt(hold, child, commitID, amount)
}

func (l *Blnk) verifiedLegacyShadowRemainder(ctx context.Context, hold *model.Transaction) (*big.Int, error) {
	filters := &filter.QueryFilterSet{LogicalOperator: filter.LogicalAnd, Filters: []filter.QueryFilter{
		{Field: "parent_transaction", Operator: filter.OpEqual, Value: hold.TransactionID},
		{Field: "status", Operator: filter.OpEqual, Value: StatusApplied},
	}}
	opts := &filter.QueryOptions{IncludeCount: true, SortBy: "transaction_id", SortOrder: filter.SortAsc}
	const pageSize = 1000
	total := new(big.Int)
	seen := make(map[string]bool)
	var expectedCount *int64
	for offset := 0; ; {
		children, count, err := l.datasource.GetAllTransactionsWithFilterAndOptions(ctx, filters, opts, pageSize, offset)
		if err != nil {
			return nil, fmt.Errorf("failed to read legacy shadow receipts for %s: %w", hold.TransactionID, err)
		}
		if len(children) == 0 && offset == 0 {
			if count != nil && *count != 0 {
				return nil, fmt.Errorf("incomplete legacy shadow receipts for %s", hold.TransactionID)
			}
			break
		}
		if count == nil || *count < int64(offset+len(children)) || (expectedCount != nil && *count != *expectedCount) || len(children) == 0 {
			return nil, fmt.Errorf("legacy shadow receipts changed while reading %s", hold.TransactionID)
		}
		expectedCount = count
		for i := range children {
			child := &children[i]
			if !sameShadowCommitMovement(hold, child, child.PreciseAmount) || child.Reference == "" || seen[child.TransactionID] {
				return nil, fmt.Errorf("invalid legacy shadow receipt for %s", hold.TransactionID)
			}
			seen[child.TransactionID] = true
			total.Add(total, child.PreciseAmount)
		}
		offset += len(children)
		if int64(offset) == *expectedCount {
			break
		}
	}
	committed, err := l.datasource.GetTotalCommittedTransactions(ctx, hold.TransactionID)
	if err != nil {
		return nil, fmt.Errorf("failed to verify legacy shadow total for %s: %w", hold.TransactionID, err)
	}
	if committed == nil || committed.Cmp(total) != 0 || total.Cmp(hold.PreciseAmount) > 0 {
		return nil, fmt.Errorf("legacy shadow receipts do not match committed total for %s", hold.TransactionID)
	}
	return new(big.Int).Sub(hold.PreciseAmount, total), nil
}
