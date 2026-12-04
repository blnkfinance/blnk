package blnk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"

	redlock "github.com/blnkfinance/blnk/internal/lock"
	"github.com/blnkfinance/blnk/model"
)

var errPriorShadowCommitPending = errors.New("prior shadow commitment is pending")

func (l *Blnk) lockShadowSettlement(ctx context.Context, parentID string) (*redlock.Locker, error) {
	locker := redlock.NewLocker(l.redis, "shadow-settlement:"+parentID, model.GenerateUUIDWithSuffix("loc"))
	if err := locker.Lock(ctx, l.Config().Transaction.LockDuration); err != nil {
		return nil, fmt.Errorf("failed to acquire shadow settlement lock: %w", err)
	}
	return locker, nil
}

func decodeShadowPlan(payload shadowWorkPayload) (map[string]*big.Int, error) {
	if payload.Amounts == nil {
		return nil, nil
	}
	amounts := make(map[string]*big.Int, len(payload.Amounts))
	for id, value := range payload.Amounts {
		amount, ok := new(big.Int).SetString(value, 10)
		if !ok || amount.Sign() < 0 {
			return nil, fmt.Errorf("invalid shadow commitment amount %q for %s", value, id)
		}
		amounts[id] = amount
	}
	return amounts, nil
}

// runShadowCommit saves the exact provider plan before the first shadow moves.
// Replays use that plan even when some of its shadows have already committed.
func (l *Blnk) runShadowCommit(ctx context.Context, parentID, commitID string, amount *big.Int, supplied map[string]*big.Int) (map[string]*big.Int, error) {
	locker, err := l.lockShadowSettlement(ctx, parentID)
	if err != nil {
		return nil, err
	}
	defer l.releaseSingleLock(ctx, locker)
	work := settlementShadowWork(parentID, &model.Transaction{TransactionID: commitID, PreciseAmount: amount}, model.LineageTypeShadowCommit, supplied)
	entry, err := l.datasource.GetOutboxByTransactionID(ctx, work.TransactionID)
	if err != nil {
		return nil, err
	}
	if entry != nil && entry.Status == model.OutboxStatusCompleted {
		return nil, nil
	}
	shadows, err := l.datasource.GetTransactionsByShadowFor(ctx, parentID)
	if err != nil {
		return nil, fmt.Errorf("failed to get shadow transactions: %w", err)
	}
	if len(shadows) == 0 {
		if entry != nil {
			return nil, l.datasource.MarkOutboxCompleted(ctx, entry.ID)
		}
		return nil, nil
	}
	amounts := supplied
	hasDurablePlan := false
	if entry != nil {
		var payload shadowWorkPayload
		if err := json.Unmarshal(entry.Payload, &payload); err != nil {
			return nil, fmt.Errorf("failed to read durable shadow plan: %w", err)
		}
		if payload.ParentTransactionID != parentID || payload.CommitID != commitID {
			return nil, fmt.Errorf("shadow recovery work does not match its settlement")
		}
		if payload.Amounts != nil {
			hasDurablePlan = true
			amounts, err = decodeShadowPlan(payload)
			if err != nil {
				return nil, err
			}
		}
	}
	if amounts == nil {
		amounts, err = l.shadowCommitAmounts(ctx, parentID, commitID, shadows, amount)
		if err != nil {
			return nil, err
		}
		if amounts == nil {
			// Legacy full commitments still need a fixed replay plan.
			amounts = make(map[string]*big.Int)
			for _, shadow := range shadows {
				if shadow.Status != StatusInflight || shadow.PreciseAmount == nil {
					continue
				}
				done, err := l.datasource.GetTotalCommittedTransactions(ctx, shadow.TransactionID)
				if err != nil {
					return nil, err
				}
				left := new(big.Int).Sub(shadow.PreciseAmount, done)
				if left.Sign() > 0 {
					amounts[shadow.TransactionID] = left
				}
			}
		}
	}
	work = settlementShadowWork(parentID, &model.Transaction{TransactionID: commitID, PreciseAmount: amount}, model.LineageTypeShadowCommit, amounts)
	if entry == nil {
		if err := l.datasource.InsertLineageOutbox(ctx, work); err != nil {
			return nil, err
		}
		entry = work
	} else if !hasDurablePlan {
		if err := l.datasource.UpdateLineageOutboxPayload(ctx, work.TransactionID, work.Payload); err != nil {
			return nil, err
		}
	}
	if err := l.commitShadowAmounts(ctx, parentID, commitID, shadows, amounts); err != nil {
		return amounts, err
	}
	if err := l.datasource.MarkOutboxCompleted(ctx, entry.ID); err != nil {
		return amounts, err
	}
	return amounts, nil
}

// A void may release only the hold left after every committed main movement's
// shadow share has landed. Otherwise a delayed commit loses its reserved funds.
func (l *Blnk) requireShadowCommitsLanded(ctx context.Context, parentID string) error {
	entries, err := l.datasource.GetPendingShadowCommitOutbox(ctx, parentID)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		var payload shadowWorkPayload
		if err := json.Unmarshal(entry.Payload, &payload); err != nil {
			return err
		}
		if payload.Amounts == nil || payload.CommitID == "" {
			return fmt.Errorf("%w for %s", errPriorShadowCommitPending, parentID)
		}
		amounts, err := decodeShadowPlan(payload)
		if err != nil {
			return err
		}
		for shadowID, amount := range amounts {
			if amount.Sign() == 0 {
				continue
			}
			prior, err := l.findInflightActionByRef(ctx, shadowID, InflightActionCommit, amount, shadowCommitReference(payload.CommitID, shadowID))
			if err != nil {
				return err
			}
			if prior == nil {
				return fmt.Errorf("%w for %s", errPriorShadowCommitPending, parentID)
			}
		}
	}
	return nil
}
