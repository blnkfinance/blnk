package blnk

import (
	"context"
	"fmt"

	"github.com/blnkfinance/blnk/model"
)

// validateSettlementBeforePosting rechecks the specific hold after the balance
// snapshots have been read under their locks. The earlier inflight lock may
// expire while a settlement waits to post; aggregate inflight balances alone
// cannot prove that this hold still owns the requested funds. A concurrent
// settlement after these reads changes the balance versions and makes the
// atomic balance write fail instead.
func (l *Blnk) validateSettlementBeforePosting(ctx context.Context, transaction *model.Transaction) error {
	if transaction.Status != StatusCommit && transaction.Status != StatusVoid {
		return nil
	}
	if transaction.ParentTransaction == "" {
		return fmt.Errorf("settlement requires an inflight parent transaction")
	}
	hold, err := l.datasource.GetTransaction(ctx, transaction.ParentTransaction)
	if err != nil {
		return fmt.Errorf("failed to reload inflight settlement parent: %w", err)
	}
	if err := l.validateInflightTransaction(ctx, hold); err != nil {
		return err
	}
	if hold.Source != transaction.Source || hold.Destination != transaction.Destination || hold.Currency != transaction.Currency || transaction.Inflight {
		return fmt.Errorf("settlement does not match its inflight transaction")
	}
	if hold.PreciseAmount == nil || transaction.PreciseAmount == nil || transaction.PreciseAmount.Sign() <= 0 {
		return fmt.Errorf("settlement amount must be positive")
	}
	remaining, err := l.calculateRemainingAmount(ctx, hold)
	if err != nil {
		return err
	}
	if remaining.Sign() <= 0 {
		return fmt.Errorf("cannot settle. Transaction already committed")
	}
	if transaction.Status == StatusVoid && transaction.PreciseAmount.Cmp(remaining) != 0 {
		// A concurrent partial commit changes the amount a void must release.
		// Keep this retryable: the next worker attempt recomputes the remainder.
		return fmt.Errorf("inflight amount changed before void; retry with the remaining amount")
	}
	if transaction.Status == StatusCommit && transaction.PreciseAmount.Cmp(remaining) > 0 {
		// A full commit materializes the remainder before acquiring balance
		// locks. Retry from the outer validation so nil/zero recomputes it;
		// an explicit amount that is now too large is rejected there.
		return fmt.Errorf("inflight amount changed before commit; retry with the remaining amount")
	}
	if err := l.validateRequestedAmount(hold, transaction.PreciseAmount, remaining); err != nil {
		return err
	}
	return nil
}
