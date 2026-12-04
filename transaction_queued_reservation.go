package blnk

import (
	"context"
	"fmt"
	"math/big"

	"github.com/blnkfinance/blnk/model"
)

// consumeQueuedReservation removes this payment's reservation from the in-memory
// snapshot before applying its debit. Other queued payments remain reserved. The
// caller holds the balance locks; coalesced batches consume one reservation at a
// time as they apply each payment to the same snapshot.
func (l *Blnk) consumeQueuedReservation(ctx context.Context, transaction *model.Transaction, source, destination *model.Balance) error {
	if !l.Config().Transaction.EnableQueuedChecks || transaction.ParentTransaction == "" {
		return nil
	}
	original, err := l.datasource.GetTransaction(ctx, transaction.ParentTransaction)
	if err != nil {
		return fmt.Errorf("failed to load queued reservation: %w", err)
	}
	if original.Status != StatusQueued {
		return nil
	}
	settled, err := l.datasource.QueuedTransactionHasChild(ctx, original.TransactionID)
	if err != nil {
		return fmt.Errorf("failed to check queued reservation: %w", err)
	}
	if settled {
		return fmt.Errorf("queued transaction %s has already been processed", original.TransactionID)
	}
	if original.Source != source.BalanceID || original.Destination != destination.BalanceID || original.PreciseAmount == nil || original.PreciseAmount.Sign() < 0 {
		return fmt.Errorf("queued transaction does not match its reservation")
	}
	if source.QueuedDebitBalance != nil {
		if source.QueuedDebitBalance.Cmp(original.PreciseAmount) < 0 {
			return fmt.Errorf("queued debit reservation is smaller than its transaction")
		}
		source.QueuedDebitBalance = new(big.Int).Sub(source.QueuedDebitBalance, original.PreciseAmount)
	}
	if source.BalanceID != destination.BalanceID && destination.QueuedCreditBalance != nil {
		destination.QueuedCreditBalance = new(big.Int).Sub(destination.QueuedCreditBalance, original.PreciseAmount)
	}
	return nil
}
