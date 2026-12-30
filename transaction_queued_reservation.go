package blnk

import (
	"context"
	"fmt"
	"math/big"

	"github.com/blnkfinance/blnk/model"
)

// A queued delivery must describe the payment we accepted, even when
// pending debits do not count towards the available balance. The flags
// are stored in metadata on the accepted row.
func matchesQueuedDelivery(original, task *model.Transaction) bool {
	if task.ParentTransaction != original.TransactionID || task.Reference != original.Reference+"_q" ||
		task.Source != original.Source || task.Destination != original.Destination ||
		task.Currency != original.Currency || task.Precision != original.Precision ||
		original.PreciseAmount == nil || task.PreciseAmount == nil ||
		original.PreciseAmount.Sign() < 0 || task.PreciseAmount.Cmp(original.PreciseAmount) != 0 {
		return false
	}
	accepted := *original
	restoreTransactionFlagsFromMetadata(&accepted)
	acceptedBatch, _ := queuedAtomicBatchID(&accepted)
	taskBatch, _ := queuedAtomicBatchID(task)
	return acceptedBatch == taskBatch && accepted.Inflight == task.Inflight && accepted.Atomic == task.Atomic &&
		accepted.AllowOverdraft == task.AllowOverdraft && accepted.OverdraftLimit == task.OverdraftLimit
}

// consumeQueuedReservation removes this payment's reservation from the in-memory
// snapshot before applying its debit. Other queued payments remain reserved. The
// caller holds the balance locks; coalesced batches consume one reservation at a
// time as they apply each payment to the same snapshot.
func (l *Blnk) consumeQueuedReservation(ctx context.Context, transaction *model.Transaction, source, destination *model.Balance) error {
	return l.consumeQueuedReservationWithParents(ctx, transaction, source, destination, nil)
}

func (l *Blnk) consumeQueuedReservationWithParents(ctx context.Context, transaction *model.Transaction, source, destination *model.Balance, parents map[string]*model.Transaction) error {
	if transaction.ParentTransaction == "" {
		return nil
	}
	var original *model.Transaction
	if parents != nil {
		var ok bool
		original, ok = parents[transaction.ParentTransaction]
		if !ok {
			// A legacy grouping parent need not have its own transaction.
			if !l.Config().Transaction.EnableQueuedChecks {
				return nil
			}
			return fmt.Errorf("failed to load queued reservation: transaction %s not found", transaction.ParentTransaction)
		}
	} else {
		var err error
		original, err = l.datasource.GetTransaction(ctx, transaction.ParentTransaction)
		if err != nil {
			// A legacy grouping parent need not have its own transaction.
			if !l.Config().Transaction.EnableQueuedChecks && isTransactionLookupNotFound(err, transaction.ParentTransaction) {
				return nil
			}
			return fmt.Errorf("failed to load queued reservation: %w", err)
		}
	}
	if original == nil {
		return fmt.Errorf("missing queued reservation for %s", transaction.ParentTransaction)
	}
	if original.Status != StatusQueued && original.Status != StatusScheduled {
		return nil
	}
	if !matchesQueuedDelivery(original, transaction) || original.Source != source.BalanceID || original.Destination != destination.BalanceID {
		return fmt.Errorf("queued transaction does not match its reservation")
	}
	if original.Status == StatusScheduled || !l.Config().Transaction.EnableQueuedChecks {
		return nil
	}
	settled, err := l.datasource.QueuedTransactionHasChild(ctx, original.TransactionID)
	if err != nil {
		return fmt.Errorf("failed to check queued reservation: %w", err)
	}
	if settled {
		return fmt.Errorf("queued transaction %s has already been processed", original.TransactionID)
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
