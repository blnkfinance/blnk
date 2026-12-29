package blnk

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

func TestRefundPreparationKeepsOriginalAccountingFieldsImmutable(t *testing.T) {
	for _, metadata := range []map[string]interface{}{nil, {}, {"reason": "requested"}} {
		t.Run(fmt.Sprint(metadata), func(t *testing.T) {
			original := originalForRefund()
			original.PreciseAmount = big.NewInt(10000)
			original.MetaData["allow_overdraft"] = false
			before := original.Clone()
			refund := prepareRefundTransaction(original, RefundOptions{MetaData: metadata})
			setTransactionMetadata(refund)
			require.Equal(t, before.MetaData, original.MetaData, "queuing a reversal must not rewrite its original accounting controls")
			refund.PreciseAmount.Add(refund.PreciseAmount, big.NewInt(1))
			require.Equal(t, before.PreciseAmount, original.PreciseAmount, "refund arithmetic must not alias the original amount")
		})
	}
}

func TestRefundBatchNestedFailuresCannotBecomeSuccessfulReplay(t *testing.T) {
	failure := errors.New("refund ledger write failed")
	already := &errTransactionAlreadyRefunded{transactionID: "already"}
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"nested join", errors.Join(errors.Join(already, failure), already)},
		{"wrapped join", fmt.Errorf("refund batch: %w", errors.Join(already, failure))},
		{"wrapped nested join", errors.Join(fmt.Errorf("worker: %w", errors.Join(already, failure)), already)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			applied := []*model.Transaction{{TransactionID: "completed"}}
			got, err := reconcileRefundBatchResults(applied, tc.err)
			require.Equal(t, applied, got)
			require.ErrorIs(t, err, failure, "a completed sibling must not hide an unrefunded leg")
			require.False(t, allRefundBatchErrorsAreAlreadyRefunded(tc.err))
			require.False(t, isTransactionAlreadyRefundedError(err))
			require.NotContains(t, err.Error(), "has already been refunded", "the mixed failure must not classify as a replay conflict")
		})
	}
}

func TestRefundBatchRecursiveFilteringPreservesFatalCauses(t *testing.T) {
	already := &errTransactionAlreadyRefunded{transactionID: "already"}
	fatalA, fatalB := errors.New("first write failed"), errors.New("second write failed")
	wrappedFatal := fmt.Errorf("ledger transaction: %w", fatalA)
	for _, tc := range []struct {
		name  string
		input error
		want  error
	}{
		{"nil", nil, nil},
		{"wrapped replay", fmt.Errorf("worker: %w", already), nil},
		{"nested only replays", errors.Join(already, fmt.Errorf("worker: %w", errors.Join(already, already))), nil},
		{"fatal context", wrappedFatal, wrappedFatal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, nonSkippableRefundBatchErrors(tc.input))
		})
	}
	filtered := nonSkippableRefundBatchErrors(errors.Join(already, errors.Join(wrappedFatal, fatalB)))
	require.ErrorIs(t, filtered, fatalA)
	require.ErrorIs(t, filtered, fatalB)
	require.Contains(t, filtered.Error(), "ledger transaction")
	require.NotContains(t, filtered.Error(), "already been refunded")
}

func TestRefundBatchVisitsEveryLegWithSameCreationTime(t *testing.T) {
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	b.Config().Transaction.BatchSize = 2
	source, destination := newBalancePair(t, ds)
	parent := model.GenerateUUIDWithSuffix("batch")
	created := time.Now().UTC()
	var legIDs []string
	for i := 0; i < 9; i++ {
		leg := &model.Transaction{
			TransactionID: model.GenerateUUIDWithSuffix("txn"), ParentTransaction: parent,
			Reference: model.GenerateUUIDWithSuffix("ref"), CreatedAt: created,
			Source: source.BalanceID, Destination: destination.BalanceID,
			Amount: 1, Precision: 100, Currency: "USD", AllowOverdraft: true, Status: StatusApplied,
		}
		model.ApplyPrecision(leg)
		applied, err := b.RecordTransaction(ctx, leg)
		require.NoError(t, err)
		legIDs = append(legIDs, applied.TransactionID)
	}

	refunds, err := b.ProcessRefundsInBatches(ctx, parent, RefundOptions{SkipQueue: true})
	require.NoError(t, err)
	var refundedIDs []string
	for _, refund := range refunds {
		refundedIDs = append(refundedIDs, refund.ParentTransaction)
	}
	require.ElementsMatch(t, legIDs, refundedIDs)
	for _, id := range []string{source.BalanceID, destination.BalanceID} {
		balance, err := ds.GetBalanceByIDLite(id)
		require.NoError(t, err)
		require.Zero(t, balance.Balance.Sign())
	}
}

func TestRefundDistinguishesRelatedPaymentFromLegacyFullReversal(t *testing.T) {
	for _, tc := range []struct {
		name            string
		childAmount     float64
		alreadyRefunded bool
	}{
		{"one-unit return payment", 1, false},
		{"legacy full refund with generated reference", 100, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			b, ds := newCoreTestBlnk(t)
			source, destination := newBalancePair(t, ds)
			original := recordAppliedTxn(t, b, source.BalanceID, destination.BalanceID, 100)
			_, err := b.QueueTransaction(ctx, &model.Transaction{
				ParentTransaction: original.TransactionID, Reference: model.GenerateUUIDWithSuffix("ref"),
				Source: destination.BalanceID, Destination: source.BalanceID, Currency: "USD",
				Amount: tc.childAmount, Precision: 100, SkipQueue: true,
			})
			require.NoError(t, err)

			refund, err := b.RefundTransaction(ctx, original.TransactionID, true)
			if tc.alreadyRefunded {
				require.True(t, isTransactionAlreadyRefundedError(err))
				require.Nil(t, refund)
				require.Equal(t, "0", balanceOf(t, ds, source.BalanceID))
				require.Equal(t, "0", balanceOf(t, ds, destination.BalanceID))
				return
			}
			require.NoError(t, err)
			require.Equal(t, "10000", refund.PreciseAmount.String())
			require.Equal(t, "100", balanceOf(t, ds, source.BalanceID))
			require.Equal(t, "-100", balanceOf(t, ds, destination.BalanceID))
			_, err = b.RefundTransaction(ctx, original.TransactionID, true)
			require.True(t, isTransactionAlreadyRefundedError(err))
		})
	}
}

func TestRefundRetryRecognizesHistoricalVoidReversals(t *testing.T) {
	for _, tc := range []struct {
		name, reference               string
		queued, inflight, wantBlocked bool
	}{
		{name: "booked generated reference", reference: "ref", inflight: true, wantBlocked: true},
		{name: "queued generated reference", reference: "ref", queued: true, inflight: true, wantBlocked: true},
		{name: "booked canonical reference", reference: "canonical", inflight: true, wantBlocked: true},
		{name: "unrelated booked hold", reference: "deposit", inflight: true},
		{name: "settled payment with generated reference", reference: "ref"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			b, ds := newCoreTestBlnk(t)
			source, destination := newBalancePair(t, ds)
			hold, err := b.QueueTransaction(ctx, &model.Transaction{
				Reference: model.GenerateUUIDWithSuffix("hold"), Source: source.BalanceID, Destination: destination.BalanceID,
				Amount: 60, Precision: 100, Currency: "USD", AllowOverdraft: true, Inflight: true, SkipQueue: true,
			})
			require.NoError(t, err)
			voided, err := b.VoidInflightTransaction(ctx, hold.TransactionID)
			require.NoError(t, err)
			ref := model.GenerateUUIDWithSuffix(tc.reference)
			if tc.reference == "canonical" {
				ref = model.RefundReference(voided.TransactionID)
			}
			_, err = b.QueueTransaction(ctx, &model.Transaction{
				Reference: ref, ParentTransaction: voided.TransactionID,
				Source: voided.Destination, Destination: voided.Source,
				PreciseAmount: voided.PreciseAmount, Precision: voided.Precision, Currency: voided.Currency,
				AllowOverdraft: true, Inflight: tc.inflight, SkipQueue: !tc.queued,
			})
			require.NoError(t, err)
			refund, err := b.RefundTransaction(ctx, voided.TransactionID, true)
			if !tc.wantBlocked {
				require.NoError(t, err)
				require.Equal(t, StatusInflight, refund.Status)
				return
			}
			require.True(t, isTransactionAlreadyRefundedError(err), "unexpected retry error: %v", err)
			require.Nil(t, refund)
			snapshot, err := ds.GetBalanceByIDLite(source.BalanceID)
			require.NoError(t, err)
			require.Zero(t, snapshot.InflightDebitBalance.Sign(), "a retry must not create a second hold in the corrected direction")
		})
	}
}

// A refund counts from the day it is made: past balances keep showing the
// payment. The rollback of a failed batch is dated to the item it reverses, so
// that no past balance shows a payment that never stood.
func TestRefundCountsInPastBalancesFromTheDayItIsMade(t *testing.T) {
	b, ds := newCoreTestBlnk(t)
	ctx := context.Background()
	paidOn, between := time.Now().AddDate(0, 0, -10), time.Now().AddDate(0, 0, -5)
	pay := func(t *testing.T, parent string, on time.Time) (paid *model.Transaction, destination string) {
		src, dst := newBalancePair(t, ds)
		paid, err := b.QueueTransaction(ctx, &model.Transaction{
			Reference: model.GenerateUUIDWithSuffix("ref"), ParentTransaction: parent,
			Source: src.BalanceID, Destination: dst.BalanceID, Amount: 100, Precision: 100, Currency: "USD",
			AllowOverdraft: true, SkipQueue: true, EffectiveDate: &on,
		})
		require.NoError(t, err)
		return paid, dst.BalanceID
	}
	requireBalances := func(t *testing.T, id, past, now string) {
		t.Helper()
		at, err := ds.GetBalanceAtTime(ctx, id, between, false)
		require.NoError(t, err)
		require.Equal(t, past, at.Balance.String(), "balance between the payment and its reversal")
		require.Equal(t, now, balanceOf(t, ds, id), "balance now")
	}

	t.Run("refund", func(t *testing.T) {
		paid, destination := pay(t, "", paidOn)
		requireBalances(t, destination, "10000", "10000")
		_, err := b.RefundTransaction(ctx, paid.TransactionID, true)
		require.NoError(t, err)
		requireBalances(t, destination, "10000", "0")
	})
	t.Run("batch rollback", func(t *testing.T) {
		batch := model.GenerateUUIDWithSuffix("bulk")
		_, destination := pay(t, batch, paidOn)
		refunded, err := b.refundBatchTransactions(ctx, batch)
		require.NoError(t, err)
		require.Equal(t, 1, refunded)
		requireBalances(t, destination, "0", "0")
	})
	t.Run("refund of a payment dated ahead", func(t *testing.T) {
		dueOn := time.Now().AddDate(0, 0, 10)
		paid, destination := pay(t, "", dueOn)
		_, err := b.RefundTransaction(ctx, paid.TransactionID, true)
		require.NoError(t, err)
		at, err := ds.GetBalanceAtTime(ctx, destination, time.Now().AddDate(0, 0, 5), false)
		require.NoError(t, err)
		require.Equal(t, "0", at.Balance.String(), "the refund does not count before the payment does")
	})
}
