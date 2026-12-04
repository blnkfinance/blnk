package blnk

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"testing"

	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

func TestRefundVoidRestoresTheReleasedHold(t *testing.T) {
	for _, partial := range []bool{false, true} {
		t.Run(fmt.Sprintf("partial_commit=%t", partial), func(t *testing.T) {
			b, ds := newCoreTestBlnk(t)
			source, destination := newBalancePair(t, ds)
			hold, err := b.QueueTransaction(context.Background(), &model.Transaction{
				Reference: model.GenerateUUIDWithSuffix("hold"), Source: source.BalanceID, Destination: destination.BalanceID,
				Amount: 60, Precision: 100, Currency: "USD", AllowOverdraft: true, Inflight: true, SkipQueue: true,
			})
			require.NoError(t, err)
			if partial {
				_, err := b.CommitInflightTransaction(context.Background(), hold.TransactionID, big.NewInt(2000))
				require.NoError(t, err)
			}
			beforeSource, err := ds.GetBalanceByIDLite(source.BalanceID)
			require.NoError(t, err)
			beforeDestination, err := ds.GetBalanceByIDLite(destination.BalanceID)
			require.NoError(t, err)
			voided, err := b.VoidInflightTransaction(context.Background(), hold.TransactionID)
			require.NoError(t, err)
			refund, err := b.RefundTransaction(context.Background(), voided.TransactionID, true)
			require.NoError(t, err)
			require.Equal(t, StatusInflight, refund.Status, "reversing a void reopens the released reservation")
			afterSource, err := ds.GetBalanceByIDLite(source.BalanceID)
			require.NoError(t, err)
			afterDestination, err := ds.GetBalanceByIDLite(destination.BalanceID)
			require.NoError(t, err)
			for _, pair := range [][2]*model.Balance{{beforeSource, afterSource}, {beforeDestination, afterDestination}} {
				require.Equal(t, pair[0].Balance, pair[1].Balance, "a void reversal must not settle money")
				require.Equal(t, pair[0].InflightDebitBalance, pair[1].InflightDebitBalance, "a void reversal must restore the original debit reservation")
				require.Equal(t, pair[0].InflightCreditBalance, pair[1].InflightCreditBalance, "a void reversal must restore the original credit reservation")
			}
			_, err = b.RefundTransaction(context.Background(), voided.TransactionID, true)
			require.True(t, isTransactionAlreadyRefundedError(err), "same-direction void reversals must still prevent duplicate refunds")
			_, err = b.CommitInflightTransaction(context.Background(), refund.TransactionID, nil)
			require.NoError(t, err)
			settledSource, err := ds.GetBalanceByIDLite(source.BalanceID)
			require.NoError(t, err)
			settledDestination, err := ds.GetBalanceByIDLite(destination.BalanceID)
			require.NoError(t, err)
			require.Equal(t, "-6000", settledSource.Balance.String(), "the reopened hold settles in its original direction")
			require.Equal(t, "6000", settledDestination.Balance.String())
			require.Zero(t, settledSource.InflightDebitBalance.Sign())
			require.Zero(t, settledDestination.InflightCreditBalance.Sign())
		})
	}
}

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
