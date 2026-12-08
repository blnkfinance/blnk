package blnk

import (
	"errors"
	"fmt"
	"math/big"
	"testing"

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
