package blnk

import (
	"context"
	"strings"
	"testing"

	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

// Refunding a VOID hold reopens it and is funds-checked. When the source
// cannot cover that hold the first attempt is rejected; after the source is
// funded again the retry must use the numbered reference from #506.
func TestVoidHoldRefundRejectedForInsufficientFundsRetriesWithRefund2(t *testing.T) {
	ctx := context.Background()
	v := newVoidedHold(t, false, false)
	require.Equal(t, StatusVoid, v.voided.Status)

	v.drainSource(t)
	beforeSource, beforeDestination := v.balances(t)

	first, err := v.b.RefundTransaction(ctx, v.voided.TransactionID, false)
	require.NoError(t, err)
	require.Equal(t, StatusQueued, first.Status)
	require.Equal(t, model.RefundReference(v.voided.TransactionID), first.Reference)

	stored, err := v.b.datasource.GetTransaction(ctx, first.TransactionID)
	require.NoError(t, err)
	_, err = v.b.ProcessQueuedTransaction(ctx, createQueueCopy(stored, stored.Reference), false)
	require.Error(t, err)
	require.Contains(t, strings.ToLower(err.Error()), "insufficient funds")
	rejectQueuedRefund(t, v.b, first)

	afterRejectSource, afterRejectDestination := v.balances(t)
	requireBalanceAmounts(t, afterRejectSource, beforeSource.Balance.String(), beforeSource.InflightDebitBalance.String(), beforeSource.InflightCreditBalance.String())
	requireBalanceAmounts(t, afterRejectDestination, beforeDestination.Balance.String(), beforeDestination.InflightDebitBalance.String(), beforeDestination.InflightCreditBalance.String())

	recordAppliedTxn(t, v.b, v.other.BalanceID, v.source.BalanceID, 70)
	retry, err := v.b.RefundTransaction(ctx, v.voided.TransactionID, true)
	require.NoError(t, err, "a rejected reopening must not block a retry")
	require.Equal(t, StatusInflight, retry.Status)
	require.Equal(t, model.RefundAttemptReference(v.voided.TransactionID, 2), retry.Reference)
	require.Equal(t, v.voided.TransactionID+"_refund_2", retry.Reference)

	source, destination := v.balances(t)
	requireBalanceAmounts(t, source, "10000", "6000", "0")
	requireBalanceAmounts(t, destination, "0", "0", "6000")
}
