package blnk

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"testing"

	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

// voidedHold is a 60.00 USD hold that has been voided, optionally after a
// partial commit of 20.00.
type voidedHold struct {
	b           *Blnk
	ds          database.IDataSource
	source      *model.Balance
	destination *model.Balance
	other       *model.Balance
	hold        *model.Transaction
	committed   *model.Transaction
	voided      *model.Transaction
}

// newVoidedHold funds the source with 100.00 and holds 60.00 from it. The
// hold is voided, after a partial commit of 20.00 when partial is set.
func newVoidedHold(t *testing.T, partial, allowOverdraft bool) *voidedHold {
	t.Helper()
	b, ds := newCoreTestBlnk(t)
	source, destination := newBalancePair(t, ds)
	other, _ := newBalancePair(t, ds)
	recordAppliedTxn(t, b, other.BalanceID, source.BalanceID, 100)

	hold, err := b.QueueTransaction(context.Background(), &model.Transaction{
		Reference: model.GenerateUUIDWithSuffix("hold"), Source: source.BalanceID, Destination: destination.BalanceID,
		Amount: 60, Precision: 100, Currency: "USD", AllowOverdraft: allowOverdraft, Inflight: true, SkipQueue: true,
	})
	require.NoError(t, err)
	v := &voidedHold{b: b, ds: ds, source: source, destination: destination, other: other, hold: hold}
	if partial {
		v.committed, err = b.CommitInflightTransaction(context.Background(), hold.TransactionID, big.NewInt(2000))
		require.NoError(t, err)
	}
	v.voided, err = b.VoidInflightTransaction(context.Background(), hold.TransactionID)
	require.NoError(t, err)
	require.Equal(t, StatusVoid, v.voided.Status)
	return v
}

func (v *voidedHold) balances(t *testing.T) (*model.Balance, *model.Balance) {
	t.Helper()
	source, err := v.ds.GetBalanceByIDLite(v.source.BalanceID)
	require.NoError(t, err)
	destination, err := v.ds.GetBalanceByIDLite(v.destination.BalanceID)
	require.NoError(t, err)
	return source, destination
}

func requireBalanceAmounts(t *testing.T, balance *model.Balance, settled, inflightDebit, inflightCredit string) {
	t.Helper()
	require.Equal(t, settled, balance.Balance.String(), "settled balance")
	require.Equal(t, inflightDebit, balance.InflightDebitBalance.String(), "inflight debit")
	require.Equal(t, inflightCredit, balance.InflightCreditBalance.String(), "inflight credit")
}

func TestRefundOfVoidReopensTheHoldInItsOriginalDirection(t *testing.T) {
	for _, partial := range []bool{false, true} {
		t.Run(fmt.Sprintf("partial_commit=%t", partial), func(t *testing.T) {
			v := newVoidedHold(t, partial, false)
			// Only what the void released is reopened: 60.00, or the 40.00
			// left after the partial commit of 20.00.
			reopened, sourceSettled, destinationSettled := "6000", "10000", "0"
			if partial {
				reopened, sourceSettled, destinationSettled = "4000", "8000", "2000"
			}
			beforeSource, beforeDestination := v.balances(t)
			requireBalanceAmounts(t, beforeSource, sourceSettled, "0", "0")
			requireBalanceAmounts(t, beforeDestination, destinationSettled, "0", "0")

			refund, err := v.b.RefundTransaction(context.Background(), v.voided.TransactionID, true)
			require.NoError(t, err)
			require.Equal(t, StatusInflight, refund.Status, "reversing a void reopens the released reservation")
			require.Equal(t, v.source.BalanceID, refund.Source, "the hold is reopened on the original source")
			require.Equal(t, v.destination.BalanceID, refund.Destination, "the hold is reopened on the original destination")
			require.Equal(t, v.voided.TransactionID, refund.ParentTransaction)
			require.Equal(t, reopened, refund.PreciseAmount.String())

			afterSource, afterDestination := v.balances(t)
			require.Equal(t, beforeSource.Balance.String(), afterSource.Balance.String(), "a void reversal must not settle money")
			require.Equal(t, beforeDestination.Balance.String(), afterDestination.Balance.String(), "a void reversal must not settle money")
			require.Equal(t, reopened, afterSource.InflightDebitBalance.String(), "the original debit reservation is restored")
			require.Equal(t, "0", afterSource.InflightCreditBalance.String())
			require.Equal(t, reopened, afterDestination.InflightCreditBalance.String(), "the original credit reservation is restored")
			require.Equal(t, "0", afterDestination.InflightDebitBalance.String())

			// The same-direction reversal is what marks the void as refunded.
			_, err = v.b.RefundTransaction(context.Background(), v.voided.TransactionID, true)
			require.True(t, isTransactionAlreadyRefundedError(err), "a second refund of the same void must be refused: %v", err)
			again, _ := v.balances(t)
			require.Equal(t, reopened, again.InflightDebitBalance.String(), "only one reopening persists")

			// The reopened hold is a normal hold: committing it settles in
			// the original direction and clears the reservation.
			_, err = v.b.CommitInflightTransaction(context.Background(), refund.TransactionID, nil)
			require.NoError(t, err)
			settledSource, settledDestination := v.balances(t)
			require.Equal(t, "4000", settledSource.Balance.String(), "100.00 funded, 60.00 moved out in total")
			require.Equal(t, "6000", settledDestination.Balance.String())
			requireBalanceAmounts(t, settledSource, "4000", "0", "0")
			requireBalanceAmounts(t, settledDestination, "6000", "0", "0")
		})
	}
}

// drainSource moves 70.00 out of the source, which leaves less than the
// voided hold needs, so the hold can only be reopened by overdrawing.
func (v *voidedHold) drainSource(t *testing.T) {
	t.Helper()
	recordAppliedTxn(t, v.b, v.source.BalanceID, v.other.BalanceID, 70)
}

func TestRefundOfVoidChecksFundsLikeANewHold(t *testing.T) {
	for _, partial := range []bool{false, true} {
		t.Run(fmt.Sprintf("partial_commit=%t", partial), func(t *testing.T) {
			v := newVoidedHold(t, partial, false)
			v.drainSource(t)
			before, _ := v.balances(t)

			preview, err := v.b.PreviewRefund(context.Background(), v.voided.TransactionID)
			require.NoError(t, err)
			require.False(t, preview.WouldApply, "a hold the source can no longer cover must not look refundable")
			require.NotNil(t, preview.Rejection)

			_, err = v.b.RefundTransaction(context.Background(), v.voided.TransactionID, true)
			require.Error(t, err)
			require.Contains(t, err.Error(), "insufficient funds")
			require.Equal(t, "insufficient_funds", preview.Rejection.Reason, "the preview rejects for the reason the real refund does")
			require.Contains(t, preview.Rejection.Message, "insufficient funds")
			require.False(t, isTransactionAlreadyRefundedError(err))

			after, _ := v.balances(t)
			requireBalanceAmounts(t, after, before.Balance.String(), "0", "0")

			// A rejected reopening leaves nothing behind that would block
			// a later refund once the money is back.
			recordAppliedTxn(t, v.b, v.other.BalanceID, v.source.BalanceID, 70)
			refund, err := v.b.RefundTransaction(context.Background(), v.voided.TransactionID, true)
			require.NoError(t, err)
			require.Equal(t, StatusInflight, refund.Status)
		})
	}
}

func TestRefundOfVoidKeepsTheOverdraftPolicyOfTheOriginalHold(t *testing.T) {
	v := newVoidedHold(t, false, true)
	v.drainSource(t)

	refund, err := v.b.RefundTransaction(context.Background(), v.voided.TransactionID, true)
	require.NoError(t, err, "a hold created with allow_overdraft can be reopened the same way")
	require.Equal(t, StatusInflight, refund.Status)
	source, destination := v.balances(t)
	requireBalanceAmounts(t, source, "3000", "6000", "0")
	requireBalanceAmounts(t, destination, "0", "0", "6000")
}

func TestReopenedHoldCanBeVoidedAndReopenedAgain(t *testing.T) {
	v := newVoidedHold(t, true, false)
	refund, err := v.b.RefundTransaction(context.Background(), v.voided.TransactionID, true)
	require.NoError(t, err)

	voided, err := v.b.VoidInflightTransaction(context.Background(), refund.TransactionID)
	require.NoError(t, err)
	source, destination := v.balances(t)
	requireBalanceAmounts(t, source, "8000", "0", "0")
	requireBalanceAmounts(t, destination, "2000", "0", "0")

	// The second void is its own transaction and is refundable once.
	again, err := v.b.RefundTransaction(context.Background(), voided.TransactionID, true)
	require.NoError(t, err)
	require.Equal(t, "4000", again.PreciseAmount.String())
	_, err = v.b.RefundTransaction(context.Background(), voided.TransactionID, true)
	require.True(t, isTransactionAlreadyRefundedError(err))
	_, err = v.b.CommitInflightTransaction(context.Background(), again.TransactionID, big.NewInt(1500))
	require.NoError(t, err)
	source, destination = v.balances(t)
	requireBalanceAmounts(t, source, "6500", "2500", "0")
	requireBalanceAmounts(t, destination, "3500", "0", "2500")
}

func TestRefundOfVoidMatchesItsDryRun(t *testing.T) {
	for _, partial := range []bool{false, true} {
		t.Run(fmt.Sprintf("partial_commit=%t", partial), func(t *testing.T) {
			v := newVoidedHold(t, partial, false)
			beforeSource, beforeDestination := v.balances(t)

			preview, err := v.b.PreviewRefund(context.Background(), v.voided.TransactionID)
			require.NoError(t, err)
			require.True(t, preview.WouldApply)
			require.Equal(t, StatusInflight, preview.Status)

			previewSource, previewDestination := v.balances(t)
			require.Equal(t, beforeSource.InflightDebitBalance.String(), previewSource.InflightDebitBalance.String(), "a preview writes nothing")
			require.Equal(t, beforeDestination.InflightCreditBalance.String(), previewDestination.InflightCreditBalance.String(), "a preview writes nothing")

			refund, err := v.b.RefundTransaction(context.Background(), v.voided.TransactionID, true)
			require.NoError(t, err)
			require.Equal(t, refund.PreciseAmount.String(), preview.PreciseAmount)

			afterSource, afterDestination := v.balances(t)
			projected := map[string]model.BalanceProjection{}
			for _, projection := range preview.Balances {
				projected[projection.BalanceID] = projection
			}
			for _, actual := range []*model.Balance{afterSource, afterDestination} {
				projection, ok := projected[actual.BalanceID]
				require.True(t, ok, "balance %s missing from the preview", actual.BalanceID)
				require.Equal(t, actual.Balance.String(), projection.ResultingBalance)
				require.Equal(t, actual.InflightDebitBalance.String(), projection.ResultingInflightDebitBalance)
				require.Equal(t, actual.InflightCreditBalance.String(), projection.ResultingInflightCreditBalance)
			}

			// Once reopened, a preview of the same refund reports it as done.
			preview, err = v.b.PreviewRefund(context.Background(), v.voided.TransactionID)
			require.NoError(t, err)
			require.False(t, preview.WouldApply)
			require.NotNil(t, preview.Rejection)
			require.Contains(t, preview.Rejection.Message, "has already been refunded")
		})
	}
}

// Refunding the hold itself reverses what was committed and reopens what was
// voided, so a partly committed hold is put back exactly as it was.
func TestRefundOfPartlyCommittedHoldReversesTheCommitAndReopensTheRemainder(t *testing.T) {
	v := newVoidedHold(t, true, false)

	refunds, err := v.b.ProcessRefundsInBatches(context.Background(), v.hold.TransactionID, RefundOptions{SkipQueue: true})
	require.NoError(t, err)
	require.Len(t, refunds, 2)

	var settled, reopened *model.Transaction
	for _, refund := range refunds {
		if refund.Inflight {
			reopened = refund
		} else {
			settled = refund
		}
	}
	require.NotNil(t, settled)
	require.NotNil(t, reopened)
	require.Equal(t, v.committed.TransactionID, settled.ParentTransaction)
	require.Equal(t, v.destination.BalanceID, settled.Source, "settled money goes back the other way")
	require.Equal(t, "2000", settled.PreciseAmount.String())
	require.Equal(t, v.voided.TransactionID, reopened.ParentTransaction)
	require.Equal(t, v.source.BalanceID, reopened.Source, "the voided remainder is held again in its original direction")
	require.Equal(t, "4000", reopened.PreciseAmount.String())

	source, destination := v.balances(t)
	requireBalanceAmounts(t, source, "10000", "4000", "0")
	requireBalanceAmounts(t, destination, "0", "0", "4000")

	_, err = v.b.ProcessRefundsInBatches(context.Background(), v.hold.TransactionID, RefundOptions{SkipQueue: true})
	require.Error(t, err)
	require.True(t, isTransactionAlreadyRefundedError(err), "every leg is already reversed: %v", err)
	again, _ := v.balances(t)
	requireBalanceAmounts(t, again, "10000", "4000", "0")
}

func TestRefundOfFullyVoidedHoldReopensIt(t *testing.T) {
	v := newVoidedHold(t, false, false)

	refunds, err := v.b.ProcessRefundsInBatches(context.Background(), v.hold.TransactionID, RefundOptions{SkipQueue: true})
	require.NoError(t, err)
	require.Len(t, refunds, 1)
	require.True(t, refunds[0].Inflight)
	require.Equal(t, "6000", refunds[0].PreciseAmount.String())
	source, destination := v.balances(t)
	requireBalanceAmounts(t, source, "10000", "6000", "0")
	requireBalanceAmounts(t, destination, "0", "0", "6000")
}

func TestQueuedRefundOfVoidIsNotDuplicated(t *testing.T) {
	v := newVoidedHold(t, false, false)

	first, err := v.b.RefundTransaction(context.Background(), v.voided.TransactionID, false)
	require.NoError(t, err)
	require.Equal(t, v.source.BalanceID, first.Source, "a queued reopening keeps the original direction too")
	require.True(t, first.Inflight)

	_, err = v.b.RefundTransaction(context.Background(), v.voided.TransactionID, false)
	require.True(t, isTransactionAlreadyRefundedError(err), "a second refund while the first is still queued: %v", err)
}

// A leg that fails to reopen must stay visible when another leg of the same
// refund was already reversed.
func TestRefundOfHoldKeepsTheReopeningFailureBesideAnAlreadyRefundedLeg(t *testing.T) {
	v := newVoidedHold(t, true, false)
	_, err := v.b.RefundTransaction(context.Background(), v.committed.TransactionID, true)
	require.NoError(t, err)
	v.drainSource(t)

	_, err = v.b.ProcessRefundsInBatches(context.Background(), v.hold.TransactionID, RefundOptions{SkipQueue: true})
	require.Error(t, err)
	require.Contains(t, err.Error(), "insufficient funds")
	require.False(t, isTransactionAlreadyRefundedError(err), "the failed reopening must not read as a replayed refund: %v", err)
}

func TestPrepareRefundOfVoidReopensWithoutTouchingTheOriginal(t *testing.T) {
	original := originalForRefund()
	original.Status = StatusVoid
	original.PreciseAmount = big.NewInt(4000)
	original.MetaData = map[string]interface{}{
		"type":                "deposit",
		"allow_overdraft":     true,
		"overdraft_limit":     float64(250),
		LineageProviderKey:    "card_funding",
		LineageFundAllocation: []interface{}{map[string]interface{}{"shadow": "x"}},
	}
	before := original.Clone()

	refund := prepareRefundTransaction(original, RefundOptions{
		SkipQueue: true,
		MetaData:  map[string]interface{}{"type": "refund"},
	})

	require.True(t, refund.Inflight)
	require.Empty(t, refund.Status, "status is reset so the queue can assign it")
	require.Equal(t, "bln_source", refund.Source, "a void is reversed in its original direction")
	require.Equal(t, "bln_destination", refund.Destination)
	require.Equal(t, original.TransactionID, refund.ParentTransaction)
	require.Equal(t, model.RefundReference(original.TransactionID), refund.Reference)
	require.Equal(t, "4000", refund.PreciseAmount.String())
	require.True(t, refund.AllowOverdraft, "the original hold allowed overdraft")
	require.Equal(t, float64(250), refund.OverdraftLimit)
	require.Equal(t, "refund", refund.MetaData["type"])
	require.Equal(t, "card_funding", refund.MetaData[LineageProviderKey], "the funding provider stays with the hold")
	require.NotContains(t, refund.MetaData, LineageFundAllocation, "the allocation is worked out again for the reopened hold")

	refund.PreciseAmount.Add(refund.PreciseAmount, big.NewInt(1))
	refund.MetaData["extra"] = true
	require.Equal(t, before.PreciseAmount, original.PreciseAmount)
	require.Equal(t, before.MetaData, original.MetaData)
	require.Equal(t, before.Source, original.Source)
	require.Equal(t, StatusVoid, original.Status)
}

func TestPrepareRefundOfVoidWithoutOverdraftDoesNotForceIt(t *testing.T) {
	for _, metadata := range []map[string]interface{}{nil, {}, {"allow_overdraft": false}} {
		t.Run(fmt.Sprint(metadata), func(t *testing.T) {
			original := originalForRefund()
			original.Status = StatusVoid
			original.MetaData = metadata

			refund := prepareRefundTransaction(original, RefundOptions{})

			require.True(t, refund.Inflight)
			require.False(t, refund.AllowOverdraft, "a reopened hold is funds-checked like a new one")
			require.Zero(t, refund.OverdraftLimit)
		})
	}
}

func TestPrepareRefundOfAppliedStillReversesSettledFunds(t *testing.T) {
	original := originalForRefund()

	refund := prepareRefundTransaction(original, RefundOptions{})

	require.False(t, refund.Inflight, "an applied refund settles, whatever the original's metadata says")
	require.True(t, refund.AllowOverdraft)
	require.Equal(t, "bln_destination", refund.Source)
	require.Equal(t, "bln_source", refund.Destination)
}

func TestValidateRefundAcceptsVoidAndRejectsOtherUnsettledStatuses(t *testing.T) {
	b, ds := newCoreTestBlnk(t)
	source, destination := newBalancePair(t, ds)
	for status, ok := range map[string]bool{StatusApplied: true, StatusVoid: true, StatusInflight: false, StatusQueued: false, StatusRejected: false} {
		t.Run(status, func(t *testing.T) {
			txn := &model.Transaction{TransactionID: model.GenerateUUIDWithSuffix("txn"), Source: source.BalanceID, Destination: destination.BalanceID, Status: status}
			err := b.validateTransactionForRefund(context.Background(), txn)
			if ok {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			require.Contains(t, err.Error(), "only APPLIED or VOID")
			require.False(t, errors.Is(err, &errTransactionAlreadyRefunded{}))
		})
	}
}

func TestPrepareRefundOfVoidKeepsABoundedOverdraftLimit(t *testing.T) {
	for _, tc := range []struct {
		allow bool
		limit float64
	}{{false, 60}, {true, 60}, {true, -1}} {
		t.Run(fmt.Sprintf("allow=%t/limit=%g", tc.allow, tc.limit), func(t *testing.T) {
			original := originalForRefund()
			original.Status = StatusVoid
			original.MetaData = map[string]interface{}{"allow_overdraft": tc.allow, "overdraft_limit": tc.limit}
			refund := prepareRefundTransaction(original, RefundOptions{})
			require.Equal(t, tc.allow, refund.AllowOverdraft)
			require.Equal(t, tc.limit, refund.OverdraftLimit)
		})
	}
}
