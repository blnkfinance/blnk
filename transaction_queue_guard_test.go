package blnk

import (
	"context"
	"math/big"
	"testing"

	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestQueuedReservationRequiresAcceptedExecution(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*model.Transaction)
	}{
		{"amount", func(txn *model.Transaction) { txn.PreciseAmount = big.NewInt(80) }},
		{"currency", func(txn *model.Transaction) { txn.Currency = "EUR" }},
		{"precision", func(txn *model.Transaction) { txn.Precision = 100 }},
		{"reference", func(txn *model.Transaction) { txn.Reference += "_other" }},
		{"inflight", func(txn *model.Transaction) { txn.Inflight = false }},
		{"atomic", func(txn *model.Transaction) { txn.Atomic = false }},
		{"atomic parent", func(txn *model.Transaction) { txn.MetaData["QUEUED_PARENT_TRANSACTION"] = "bulk_other" }},
		{"unlimited overdraft", func(txn *model.Transaction) { txn.AllowOverdraft = true }},
		{"overdraft limit", func(txn *model.Transaction) { txn.OverdraftLimit = 100 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, ds := newDryRunFailureBlnk(t)
			accepted := dryRunTxn("accepted", "source", "dest", 40, StatusQueued)
			accepted.MetaData = map[string]interface{}{"inflight": true, "atomic": true, "QUEUED_PARENT_TRANSACTION": "bulk_accepted"}
			task := createQueueCopy(accepted, accepted.Reference)
			restoreTransactionFlagsFromMetadata(task)
			ds.On("GetTransaction", mock.Anything, accepted.TransactionID).Return(accepted, nil).Twice()
			source, destination := dryRunBalance("source", 100, 0, 0), dryRunBalance("dest", 0, 0, 0)
			source.QueuedDebitBalance, destination.QueuedCreditBalance = big.NewInt(40), big.NewInt(40)
			require.NoError(t, b.consumeQueuedReservation(context.Background(), task, source, destination))
			tc.change(task)
			require.ErrorContains(t, b.consumeQueuedReservation(context.Background(), task, source, destination), "does not match its reservation")
			require.Equal(t, "40", source.QueuedDebitBalance.String())
			require.Equal(t, "40", destination.QueuedCreditBalance.String())
		})
	}
}

func TestQueuedReferenceDriftCannotDebitAgainOnRecovery(t *testing.T) {
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	funding, source := newBalancePair(t, ds)
	_, destination := newBalancePair(t, ds)
	recordAppliedTxn(t, b, funding.BalanceID, source.BalanceID, 100)
	pending, err := b.QueueTransaction(ctx, &model.Transaction{
		Source: source.BalanceID, Destination: destination.BalanceID,
		Reference: model.GenerateUUIDWithSuffix("reservation"), Amount: 40, Precision: 100, Currency: "USD",
	})
	require.NoError(t, err)
	task := createQueueCopy(pending, pending.Reference)
	task.Reference += "_other"
	_, err = b.ProcessQueuedTransaction(ctx, task, false)
	assert.ErrorContains(t, err, "does not match its reservation")
	require.NoError(t, NewQueuedTransactionRecoveryProcessor(b).processStuckTransaction(ctx, pending))
	assert.Equal(t, "6000", balanceOf(t, ds, source.BalanceID))
	assert.Equal(t, "4000", balanceOf(t, ds, destination.BalanceID))
}

func TestCoalescedExecutionCannotTurnAHoldIntoAPayment(t *testing.T) {
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	source, destination := newBalancePair(t, ds)
	var tasks []*model.Transaction
	for _, inflight := range []bool{false, true} {
		pending, err := b.QueueTransaction(ctx, &model.Transaction{
			Source: source.BalanceID, Destination: destination.BalanceID, Inflight: inflight, AllowOverdraft: true,
			Reference: model.GenerateUUIDWithSuffix("batch"), Amount: 10, Precision: 100, Currency: "USD",
		})
		require.NoError(t, err)
		tasks = append(tasks, createQueueCopy(pending, pending.Reference))
	}
	tasks[1].Inflight = false
	err := b.persistQueuedTransactionBatch(ctx, tasks, nil)
	assert.ErrorContains(t, err, "does not match its reservation")
	assert.Equal(t, "0", balanceOf(t, ds, destination.BalanceID))
	tasks[1].Inflight = true
	require.NoError(t, b.persistQueuedTransactionBatch(ctx, tasks, nil))
	after, err := ds.GetBalanceByIDLite(destination.BalanceID)
	require.NoError(t, err)
	require.Equal(t, "1000", after.Balance.String())
	require.Equal(t, "1000", after.InflightCreditBalance.String())
}
