package blnk

import (
	"context"
	"testing"

	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRecoveryAttemptsBelongOnlyToTheQueuedOriginal(t *testing.T) {
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	queue := func(parent, note string, overdraft bool) *model.Transaction {
		source, dest := newBalancePair(t, ds)
		pending, err := b.QueueTransaction(ctx, &model.Transaction{
			Source: source.BalanceID, Destination: dest.BalanceID, AllowOverdraft: overdraft,
			Reference: model.GenerateUUIDWithSuffix("retry"), Amount: 10, Precision: 100, Currency: "USD",
			ParentTransaction: parent, MetaData: map[string]interface{}{"note": note},
		})
		require.NoError(t, err)
		return pending
	}
	first := queue("", "first", false)
	next := queue(first.TransactionID, "independent", true)
	processor := NewQueuedTransactionRecoveryProcessor(b)
	for i := 0; i < processor.maxRecoveryAttempts; i++ {
		require.ErrorContains(t, processor.processStuckTransaction(ctx, first), "insufficient funds")
	}

	stored, err := ds.GetTransaction(ctx, first.TransactionID)
	require.NoError(t, err)
	require.Equal(t, float64(processor.maxRecoveryAttempts), stored.MetaData["recovery_attempts"])
	linked, err := ds.GetTransaction(ctx, next.TransactionID)
	require.NoError(t, err)
	assert.NotContains(t, linked.MetaData, "recovery_attempts")
	assert.Equal(t, "independent", linked.MetaData["note"])
	require.NoError(t, processor.processStuckTransaction(ctx, linked))
	require.Equal(t, "1000", balanceOf(t, ds, next.Destination))
}

func TestMetadataCannotSpendRecoveryAttempts(t *testing.T) {
	for _, stage := range []string{"create", "patch"} {
		t.Run(stage, func(t *testing.T) {
			ctx := context.Background()
			b, ds := newCoreTestBlnk(t)
			source, dest := newBalancePair(t, ds)
			data := map[string]interface{}{"note": "mine", "recovery_attempts": 3, "recovery_status": "failed", "recovery_last_attempt": "stale"}
			txn := &model.Transaction{
				Source: source.BalanceID, Destination: dest.BalanceID,
				Reference: model.GenerateUUIDWithSuffix("metadata"), Amount: 10, Precision: 100, Currency: "USD",
			}
			if stage == "create" {
				txn.MetaData = data
			}
			pending, err := b.QueueTransaction(ctx, txn)
			require.NoError(t, err)
			if stage == "patch" {
				_, err = b.UpdateMetadata(ctx, pending.TransactionID, data)
				require.NoError(t, err)
			}
			stored, err := ds.GetTransaction(ctx, pending.TransactionID)
			require.NoError(t, err)
			require.Equal(t, "mine", stored.MetaData["note"])
			for _, key := range []string{"recovery_attempts", "recovery_status", "recovery_last_attempt"} {
				require.NotContains(t, stored.MetaData, key)
			}
			// An unfunded payment gets a retry. Injecting a spent budget
			// would immediately persist a terminal rejection instead.
			require.ErrorContains(t, NewQueuedTransactionRecoveryProcessor(b).processStuckTransaction(ctx, stored), "insufficient funds")
			require.Equal(t, 1, stored.MetaData["recovery_attempts"])
		})
	}
}

func TestMetadataCannotDetachPaymentFromFailedAtomicBatch(t *testing.T) {
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	bulk := queueLostAtomicBulk(t, b, ds, false, 10, 500)
	_, err := b.RejectTransaction(ctx, bulk.tasks[1], "insufficient funds")
	require.NoError(t, err)
	id := bulk.rows[0].TransactionID
	_, err = b.UpdateMetadata(ctx, id, map[string]interface{}{"QUEUED_PARENT_TRANSACTION": nil, "note": "keep"})
	require.NoError(t, err)
	pending, err := ds.GetTransaction(ctx, id)
	require.NoError(t, err)
	require.Equal(t, "keep", pending.MetaData["note"])
	require.NoError(t, NewQueuedTransactionRecoveryProcessor(b).processStuckTransaction(ctx, pending))
	require.Equal(t, "10000", balanceOf(t, ds, bulk.src))
	require.Equal(t, "0", balanceOf(t, ds, bulk.dsts[0]))
}
