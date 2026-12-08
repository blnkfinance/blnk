package blnk

import (
	"context"
	"math/big"
	"testing"

	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

// A split item inside a bulk batch names the item as its parent_transaction
// and the batch as QUEUED_PARENT_TRANSACTION. A parent commit or void of the
// batch must still see such a leg while it is queued, otherwise it settles the
// booked legs and leaves the queued leg's hold open.
func TestInflightBatchActionSeesQueuedLegOfSplitItem(t *testing.T) {
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	t.Cleanup(func() { _ = b.Close() })
	src, dst := newBalancePair(t, ds)

	batchID := model.GenerateUUIDWithSuffix("bulk")
	itemID := model.GenerateUUIDWithSuffix("txn")
	ref := model.GenerateUUIDWithSuffix("leg")
	leg := &model.Transaction{
		TransactionID: model.GenerateUUIDWithSuffix("txn"), ParentTransaction: itemID,
		Reference: ref, Source: src.BalanceID, Destination: dst.BalanceID,
		Amount: 10, Precision: 100, Currency: "USD", Status: StatusQueued,
		MetaData: map[string]interface{}{"inflight": true, "QUEUED_PARENT_TRANSACTION": batchID},
	}
	leg.PreciseAmount = big.NewInt(1000)
	model.ApplyPrecision(leg)
	leg.Hash = leg.HashTxn()
	_, err := ds.RecordTransaction(ctx, leg)
	require.NoError(t, err)

	legs, err := ds.GetInflightTransactionsByParentID(ctx, batchID, 100, 0)
	require.NoError(t, err)
	require.Len(t, legs, 1, "a queued leg linked to the batch by QUEUED_PARENT_TRANSACTION must be returned")
	require.Equal(t, leg.TransactionID, legs[0].TransactionID)
}
