package blnk

import (
	"testing"

	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func originalForRefund() *model.Transaction {
	return &model.Transaction{
		TransactionID: "txn_original",
		Reference:     "ref_original",
		Source:        "bln_source",
		Destination:   "bln_destination",
		Amount:        100,
		Precision:     100,
		Currency:      "USD",
		Description:   "customer deposit",
		Status:        StatusApplied,
		MetaData: map[string]interface{}{
			"type":     "deposit",
			"inflight": true,
			"atomic":   true,
		},
	}
}

// TestPrepareRefundInheritsWithoutOptions pins the historical behaviour: with
// no overrides the reversal still copies the original's description and
// metadata exactly.
func TestPrepareRefundInheritsWithoutOptions(t *testing.T) {
	original := originalForRefund()

	refund := prepareRefundTransaction(original, RefundOptions{})

	assert.Equal(t, "customer deposit", refund.Description)
	assert.Equal(t, "deposit", refund.MetaData["type"])
	assert.Equal(t, "bln_destination", refund.Source, "a refund reverses the movement")
	assert.Equal(t, "bln_source", refund.Destination)
}

// TestPrepareRefundAppliesDescription covers the reported gap: a reversal
// should be describable as its own movement.
func TestPrepareRefundAppliesDescription(t *testing.T) {
	original := originalForRefund()

	refund := prepareRefundTransaction(original, RefundOptions{Description: "refund for ticket #4821"})

	assert.Equal(t, "refund for ticket #4821", refund.Description)
	assert.Equal(t, "customer deposit", original.Description, "the original must be left alone")
}

// TestPrepareRefundMergesMetaData covers the other half: caller keys win, and
// keys the ledger sets on the original survive.
func TestPrepareRefundMergesMetaData(t *testing.T) {
	original := originalForRefund()

	refund := prepareRefundTransaction(original, RefundOptions{
		MetaData: map[string]interface{}{"type": "refund", "reason": "goodwill"},
	})

	assert.Equal(t, "refund", refund.MetaData["type"], "caller keys win on conflict")
	assert.Equal(t, "goodwill", refund.MetaData["reason"], "new keys are added")
	assert.Equal(t, true, refund.MetaData["inflight"], "ledger-set keys are preserved")
	assert.Equal(t, true, refund.MetaData["atomic"])
}

// TestPrepareRefundDoesNotMutateOriginalMetaData is the aliasing guard. The
// reversal is built with a struct copy, which shares the original's metadata
// map — writing into it directly would rewrite the transaction being refunded.
func TestPrepareRefundDoesNotMutateOriginalMetaData(t *testing.T) {
	original := originalForRefund()

	refund := prepareRefundTransaction(original, RefundOptions{
		MetaData: map[string]interface{}{"type": "refund"},
	})

	assert.Equal(t, "deposit", original.MetaData["type"], "the original's metadata must not be rewritten")
	assert.Equal(t, "refund", refund.MetaData["type"])

	// The two must not share a map at all.
	refund.MetaData["added_later"] = true
	_, leaked := original.MetaData["added_later"]
	assert.False(t, leaked, "the reversal must not share the original's metadata map")
}

// TestPrepareRefundCanOverrideInheritedInflight covers merge semantics: the
// caller's metadata wins on the prepared reversal. setTransactionMetadata
// later rewrites inflight, atomic, and allow_overdraft from the struct, so
// this override does not by itself change how the queued reversal executes.
func TestPrepareRefundCanOverrideInheritedInflight(t *testing.T) {
	original := originalForRefund()
	require.Equal(t, true, original.MetaData["inflight"])

	refund := prepareRefundTransaction(original, RefundOptions{
		MetaData: map[string]interface{}{"inflight": false},
	})

	assert.Equal(t, false, refund.MetaData["inflight"])
}

// TestPrepareRefundEmptyOverridesAreIgnored checks the overrides are opt-in:
// an empty description or metadata map must not blank out what was inherited.
func TestPrepareRefundEmptyOverridesAreIgnored(t *testing.T) {
	original := originalForRefund()

	refund := prepareRefundTransaction(original, RefundOptions{
		Description: "",
		MetaData:    map[string]interface{}{},
	})

	assert.Equal(t, "customer deposit", refund.Description)
	assert.Equal(t, "deposit", refund.MetaData["type"])
}

// TestPrepareRefundKeepsSkipQueueBehaviour guards the existing option while
// the struct is introduced around it.
func TestPrepareRefundKeepsSkipQueueBehaviour(t *testing.T) {
	original := originalForRefund()

	assert.True(t, prepareRefundTransaction(original, RefundOptions{SkipQueue: true}).SkipQueue)
	assert.False(t, prepareRefundTransaction(original, RefundOptions{SkipQueue: false}).SkipQueue)
}

func TestPrepareRefundWithoutStoredMetadataPreservesAccountingFlags(t *testing.T) {
	for _, tc := range []struct {
		status   string
		wantHold bool
	}{
		{StatusApplied, false},
		{StatusVoid, true},
	} {
		t.Run(tc.status, func(t *testing.T) {
			original := originalForRefund()
			original.Status = tc.status
			original.MetaData = nil
			opts := RefundOptions{MetaData: map[string]interface{}{
				"reason":          "duplicate payment",
				"inflight":        !tc.wantHold,
				"allow_overdraft": false,
				"atomic":          true,
			}}
			refund := prepareRefundTransaction(original, opts)
			setTransactionMetadata(refund)

			// Queue recovery rebuilds these flags from the stored metadata.
			reloaded := &model.Transaction{MetaData: refund.MetaData}
			restoreTransactionFlagsFromMetadata(reloaded)
			require.Equal(t, tc.wantHold, reloaded.Inflight)
			require.Equal(t, !tc.wantHold, reloaded.AllowOverdraft)
			require.False(t, reloaded.Atomic)
			require.Equal(t, "duplicate payment", reloaded.MetaData["reason"])
			require.Nil(t, original.MetaData)
			require.Equal(t, !tc.wantHold, opts.MetaData["inflight"])
			require.Equal(t, false, opts.MetaData["allow_overdraft"])
			require.Equal(t, true, opts.MetaData["atomic"])
		})
	}
}

func TestPrepareRefundRetryKeepsReferenceBoundToOriginal(t *testing.T) {
	original := originalForRefund()
	original.ParentTransaction = "batch"
	first := prepareRefundTransaction(original, RefundOptions{})
	retry := prepareRefundTransaction(original, RefundOptions{SkipQueue: true, Description: "retry"})
	require.NotEqual(t, first.TransactionID, retry.TransactionID)
	require.Equal(t, model.RefundReference(original.TransactionID), first.Reference)
	require.Equal(t, first.Reference, retry.Reference)
	require.Equal(t, original.TransactionID, retry.ParentTransaction)

	// Sibling legs under one parent must remain independently refundable.
	sibling := original.Clone()
	sibling.TransactionID = "txn_sibling"
	siblingRefund := prepareRefundTransaction(sibling, RefundOptions{})
	require.Equal(t, sibling.TransactionID, siblingRefund.ParentTransaction)
	require.NotEqual(t, retry.Reference, siblingRefund.Reference)
}

func TestRefundGroupingOnlyChangesForReopenedVoid(t *testing.T) {
	for _, status := range []string{StatusApplied, StatusVoid} {
		t.Run(status, func(t *testing.T) {
			original := originalForRefund()
			original.Status = status
			original.MetaData["QUEUED_PARENT_TRANSACTION"] = "original_group"
			refund := prepareRefundTransaction(original, RefundOptions{
				MetaData: map[string]interface{}{"QUEUED_PARENT_TRANSACTION": "override_group", LineageFundAllocation: "stale", "reason": "requested"},
			})
			require.Equal(t, "original_group", original.MetaData["QUEUED_PARENT_TRANSACTION"])
			require.Equal(t, "requested", refund.MetaData["reason"])
			if status == StatusVoid {
				require.NotContains(t, refund.MetaData, "QUEUED_PARENT_TRANSACTION")
				require.NotContains(t, refund.MetaData, LineageFundAllocation)
			} else {
				require.Equal(t, "override_group", refund.MetaData["QUEUED_PARENT_TRANSACTION"])
			}
		})
	}
}
