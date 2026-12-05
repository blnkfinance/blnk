package blnk

import (
	"context"
	"fmt"
	"math/big"
	"testing"

	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

func TestRefundGroupingOnlyChangesForReopenedVoid(t *testing.T) {
	for _, status := range []string{StatusApplied, StatusVoid} {
		t.Run(status, func(t *testing.T) {
			original := originalForRefund()
			original.Status = status
			original.MetaData["QUEUED_PARENT_TRANSACTION"] = "original_group"
			refund := prepareRefundTransaction(original, RefundOptions{
				MetaData: map[string]interface{}{"QUEUED_PARENT_TRANSACTION": "override_group", "reason": "requested"},
			})
			require.Equal(t, "original_group", original.MetaData["QUEUED_PARENT_TRANSACTION"])
			require.Equal(t, "requested", refund.MetaData["reason"])
			if status == StatusVoid {
				require.NotContains(t, refund.MetaData, "QUEUED_PARENT_TRANSACTION")
			} else {
				require.Equal(t, "override_group", refund.MetaData["QUEUED_PARENT_TRANSACTION"])
			}
		})
	}
}

func TestParentActionReplayDoesNotCommitReopenedRefund(t *testing.T) {
	for _, bulkParent := range []bool{false, true} {
		for _, queuedRefund := range []bool{false, true} {
			for _, overrideGroup := range []bool{false, true} {
				for _, legacyGroup := range []bool{false, true} {
					if legacyGroup && (queuedRefund || overrideGroup) {
						continue
					}
					t.Run(fmt.Sprintf("bulk=%t/queued_refund=%t/override_group=%t/legacy_group=%t", bulkParent, queuedRefund, overrideGroup, legacyGroup), func(t *testing.T) {
						ctx := context.Background()
						b, ds := newCoreTestBlnk(t)
						source, destination := newBalancePair(t, ds)
						var groupID string
						if bulkParent {
							groupID = model.GenerateUUIDWithSuffix("bulk")
						}
						pending, err := b.QueueTransaction(ctx, &model.Transaction{
							Source: source.BalanceID, Destination: destination.BalanceID,
							Reference: model.GenerateUUIDWithSuffix("refund_parent"), ParentTransaction: groupID,
							Amount: 100, Precision: 100, Currency: "USD", Inflight: true, AllowOverdraft: true,
						})
						require.NoError(t, err)
						if groupID == "" {
							groupID = pending.TransactionID
						}
						hold, err := b.ProcessQueuedTransaction(ctx, createQueueCopy(pending, pending.Reference), false)
						require.NoError(t, err)
						const actionID = "stable_parent_commit"
						retry, err := b.RunInflightActionByParent(ctx, groupID, InflightActionCommit, big.NewInt(2000), actionID)
						require.NoError(t, err)
						require.False(t, retry)
						firstCommit, err := ds.GetTransactionByRef(ctx, inflightActionReference(hold.TransactionID, InflightActionCommit, actionID))
						require.NoError(t, err)
						require.Equal(t, hold.TransactionID, firstCommit.ParentTransaction)

						voided, err := b.VoidInflightTransaction(ctx, hold.TransactionID)
						require.NoError(t, err)
						var metadata map[string]interface{}
						if overrideGroup {
							metadata = map[string]interface{}{"QUEUED_PARENT_TRANSACTION": groupID, "reason": "reopen"}
						}
						reopened, err := b.RefundTransactionWithOptions(ctx, voided.TransactionID, RefundOptions{SkipQueue: !queuedRefund, MetaData: metadata})
						require.NoError(t, err)
						refundID := reopened.TransactionID
						if queuedRefund {
							reopened, err = b.ProcessQueuedTransaction(ctx, createQueueCopy(reopened, reopened.Reference), false)
							require.NoError(t, err)
						}
						require.Equal(t, StatusInflight, reopened.Status)
						require.NotEqual(t, groupID, reopened.MetaData["QUEUED_PARENT_TRANSACTION"])
						if legacyGroup {
							// Earlier versions retained the old group on synchronous
							// VOID refunds. Existing rows must also be safe on replay.
							legacyMetadata := cloneMetadata(reopened.MetaData)
							legacyMetadata["QUEUED_PARENT_TRANSACTION"] = groupID
							require.NoError(t, ds.UpdateTransactionMetadata(ctx, reopened.TransactionID, legacyMetadata))
							for _, explicitID := range []string{reopened.TransactionID, voided.TransactionID} {
								legs, err := b.GetInflightTransactionsByParentID(ctx, explicitID, 100, 0)
								require.NoError(t, err)
								require.Len(t, legs, 1, "explicit reopened-hold and VOID-parent lookups must remain supported")
								require.Equal(t, reopened.TransactionID, legs[0].TransactionID)
							}
						}
						// The original settlement's history and grouping remain untouched.
						originalVoid, err := ds.GetTransaction(ctx, voided.TransactionID)
						require.NoError(t, err)
						require.Equal(t, groupID, originalVoid.MetaData["QUEUED_PARENT_TRANSACTION"])
						before, err := ds.GetBalanceByIDLite(source.BalanceID)
						require.NoError(t, err)
						require.Equal(t, "2000", before.DebitBalance.String())
						require.Equal(t, "8000", before.InflightDebitBalance.String())

						// An acknowledgement may be lost after the first parent action. Its
						// redelivery must replay only that action, not settle the new refund hold.
						retry, err = b.RunInflightActionByParent(ctx, groupID, InflightActionCommit, big.NewInt(2000), actionID)
						require.NoError(t, err)
						require.False(t, retry)
						after, err := ds.GetBalanceByIDLite(source.BalanceID)
						require.NoError(t, err)
						require.Equal(t, before.DebitBalance.String(), after.DebitBalance.String(), "the same parent action must not commit a new void-refund hold")
						require.Equal(t, before.InflightDebitBalance.String(), after.InflightDebitBalance.String())
						exists, err := ds.TransactionExistsByRef(ctx, inflightActionReference(reopened.TransactionID, InflightActionCommit, actionID))
						require.NoError(t, err)
						require.False(t, exists, "the earlier action must not gain a second settlement child")
						replayed, err := b.CommitInflightTransactionWithRef(ctx, pending.TransactionID, big.NewInt(2000), firstCommit.Reference)
						require.NoError(t, err)
						require.Equal(t, firstCommit.TransactionID, replayed.TransactionID)

						// The new hold remains explicitly addressable, including through its
						// own queued placeholder. Removing old grouping must not strand it.
						settled, err := b.CommitInflightTransaction(ctx, refundID, nil)
						require.NoError(t, err)
						require.Equal(t, reopened.TransactionID, settled.ParentTransaction)
						finalSource, err := ds.GetBalanceByIDLite(source.BalanceID)
						require.NoError(t, err)
						finalDestination, err := ds.GetBalanceByIDLite(destination.BalanceID)
						require.NoError(t, err)
						require.Equal(t, "10000", finalSource.DebitBalance.String())
						require.Equal(t, "10000", finalDestination.CreditBalance.String())
						require.Zero(t, finalSource.InflightDebitBalance.Sign())
						require.Zero(t, finalDestination.InflightCreditBalance.Sign())
					})
				}
			}
		}
	}
}
