package blnk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"sync/atomic"
	"testing"

	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

type blockedShadowPlanWrites struct {
	database.IDataSource
	parentID string
	blocked  atomic.Bool
	attempts atomic.Int32
}

func (d *blockedShadowPlanWrites) RecordTransactionWithBalancesAndOutbox(ctx context.Context, txn *model.Transaction, source, destination *model.Balance, outbox *model.LineageOutbox) (*model.Transaction, error) {
	if txn.Status == StatusApplied && txn.MetaData["_shadow_for"] == d.parentID && txn.MetaData["_lineage_type"] == "release" {
		d.attempts.Add(1)
		if d.blocked.Load() {
			return nil, errors.New("injected shadow commit write failure")
		}
	}
	return d.IDataSource.RecordTransactionWithBalancesAndOutbox(ctx, txn, source, destination, outbox)
}

func TestShadowCommitDurablePlanSurvivesMetadataDiscoveryChanges(t *testing.T) {
	for _, hiddenCount := range []int{1, 2} {
		t.Run(fmt.Sprintf("hidden_shadows=%d", hiddenCount), func(t *testing.T) {
			ctx := context.Background()
			f := newLineageReservationFixture(t, AllocationFIFO)
			hold := f.debit(t, 100, true)
			initial, err := f.ds.GetOutboxByTransactionID(ctx, hold.TransactionID)
			require.NoError(t, err)
			require.Equal(t, model.OutboxStatusCompleted, initial.Status)
			shadows, err := f.ds.GetTransactionsByShadowFor(ctx, hold.TransactionID)
			require.NoError(t, err)
			require.Len(t, shadows, 2)
			fault := &blockedShadowPlanWrites{IDataSource: f.ds, parentID: hold.TransactionID}
			fault.blocked.Store(true)
			f.b.datasource = fault
			commit, err := f.b.CommitInflightTransaction(ctx, hold.TransactionID, big.NewInt(8000))
			require.NoError(t, err, "the committed main movement retains failed shadow work in its outbox")
			workID := settlementShadowWork(hold.TransactionID, commit, model.LineageTypeShadowCommit, nil).TransactionID
			work, err := f.ds.GetOutboxByTransactionID(ctx, workID)
			require.NoError(t, err)
			require.NotNil(t, work)
			require.NotEqual(t, model.OutboxStatusCompleted, work.Status)
			var plan shadowWorkPayload
			require.NoError(t, json.Unmarshal(work.Payload, &plan))
			require.Len(t, plan.Amounts, 2, "the exact plan must be durable before any shadow write")
			require.Equal(t, int32(2), fault.attempts.Load())
			for _, shadow := range shadows {
				require.NotEmpty(t, plan.Amounts[shadow.TransactionID])
				done, err := f.ds.GetTotalCommittedTransactions(ctx, shadow.TransactionID)
				require.NoError(t, err)
				require.Zero(t, done.Sign())
			}

			for _, shadow := range shadows[:hiddenCount] {
				// This is the same supported operation used by POST /:id/metadata.
				// Discovery metadata cannot erase an already persisted commitment.
				_, err := f.b.UpdateMetadata(ctx, shadow.TransactionID, map[string]interface{}{"_shadow_for": "changed_by_metadata_update"})
				require.NoError(t, err)
			}
			discovered, err := f.ds.GetTransactionsByShadowFor(ctx, hold.TransactionID)
			require.NoError(t, err)
			require.Len(t, discovered, len(shadows)-hiddenCount)
			fault.blocked.Store(false)
			require.NoError(t, f.b.ProcessLineageFromOutbox(ctx, *work))
			for _, shadow := range shadows {
				done, err := f.ds.GetTotalCommittedTransactions(ctx, shadow.TransactionID)
				require.NoError(t, err)
				require.Equal(t, plan.Amounts[shadow.TransactionID], done.String(), "completing recovery must settle every positive durable plan entry, including hidden shadows")
				landed, err := f.ds.GetTransactionByRef(ctx, shadowCommitReference(commit.TransactionID, shadow.TransactionID))
				require.NoError(t, err)
				require.Equal(t, shadow.TransactionID, landed.ParentTransaction)
				require.Equal(t, StatusApplied, landed.Status)
				require.Equal(t, plan.Amounts[shadow.TransactionID], landed.PreciseAmount.String())
			}
			stored, err := f.ds.GetOutboxByTransactionID(ctx, workID)
			require.NoError(t, err)
			require.Equal(t, model.OutboxStatusCompleted, stored.Status)
			var retained shadowWorkPayload
			require.NoError(t, json.Unmarshal(stored.Payload, &retained))
			require.Equal(t, plan.Amounts, retained.Amounts)
			require.NoError(t, f.b.ProcessLineageFromOutbox(ctx, *work), "stale recovery must not settle the same plan twice")
			for _, shadow := range shadows {
				var childCount int
				require.NoError(t, f.ds.(*database.Datasource).Conn.QueryRowContext(ctx,
					"SELECT COUNT(*) FROM blnk.transactions WHERE parent_transaction = $1 AND status = 'APPLIED'", shadow.TransactionID).Scan(&childCount))
				require.Equal(t, 1, childCount)
			}
			main, err := f.ds.GetBalanceByIDLite(f.source.BalanceID)
			require.NoError(t, err)
			mappings, err := f.ds.GetLineageMappings(ctx, f.source.BalanceID)
			require.NoError(t, err)
			aggregate, err := f.ds.GetBalanceByIDLite(mappings[0].AggregateBalanceID)
			require.NoError(t, err)
			require.Equal(t, "2000", main.Balance.String())
			require.Equal(t, main.Balance.String(), aggregate.Balance.String())
			require.Equal(t, main.InflightDebitBalance.String(), aggregate.InflightDebitBalance.String())
		})
	}
}
