package blnk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

func TestShadowInitialManifestSurvivesMetadataChangesBeforeSettlementPlan(t *testing.T) {
	for _, kind := range []string{"credit", "debit", "transfer"} {
		for _, legacy := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/legacy=%t", kind, legacy), func(t *testing.T) {
				ctx := context.Background()
				f := newLineageReservationFixture(t, AllocationFIFO)
				if kind == "transfer" {
					f.destination = lineageCreditDestination(t, f.b)
				}
				var hold *model.Transaction
				var err error
				if kind == "credit" {
					hold, err = f.b.QueueTransaction(ctx, &model.Transaction{Source: "@world", Destination: f.source.BalanceID,
						Amount: 100, Precision: 100, Currency: "USD", AllowOverdraft: true, SkipQueue: true, Inflight: true,
						Reference: model.GenerateUUIDWithSuffix("manifest_credit"), MetaData: map[string]interface{}{LineageProviderKey: "a"}})
					require.NoError(t, err)
					f.processOutbox(t, hold.TransactionID)
				} else {
					hold = f.debit(t, 100, true)
				}
				initial, err := f.ds.GetOutboxByTransactionID(ctx, hold.TransactionID)
				require.NoError(t, err)
				var payload LineageOutboxPayload
				require.NoError(t, json.Unmarshal(initial.Payload, &payload))
				require.NotNil(t, payload.ShadowHolds, "initial completion must already know every shadow ID")
				original := append([]shadowHoldRecord(nil), (*payload.ShadowHolds)...)
				require.NotEmpty(t, original)
				if legacy {
					payload.ShadowHolds = nil
					encoded, err := json.Marshal(payload)
					require.NoError(t, err)
					require.NoError(t, f.ds.UpdateLineageOutboxPayload(ctx, hold.TransactionID, encoded))
				}
				lockKey := "shadow-settlement:" + hold.TransactionID
				require.NoError(t, f.b.redis.Set(ctx, lockKey, "delayed-settlement", time.Minute).Err())
				t.Cleanup(func() { _ = f.b.redis.Del(ctx, lockKey).Err() })
				commit, err := f.b.CommitInflightTransaction(ctx, hold.TransactionID, big.NewInt(8000))
				require.NoError(t, err)
				work, err := f.ds.GetOutboxByTransactionID(ctx, settlementShadowWork(hold.TransactionID, commit, model.LineageTypeShadowCommit, nil).TransactionID)
				require.NoError(t, err)
				var unplanned shadowWorkPayload
				require.NoError(t, json.Unmarshal(work.Payload, &unplanned))
				require.Nil(t, unplanned.Amounts, "the regression edits metadata before any settlement plan exists")
				for _, record := range original {
					_, err := f.b.UpdateMetadata(ctx, record.ID, map[string]interface{}{
						"_shadow_for": "edited-parent", "_provider": "edited-provider", "_lineage_type": "edited-kind", "_allocation": AllocationLIFO,
					})
					require.NoError(t, err)
				}
				hidden, err := f.ds.GetTransactionsByShadowFor(ctx, hold.TransactionID)
				require.NoError(t, err)
				require.Empty(t, hidden)
				require.NoError(t, f.b.redis.Del(ctx, lockKey).Err())
				require.NoError(t, f.b.ProcessLineageFromOutbox(ctx, *work))
				require.NoError(t, f.b.ProcessLineageFromOutbox(ctx, *work), "stale delivery must not move funds twice")
				for _, record := range original {
					want := "5000"
					if record.Provider == "b" {
						want = "3000"
					}
					if record.Kind == "credit" {
						want = "8000"
					}
					child, err := f.ds.GetTransactionByRef(ctx, shadowCommitReference(commit.TransactionID, record.ID))
					require.NoError(t, err)
					require.Equal(t, want, child.PreciseAmount.String())
					var count int
					require.NoError(t, f.ds.(*database.Datasource).Conn.QueryRowContext(ctx,
						"SELECT COUNT(*) FROM blnk.transactions WHERE parent_transaction = $1 AND status = 'APPLIED'", record.ID).Scan(&count))
					require.Equal(t, 1, count)
				}
				stored, err := f.ds.GetOutboxByTransactionID(ctx, work.TransactionID)
				require.NoError(t, err)
				require.Equal(t, model.OutboxStatusCompleted, stored.Status)
				for _, balance := range []model.Balance{f.source, f.destination} {
					if !balance.TrackFundLineage {
						continue
					}
					main, err := f.ds.GetBalanceByIDLite(balance.BalanceID)
					require.NoError(t, err)
					mappings, err := f.ds.GetLineageMappings(ctx, balance.BalanceID)
					require.NoError(t, err)
					aggregate, err := f.ds.GetBalanceByIDLite(mappings[0].AggregateBalanceID)
					require.NoError(t, err)
					require.Equal(t, main.Balance.String(), aggregate.Balance.String())
					require.Equal(t, main.InflightDebitBalance.String(), aggregate.InflightDebitBalance.String())
					require.Equal(t, main.InflightCreditBalance.String(), aggregate.InflightCreditBalance.String())
				}
			})
		}
	}
}

type initialManifestFailure struct {
	database.IDataSource
	fail atomic.Bool
}

func (d *initialManifestFailure) UpdateLineageOutboxPayload(ctx context.Context, id string, payload []byte) error {
	var initial LineageOutboxPayload
	if json.Unmarshal(payload, &initial) == nil && initial.ShadowHolds != nil && d.fail.Load() {
		return errors.New("initial manifest write unavailable")
	}
	return d.IDataSource.UpdateLineageOutboxPayload(ctx, id, payload)
}

func TestShadowInitialManifestWriteFailureBlocksSettlement(t *testing.T) {
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	fault := &initialManifestFailure{IDataSource: ds}
	b.datasource = fault
	destination := lineageCreditDestination(t, b)
	hold, err := b.QueueTransaction(ctx, &model.Transaction{Source: "@world", Destination: destination.BalanceID,
		Amount: 60, Precision: 100, Currency: "USD", AllowOverdraft: true, SkipQueue: true, Inflight: true,
		Reference: model.GenerateUUIDWithSuffix("manifest_failure"), MetaData: map[string]interface{}{LineageProviderKey: "a"}})
	require.NoError(t, err)
	initial, err := ds.GetOutboxByTransactionID(ctx, hold.TransactionID)
	require.NoError(t, err)
	fault.fail.Store(true)
	require.ErrorContains(t, b.ProcessLineageFromOutbox(ctx, *initial), "manifest write unavailable")
	commit, err := b.CommitInflightTransaction(ctx, hold.TransactionID, big.NewInt(2000))
	require.NoError(t, err)
	work, err := ds.GetOutboxByTransactionID(ctx, settlementShadowWork(hold.TransactionID, commit, model.LineageTypeShadowCommit, nil).TransactionID)
	require.NoError(t, err)
	require.ErrorIs(t, b.ProcessLineageFromOutbox(ctx, *work), errInitialLineagePending)
	shadows, err := ds.GetTransactionsByShadowFor(ctx, hold.TransactionID)
	require.NoError(t, err)
	require.Len(t, shadows, 1)
	done, err := ds.GetTotalCommittedTransactions(ctx, shadows[0].TransactionID)
	require.NoError(t, err)
	require.Zero(t, done.Sign())
	fault.fail.Store(false)
	require.NoError(t, b.ProcessLineageFromOutbox(ctx, *initial))
	require.NoError(t, ds.MarkOutboxCompleted(ctx, initial.ID))
	require.NoError(t, b.ProcessLineageFromOutbox(ctx, *work))
	done, err = ds.GetTotalCommittedTransactions(ctx, shadows[0].TransactionID)
	require.NoError(t, err)
	require.Equal(t, "2000", done.String())
}
