package blnk

import (
	"context"
	"encoding/json"
	"math/big"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

func TestLegacyShadowDiscoverySettlesMetadataHiddenHolds(t *testing.T) {
	for _, kind := range []string{"debit", "credit", "transfer"} {
		for _, action := range []string{InflightActionCommit, InflightActionVoid} {
			t.Run(kind+"/"+action, func(t *testing.T) {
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
						Reference: model.GenerateUUIDWithSuffix("legacy_discovery_credit"), MetaData: map[string]interface{}{LineageProviderKey: "c"}})
					require.NoError(t, err)
					f.processOutbox(t, hold.TransactionID)
				} else {
					hold = f.debit(t, 100, true)
				}
				shadows, err := f.b.settlementShadows(ctx, hold.TransactionID)
				require.NoError(t, err)
				require.NotEmpty(t, shadows)
				// Older synchronous lineage created these real holds without an
				// initial outbox. Keep every movement and remove only that row.
				result, err := f.ds.(*database.Datasource).Conn.ExecContext(ctx,
					"DELETE FROM blnk.lineage_outbox WHERE transaction_id = $1", hold.TransactionID)
				require.NoError(t, err)
				deleted, err := result.RowsAffected()
				require.NoError(t, err)
				require.Equal(t, int64(1), deleted)
				lockKey := "shadow-settlement:" + hold.TransactionID
				require.NoError(t, f.b.redis.Set(ctx, lockKey, "delay-legacy-discovery", time.Minute).Err())
				t.Cleanup(func() { _ = f.b.redis.Del(ctx, lockKey).Err() })
				workKind := model.LineageTypeShadowCommit
				var settlement *model.Transaction
				if action == InflightActionVoid {
					settlement, err = f.b.VoidInflightTransaction(ctx, hold.TransactionID)
					workKind = model.LineageTypeShadowVoid
				} else {
					settlement, err = f.b.CommitInflightTransaction(ctx, hold.TransactionID, big.NewInt(8000))
				}
				require.NoError(t, err)
				work, err := f.ds.GetOutboxByTransactionID(ctx, settlementShadowWork(hold.TransactionID, settlement, workKind, nil).TransactionID)
				require.NoError(t, err)
				require.NotNil(t, work)
				var unplanned shadowWorkPayload
				require.NoError(t, json.Unmarshal(work.Payload, &unplanned))
				require.Nil(t, unplanned.Amounts)
				for _, shadow := range shadows {
					_, err := f.b.UpdateMetadata(ctx, shadow.TransactionID, map[string]interface{}{
						"_shadow_for": "edited", "_provider": "edited", "_lineage_type": "edited", "_allocation": AllocationLIFO,
					})
					require.NoError(t, err)
				}
				_, err = f.b.UpdateMetadata(ctx, hold.TransactionID, map[string]interface{}{LineageProviderKey: "edited-parent-provider"})
				require.NoError(t, err)
				discovered, err := f.ds.GetTransactionsByShadowFor(ctx, hold.TransactionID)
				require.NoError(t, err)
				require.Empty(t, discovered)
				require.NoError(t, f.b.redis.Del(ctx, lockKey).Err())
				for attempt := 0; attempt < 2; attempt++ {
					require.NoError(t, f.b.ProcessLineageFromOutbox(ctx, *work))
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
					t.Logf("outbox=%s main=%s debitHeld=%s creditHeld=%s aggregate=%s debitHeld=%s creditHeld=%s", stored.Status,
						main.Balance, main.InflightDebitBalance, main.InflightCreditBalance, aggregate.Balance, aggregate.InflightDebitBalance, aggregate.InflightCreditBalance)
					require.Equal(t, main.Balance.String(), aggregate.Balance.String())
					require.Equal(t, main.InflightDebitBalance.String(), aggregate.InflightDebitBalance.String())
					require.Equal(t, main.InflightCreditBalance.String(), aggregate.InflightCreditBalance.String())
				}
				for _, shadow := range shadows {
					want := big.NewInt(5000)
					ref := shadowVoidReference(hold.TransactionID, shadow.TransactionID)
					if action == InflightActionCommit {
						ref = shadowCommitReference(settlement.TransactionID, shadow.TransactionID)
						if shadow.MetaData["_provider"] == "b" {
							want = big.NewInt(3000)
						}
					}
					if kind == "credit" {
						want = big.NewInt(10000)
						if action == InflightActionCommit {
							want = big.NewInt(8000)
						}
					}
					child, err := f.ds.GetTransactionByRef(ctx, ref)
					require.NoError(t, err)
					require.Equal(t, want.String(), child.PreciseAmount.String())
					var count int
					require.NoError(t, f.ds.(*database.Datasource).Conn.QueryRowContext(ctx,
						"SELECT COUNT(*) FROM blnk.transactions WHERE parent_transaction = $1 AND status IN ('APPLIED', 'VOID')", shadow.TransactionID).Scan(&count))
					require.Equal(t, 1, count, "replay must not settle a provider twice")
				}
				initial, err := f.ds.GetOutboxByTransactionID(ctx, hold.TransactionID)
				require.NoError(t, err)
				require.Nil(t, initial, "legacy discovery must not invent initial work")
			})
		}
	}
}

func TestLegacyShadowDiscoveryPreservesUnattributedHold(t *testing.T) {
	for _, action := range []string{InflightActionCommit, InflightActionVoid} {
		t.Run(action, func(t *testing.T) {
			ctx := context.Background()
			b, ds := newCoreTestBlnk(t)
			source := lineageCreditDestination(t, b)
			_, destination := newBalancePair(t, ds)
			_, err := b.QueueTransaction(ctx, &model.Transaction{Source: "@world", Destination: source.BalanceID,
				Amount: 100, Precision: 100, Currency: "USD", SkipQueue: true, AllowOverdraft: true, Reference: model.GenerateUUIDWithSuffix("unattributed_legacy_funds")})
			require.NoError(t, err)
			f := &lineageReservationFixture{b: b, ds: ds, source: source, destination: *destination}
			hold := f.debit(t, 100, true)
			_, err = ds.(*database.Datasource).Conn.ExecContext(ctx, "DELETE FROM blnk.lineage_outbox WHERE transaction_id = $1", hold.TransactionID)
			require.NoError(t, err)
			// A mapping created later is not proof that this old hold used it.
			f.deposit(t, "later-provider", 40)
			kind, wantBalance, wantHeld := model.LineageTypeShadowCommit, "6000", "2000"
			var settlement *model.Transaction
			if action == InflightActionVoid {
				settlement, err = b.VoidInflightTransaction(ctx, hold.TransactionID)
				kind, wantBalance, wantHeld = model.LineageTypeShadowVoid, "14000", "0"
			} else {
				settlement, err = b.CommitInflightTransaction(ctx, hold.TransactionID, big.NewInt(8000))
			}
			require.NoError(t, err)
			workID := settlementShadowWork(hold.TransactionID, settlement, kind, nil).TransactionID
			f.processOutbox(t, workID)
			work, err := ds.GetOutboxByTransactionID(ctx, workID)
			require.NoError(t, err)
			require.Equal(t, model.OutboxStatusCompleted, work.Status)
			var payload shadowWorkPayload
			require.NoError(t, json.Unmarshal(work.Payload, &payload))
			require.NotNil(t, payload.Amounts)
			require.Empty(t, payload.Amounts)
			main, err := ds.GetBalanceByIDLite(source.BalanceID)
			require.NoError(t, err)
			require.Equal(t, wantBalance, main.Balance.String())
			require.Equal(t, wantHeld, main.InflightDebitBalance.String())
			mappings, err := ds.GetLineageMappings(ctx, source.BalanceID)
			require.NoError(t, err)
			require.Len(t, mappings, 1)
			provider, err := ds.GetBalanceByIDLite(mappings[0].ShadowBalanceID)
			require.NoError(t, err)
			require.Equal(t, "-4000", provider.Balance.String())
			require.Zero(t, provider.InflightCreditBalance.Sign())
			created, err := ds.TransactionExistsByRef(ctx, releaseReference(hold.Reference, mappings[0].Provider))
			require.NoError(t, err)
			require.False(t, created, "settlement cannot invent provider attribution")
		})
	}
}
