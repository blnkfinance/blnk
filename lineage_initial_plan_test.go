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

type initialPlanFailureSource struct {
	database.IDataSource
	failPlan  atomic.Bool
	failWrite atomic.Bool
	reference atomic.Value
}

func (d *initialPlanFailureSource) SaveInitialLineagePlan(ctx context.Context, id string, plan []byte) ([]byte, error) {
	if d.failPlan.CompareAndSwap(true, false) {
		return nil, errors.New("initial plan storage unavailable")
	}
	return d.IDataSource.SaveInitialLineagePlan(ctx, id, plan)
}

func (d *initialPlanFailureSource) RecordTransactionWithBalancesAndOutbox(ctx context.Context, txn *model.Transaction, source, destination *model.Balance, outbox *model.LineageOutbox) (*model.Transaction, error) {
	ref, _ := d.reference.Load().(string)
	if txn.Reference == ref && d.failWrite.CompareAndSwap(true, false) {
		return nil, errors.New("planned shadow write unavailable")
	}
	return d.IDataSource.RecordTransactionWithBalancesAndOutbox(ctx, txn, source, destination, outbox)
}

func initialPlanDeposit(t *testing.T, b *Blnk, ds database.IDataSource, destination string, amount float64, provider string) {
	t.Helper()
	ctx := context.Background()
	txn := &model.Transaction{Source: "@world", Destination: destination, Amount: amount, Precision: 100, Currency: "USD",
		SkipQueue: true, AllowOverdraft: true, Reference: model.GenerateUUIDWithSuffix("initial_plan_deposit")}
	if provider != "" {
		txn.MetaData = map[string]interface{}{LineageProviderKey: provider}
	}
	posted, err := b.QueueTransaction(ctx, txn)
	require.NoError(t, err)
	if provider != "" {
		entry, err := ds.GetOutboxByTransactionID(ctx, posted.TransactionID)
		require.NoError(t, err)
		require.NoError(t, b.ProcessLineageFromOutbox(ctx, *entry))
		require.NoError(t, ds.MarkOutboxCompleted(ctx, entry.ID))
	}
}

func TestInitialLineagePlanRetryPreservesExactMovements(t *testing.T) {
	for _, kind := range []string{"credit", "debit", "transfer"} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			b, ds := newCoreTestBlnk(t)
			fault := &initialPlanFailureSource{IDataSource: ds}
			b.datasource = fault
			source := lineageCreditDestination(t, b)
			_, destination := newBalancePair(t, ds)
			if kind == "transfer" {
				tracked := lineageCreditDestination(t, b)
				destination = &tracked
			}
			initialPlanDeposit(t, b, ds, source.BalanceID, 60, "p")
			initialPlanDeposit(t, b, ds, source.BalanceID, 40, "")
			draft := &model.Transaction{Source: source.BalanceID, Destination: destination.BalanceID, Amount: 100,
				Precision: 100, Currency: "USD", SkipQueue: true, Inflight: true, Reference: model.GenerateUUIDWithSuffix("frozen_initial")}
			if kind == "credit" {
				draft.Source, draft.Destination, draft.AllowOverdraft = "@world", source.BalanceID, true
				draft.MetaData = map[string]interface{}{LineageProviderKey: "p"}
			}
			hold, err := b.QueueTransaction(ctx, draft)
			require.NoError(t, err)
			entry, err := ds.GetOutboxByTransactionID(ctx, hold.TransactionID)
			require.NoError(t, err)
			// No money may move if freezing the allocation itself fails.
			fault.failPlan.Store(true)
			require.ErrorContains(t, b.ProcessLineageFromOutbox(ctx, *entry), "initial plan storage unavailable")
			shadows, err := ds.GetTransactionsByShadowFor(ctx, hold.TransactionID)
			require.NoError(t, err)
			require.Empty(t, shadows)
			ref := releaseReference(hold.Reference, "p")
			if kind == "credit" {
				ref = fmt.Sprintf("%s_shadow_p", hold.Reference)
			} else if kind == "transfer" {
				ref = receiveReference(hold.Reference, "p")
			}
			fault.reference.Store(ref)
			fault.failWrite.Store(true)
			require.ErrorContains(t, b.ProcessLineageFromOutbox(ctx, *entry), "planned shadow write unavailable")
			stored, err := ds.GetOutboxByTransactionID(ctx, hold.TransactionID)
			require.NoError(t, err)
			var frozen LineageOutboxPayload
			require.NoError(t, json.Unmarshal(stored.Payload, &frozen))
			require.NotNil(t, frozen.InitialPlan)
			require.Nil(t, frozen.ShadowHolds)
			if kind == "transfer" {
				// Release already landed; neither a metadata edit nor a new
				// destination identity can change the saved receive endpoints.
				release, err := ds.GetTransactionByRef(ctx, releaseReference(hold.Reference, "p"))
				require.NoError(t, err)
				_, err = b.UpdateMetadata(ctx, release.TransactionID, map[string]interface{}{"_shadow_for": "edited", "_provider": "edited", "_lineage_type": "edited"})
				require.NoError(t, err)
				identity, err := ds.CreateIdentity(model.Identity{FirstName: model.GenerateUUIDWithSuffix("new_identity"), Category: "individual"})
				require.NoError(t, err)
				require.NoError(t, b.UpdateBalanceIdentity(destination.BalanceID, identity.IdentityID))
			}
			initialPlanDeposit(t, b, ds, source.BalanceID, 40, "q")
			require.NoError(t, b.ProcessLineageFromOutbox(ctx, *entry))
			require.NoError(t, ds.MarkOutboxCompleted(ctx, entry.ID))
			completed, err := ds.GetOutboxByTransactionID(ctx, hold.TransactionID)
			require.NoError(t, err)
			var published LineageOutboxPayload
			require.NoError(t, json.Unmarshal(completed.Payload, &published))
			require.Equal(t, frozen.InitialPlan, published.InitialPlan)
			require.NotNil(t, published.ShadowHolds)
			require.Len(t, *published.ShadowHolds, len(frozen.InitialPlan.Holds))
			for i, planned := range frozen.InitialPlan.Holds {
				record := (*published.ShadowHolds)[i]
				require.NotEmpty(t, record.ID)
				record.ID = ""
				require.Equal(t, planned.shadowHoldRecord, record)
			}
			qRelease, err := ds.TransactionExistsByRef(ctx, releaseReference(hold.Reference, "q"))
			require.NoError(t, err)
			require.False(t, qRelease)
			commit, err := b.CommitInflightTransaction(ctx, hold.TransactionID, big.NewInt(0))
			require.NoError(t, err)
			for _, record := range *published.ShadowHolds {
				child, err := ds.GetTransactionByRef(ctx, shadowCommitReference(commit.TransactionID, record.ID))
				require.NoError(t, err)
				require.Equal(t, record.Amount, child.PreciseAmount.String())
			}
		})
	}
}

func TestInitialLineagePlanCannotReplaceNewProviderMapping(t *testing.T) {
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	fault := &initialPlanFailureSource{IDataSource: ds}
	b.datasource = fault
	destination := lineageCreditDestination(t, b)
	hold, err := b.QueueTransaction(ctx, &model.Transaction{Source: "@world", Destination: destination.BalanceID,
		Amount: 60, Precision: 100, Currency: "USD", SkipQueue: true, Inflight: true, AllowOverdraft: true,
		Reference: model.GenerateUUIDWithSuffix("mapping_retry"), MetaData: map[string]interface{}{LineageProviderKey: "p"}})
	require.NoError(t, err)
	entry, err := ds.GetOutboxByTransactionID(ctx, hold.TransactionID)
	require.NoError(t, err)
	fault.reference.Store(fmt.Sprintf("%s_shadow_p", hold.Reference))
	fault.failWrite.Store(true)
	require.ErrorContains(t, b.ProcessLineageFromOutbox(ctx, *entry), "planned shadow write unavailable")
	identity, err := ds.CreateIdentity(model.Identity{FirstName: model.GenerateUUIDWithSuffix("remapped_identity"), Category: "individual"})
	require.NoError(t, err)
	require.NoError(t, b.UpdateBalanceIdentity(destination.BalanceID, identity.IdentityID))
	initialPlanDeposit(t, b, ds, destination.BalanceID, 40, "p")
	current, err := ds.GetLineageMappingByProvider(ctx, destination.BalanceID, "p")
	require.NoError(t, err)
	require.ErrorContains(t, b.ProcessLineageFromOutbox(ctx, *entry), "conflicts with current provider mapping")
	after, err := ds.GetLineageMappingByProvider(ctx, destination.BalanceID, "p")
	require.NoError(t, err)
	require.Equal(t, current, after)
	shadow, err := ds.GetBalanceByIDLite(current.ShadowBalanceID)
	require.NoError(t, err)
	require.Equal(t, "-4000", shadow.Balance.String())
	require.Zero(t, shadow.InflightDebitBalance.Sign())
	created, err := ds.TransactionExistsByRef(ctx, fmt.Sprintf("%s_shadow_p", hold.Reference))
	require.NoError(t, err)
	require.False(t, created, "conflicting mappings fail before any original shadow moves")
}

func TestInitialLineagePlanRejectsMalformedMovementBeforeWrites(t *testing.T) {
	for _, change := range []struct {
		name string
		edit func(*model.Transaction, *initialLineagePlan)
	}{
		{"parent mismatch", func(txn *model.Transaction, _ *initialLineagePlan) { txn.Source = "other" }},
		{"missing amount", func(txn *model.Transaction, _ *initialLineagePlan) { txn.PreciseAmount = nil }},
		{"oversized release", func(_ *model.Transaction, plan *initialLineagePlan) { plan.Holds[0].Amount = "6001" }},
		{"mismatched receive", func(_ *model.Transaction, plan *initialLineagePlan) { plan.Holds[1].Amount = "1" }},
		{"wrong currency", func(_ *model.Transaction, plan *initialLineagePlan) { plan.Holds[0].Currency = "EUR" }},
		{"wrong endpoint", func(_ *model.Transaction, plan *initialLineagePlan) { plan.Holds[0].Destination = "other" }},
		{"absent holds", func(_ *model.Transaction, plan *initialLineagePlan) { plan.Holds = nil }},
	} {
		t.Run(change.name, func(t *testing.T) {
			b, ds, _ := newSettlementMock(t)
			txn := settlementHold()
			entry := model.LineageOutbox{TransactionID: txn.TransactionID, SourceBalanceID: txn.Source,
				DestinationBalanceID: txn.Destination, LineageType: model.LineageTypeDebit, Inflight: true}
			plan := &initialLineagePlan{Holds: []initialLineageHold{
				{shadowHoldRecord: shadowHoldRecord{Reference: releaseReference(txn.Reference, "p"), Source: "aggregate", Destination: "shadow",
					Currency: "USD", Precision: 100, Amount: "6000", Provider: "p", Kind: "release"},
					Mapping: model.LineageMapping{BalanceID: txn.Source, Provider: "p", AggregateBalanceID: "aggregate", ShadowBalanceID: "shadow"}},
				{shadowHoldRecord: shadowHoldRecord{Reference: receiveReference(txn.Reference, "p"), Source: "receiver", Destination: "received",
					Currency: "USD", Precision: 100, Amount: "6000", Provider: "p", Kind: "receive"},
					Mapping: model.LineageMapping{BalanceID: txn.Destination, Provider: "p", AggregateBalanceID: "received", ShadowBalanceID: "receiver", IdentityID: "identity"}},
			}}
			change.edit(txn, plan)
			encoded, err := json.Marshal(LineageOutboxPayload{InitialPlan: plan})
			require.NoError(t, err)
			entry.Payload = encoded
			require.Error(t, b.processInitialLineage(context.Background(), entry, txn, nil, nil))
			require.Empty(t, ds.Calls, "invalid plans must fail before database writes or provider lookups")
		})
	}
}
