package database

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

func initialPlanEntry(t *testing.T, ds Datasource, payload string) *model.LineageOutbox {
	t.Helper()
	entry := newOutboxEntry("initial-plan-")
	entry.LineageType = model.LineageTypeDebit
	entry.Inflight = true
	entry.Payload = json.RawMessage(payload)
	require.NoError(t, ds.InsertLineageOutbox(context.Background(), entry))
	t.Cleanup(func() {
		_, err := ds.Conn.Exec("DELETE FROM blnk.lineage_outbox WHERE id = $1", entry.ID)
		require.NoError(t, err)
	})
	return entry
}

func TestInitialLineagePlanConcurrentWritersUseOneAllocation(t *testing.T) {
	ds := openRealTestDB(t)
	ctx := context.Background()
	entry := initialPlanEntry(t, ds, `{"reference":"hold","unknown_field":{"preserve":true}}`)
	_, err := ds.Conn.Exec(`UPDATE blnk.lineage_outbox
		SET status = 'failed', attempts = 3, last_error = 'acknowledgment failed',
		    locked_until = $1, processed_at = $2 WHERE id = $3`, time.Now().Add(time.Hour), time.Now(), entry.ID)
	require.NoError(t, err)
	before, err := ds.GetOutboxByTransactionID(ctx, entry.TransactionID)
	require.NoError(t, err)

	const writers = 12
	results := make([][]byte, writers)
	errors := make([]error, writers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range results {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			plan := []byte(fmt.Sprintf(`{"holds":[{"provider":"p%d","amount":"%d"}]}`, i, i+1))
			results[i], errors[i] = ds.SaveInitialLineagePlan(ctx, entry.TransactionID, plan)
		}(i)
	}
	close(start)
	wg.Wait()
	for i := range results {
		require.NoError(t, errors[i])
		require.JSONEq(t, string(results[0]), string(results[i]), "every stale worker must use the same saved allocation")
	}
	var payload map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(results[0], &payload))
	require.NotEmpty(t, payload["initial_plan"])
	require.JSONEq(t, `{"preserve":true}`, string(payload["unknown_field"]))
	after, err := ds.GetOutboxByTransactionID(ctx, entry.TransactionID)
	require.NoError(t, err)
	require.JSONEq(t, string(results[0]), string(after.Payload))
	require.Equal(t, before.Status, after.Status)
	require.Equal(t, before.Attempts, after.Attempts)
	require.Equal(t, before.LastError, after.LastError)
	require.Equal(t, before.LockedUntil, after.LockedUntil)
	require.Equal(t, before.ProcessedAt, after.ProcessedAt)
}

func TestInitialLineagePlanPreservesFrozenManifestAndEmptyPlan(t *testing.T) {
	ds := openRealTestDB(t)
	for _, payload := range []string{
		`{"reference":"hold","shadow_holds":[]}`,
		`{"reference":"hold","shadow_holds":[{"id":"old-hold"}]}`,
		`{"reference":"hold","initial_plan":{"holds":[]}}`,
	} {
		t.Run(payload, func(t *testing.T) {
			entry := initialPlanEntry(t, ds, payload)
			stored, err := ds.SaveInitialLineagePlan(context.Background(), entry.TransactionID,
				[]byte(`{"holds":[{"provider":"new-funding","amount":"4000"}]}`))
			require.NoError(t, err)
			require.JSONEq(t, payload, string(stored), "late funding must not replace an empty or completed allocation")
		})
	}
	t.Run("legacy null fields can acquire a plan", func(t *testing.T) {
		entry := initialPlanEntry(t, ds, `{"shadow_holds":null,"initial_plan":null}`)
		stored, err := ds.SaveInitialLineagePlan(context.Background(), entry.TransactionID, []byte(`{"holds":[]}`))
		require.NoError(t, err)
		require.JSONEq(t, `{"shadow_holds":null,"initial_plan":{"holds":[]}}`, string(stored))
	})
}

func TestInitialLineagePlanRequiresEligibleDurableWork(t *testing.T) {
	ds := openRealTestDB(t)
	ctx := context.Background()
	plan := []byte(`{"holds":[]}`)
	_, err := ds.SaveInitialLineagePlan(ctx, model.GenerateUUIDWithSuffix("missing"), plan)
	require.ErrorIs(t, err, sql.ErrNoRows)
	for _, setup := range []string{
		"inflight = false",
		"lineage_type = 'shadow_commit'",
		"payload = 'null'::jsonb",
	} {
		t.Run(setup, func(t *testing.T) {
			entry := initialPlanEntry(t, ds, `{}`)
			_, err := ds.Conn.Exec("UPDATE blnk.lineage_outbox SET "+setup+" WHERE id = $1", entry.ID)
			require.NoError(t, err)
			_, err = ds.SaveInitialLineagePlan(ctx, entry.TransactionID, plan)
			require.ErrorIs(t, err, sql.ErrNoRows)
		})
	}
	entry := initialPlanEntry(t, ds, `{}`)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = ds.SaveInitialLineagePlan(canceled, entry.TransactionID, plan)
	require.ErrorIs(t, err, context.Canceled)
	stored, err := ds.GetOutboxByTransactionID(ctx, entry.TransactionID)
	require.NoError(t, err)
	require.JSONEq(t, `{}`, string(stored.Payload))
}

func TestInitialLineagePlanRejectsInvalidJSONWithoutWriting(t *testing.T) {
	for _, plan := range []string{"", "null", "[]", `"text"`, "{"} {
		_, err := (Datasource{}).SaveInitialLineagePlan(context.Background(), "hold", []byte(plan))
		require.ErrorContains(t, err, "must be a JSON object")
	}
}

func TestInitialLineageMappingCannotReplaceNewerProviderFunds(t *testing.T) {
	ds := openRealTestDB(t)
	ctx := context.Background()
	identity, err := ds.CreateIdentity(model.Identity{FirstName: "Initial", LastName: "Plan", IdentityType: "individual"})
	require.NoError(t, err)
	makeBalance := func() string {
		balance, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: "general_ledger_id"})
		require.NoError(t, err)
		return balance.BalanceID
	}
	first := model.LineageMapping{BalanceID: makeBalance(), Provider: "provider",
		ShadowBalanceID: makeBalance(), AggregateBalanceID: makeBalance(), IdentityID: identity.IdentityID}
	require.NoError(t, ds.EnsureInitialLineageMapping(ctx, first))
	stored, err := ds.GetLineageMappingByProvider(ctx, first.BalanceID, first.Provider)
	require.NoError(t, err)
	require.NotNil(t, stored)
	require.NoError(t, ds.EnsureInitialLineageMapping(ctx, first))
	replayed, err := ds.GetLineageMappingByProvider(ctx, first.BalanceID, first.Provider)
	require.NoError(t, err)
	require.Equal(t, stored, replayed, "same-plan replay must preserve the mapping identity and creation order")

	newer := first
	newer.ShadowBalanceID, newer.AggregateBalanceID = makeBalance(), makeBalance()
	require.NoError(t, ds.UpsertLineageMapping(ctx, newer))
	err = ds.EnsureInitialLineageMapping(ctx, first)
	require.ErrorIs(t, err, sql.ErrNoRows, "a stale plan must not overwrite the newer mapping")
	after, err := ds.GetLineageMappingByProvider(ctx, first.BalanceID, first.Provider)
	require.NoError(t, err)
	require.Equal(t, newer.ShadowBalanceID, after.ShadowBalanceID)
	require.Equal(t, newer.AggregateBalanceID, after.AggregateBalanceID)
	require.NoError(t, ds.EnsureInitialLineageMapping(ctx, newer))

	// Starting without a mapping must still choose one winner atomically when
	// two workers race to publish different provider endpoints.
	first.Provider, newer.Provider = "competing-provider", "competing-provider"
	start := make(chan struct{})
	results := make(chan error, 2)
	for _, candidate := range []model.LineageMapping{first, newer} {
		go func(candidate model.LineageMapping) {
			<-start
			results <- ds.EnsureInitialLineageMapping(ctx, candidate)
		}(candidate)
	}
	close(start)
	wins, conflicts := 0, 0
	for i := 0; i < 2; i++ {
		if err := <-results; err == nil {
			wins++
		} else {
			require.ErrorIs(t, err, sql.ErrNoRows)
			conflicts++
		}
	}
	require.Equal(t, 1, wins)
	require.Equal(t, 1, conflicts)
	after, err = ds.GetLineageMappingByProvider(ctx, first.BalanceID, first.Provider)
	require.NoError(t, err)
	require.Contains(t, []string{first.ShadowBalanceID, newer.ShadowBalanceID}, after.ShadowBalanceID)
}
