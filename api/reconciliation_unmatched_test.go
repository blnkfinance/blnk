package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/blnkfinance/blnk"
	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

func TestUnmatchedExternalHTTP(t *testing.T) {
	dsn, redisURL := os.Getenv("TEST_DATABASE_URL"), os.Getenv("TEST_REDIS_URL")
	if dsn == "" || redisURL == "" {
		t.Skip("set TEST_DATABASE_URL and TEST_REDIS_URL for isolated services")
	}
	if previous := config.ConfigStore.Load(); previous != nil {
		t.Cleanup(func() { config.ConfigStore.Store(previous) })
	}
	config.MockConfig(&config.Configuration{
		DataSource: config.DataSourceConfig{Dns: dsn},
		Redis:      config.RedisConfig{Dns: redisURL},
		Server:     config.ServerConfig{Secure: true, SecretKey: "test-only-unmatched-http-master-key"},
	})
	cfg, err := config.Fetch()
	require.NoError(t, err)
	// Other API tests may already have initialized the process-wide datasource
	// with a different DSN. This integration test owns its connection pool.
	db, err := database.ConnectDB(cfg.DataSource)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	ds := &database.Datasource{Conn: db}
	core, err := blnk.NewBlnk(ds)
	require.NoError(t, err)
	t.Cleanup(func() { _ = core.Close() })
	router := NewAPI(core).Router()
	ctx := t.Context()
	owner := model.GenerateUUIDWithSuffix("owner")
	readKey, err := core.CreateAPIKey(ctx, "reconciliation-reader", owner, []string{"reconciliation:read"}, time.Now().Add(time.Hour))
	require.NoError(t, err)
	wrongKey, err := core.CreateAPIKey(ctx, "ledger-reader", owner, []string{"ledgers:read"}, time.Now().Add(time.Hour))
	require.NoError(t, err)

	get := func(t *testing.T, path, key string, status int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		if key != "" {
			req.Header.Set("X-Blnk-Key", key)
		}
		res := httptest.NewRecorder()
		router.ServeHTTP(res, req)
		require.Equal(t, status, res.Code, res.Body.String())
		return res
	}
	upload := model.GenerateUUIDWithSuffix("upload")
	refs := []string{"statement-first", "statement-second"}
	var ids []string
	for _, ref := range refs {
		id := model.GenerateUUIDWithSuffix("external")
		require.NoError(t, ds.RecordExternalTransaction(ctx, &model.ExternalTransaction{
			ID: id, Reference: ref, Amount: 19.75, Currency: "USD", Date: time.Now(), Source: "test",
		}, upload))
		ids = append(ids, id)
	}
	addRun := func(strategy, status string, dry bool, matched, unmatched int) string {
		t.Helper()
		id := model.GenerateUUIDWithSuffix("recon")
		require.NoError(t, ds.RecordReconciliation(ctx, &model.Reconciliation{
			ReconciliationID: id, UploadID: upload, Strategy: strategy, IsDryRun: dry,
			Status: status, StartedAt: time.Now(), MatchedTransactions: matched, UnmatchedTransactions: unmatched,
		}))
		return "/reconciliation/" + id
	}
	// Seed an exact NUMERIC value that cannot round-trip through a float64.
	const exactAmount = "1234567890123456.123456789"
	_, err = db.ExecContext(ctx, "UPDATE blnk.external_transactions SET amount = $2 WHERE id = $1", ids[0], exactAmount)
	require.NoError(t, err)

	path := addRun("one_to_one", "in_progress", false, 0, 0)
	runID := path[len("/reconciliation/"):]
	require.NoError(t, ds.RecordUnmatched(ctx, runID, ids))
	require.NoError(t, ds.CompleteReconciliationResults(ctx, runID, 0, 2))
	get(t, path+"/unmatched", "", http.StatusUnauthorized)
	get(t, path+"/unmatched", wrongKey.Key, http.StatusForbidden)
	for _, limit := range []string{"0", "abc", "101"} {
		t.Run("limit="+limit, func(t *testing.T) {
			res := get(t, path+"/unmatched?limit="+limit, readKey.Key, http.StatusBadRequest)
			require.Contains(t, res.Body.String(), "GEN_VALIDATION")
		})
	}
	get(t, "/reconciliation/recon_missing/unmatched", readKey.Key, http.StatusNotFound)
	var page struct {
		Items []struct {
			ID     string          `json:"id"`
			Amount json.RawMessage `json:"amount"`
		}
		NextCursor *string `json:"next_cursor"`
	}
	require.NoError(t, json.Unmarshal(get(t, path+"/unmatched?limit=1", readKey.Key, http.StatusOK).Body.Bytes(), &page))
	require.Len(t, page.Items, 1)
	require.Equal(t, ids[0], page.Items[0].ID)
	require.Equal(t, exactAmount, string(page.Items[0].Amount))
	require.NotNil(t, page.NextCursor)
	require.NotEmpty(t, *page.NextCursor)
	cursor := *page.NextCursor
	require.NoError(t, json.Unmarshal(get(t, path+"/unmatched?limit=1&cursor="+cursor, readKey.Key, http.StatusOK).Body.Bytes(), &page))
	require.Len(t, page.Items, 1)
	require.Equal(t, ids[1], page.Items[0].ID)
	require.Nil(t, page.NextCursor)

	clean := addRun("one_to_one", "in_progress", false, 2, 0)
	duplicate := addRun("one_to_one", "in_progress", false, 2, 0)
	for _, id := range ids {
		require.NoError(t, ds.RecordMatch(ctx, &model.Match{
			ReconciliationID: clean[len("/reconciliation/"):], ExternalTransactionID: id,
			InternalTransactionID: model.GenerateUUIDWithSuffix("txn"), Date: time.Now(),
		}))
		require.NoError(t, ds.RecordMatch(ctx, &model.Match{
			ReconciliationID: duplicate[len("/reconciliation/"):], ExternalTransactionID: id,
			InternalTransactionID: "same_txn", Date: time.Now(),
		}))
	}
	require.NoError(t, ds.CompleteReconciliationResults(ctx, clean[len("/reconciliation/"):], 2, 0))
	require.NoError(t, ds.CompleteReconciliationResults(ctx, duplicate[len("/reconciliation/"):], 2, 0))

	// A completed summary reports processing counters. Detailed results have
	// their own integrity decision, published by the same finalization call.
	summaryResponse := get(t, duplicate, readKey.Key, http.StatusOK)
	var inconsistentSummary model.Reconciliation
	require.NoError(t, json.Unmarshal(summaryResponse.Body.Bytes(), &inconsistentSummary))
	require.Equal(t, duplicate[len("/reconciliation/"):], inconsistentSummary.ReconciliationID)
	require.Equal(t, upload, inconsistentSummary.UploadID)
	require.Equal(t, "completed", inconsistentSummary.Status)
	require.Equal(t, 2, inconsistentSummary.MatchedTransactions)
	require.Zero(t, inconsistentSummary.UnmatchedTransactions)
	require.NotNil(t, inconsistentSummary.CompletedAt)

	invalidDetails := get(t, duplicate+"/unmatched", readKey.Key, http.StatusConflict)
	require.Contains(t, invalidDetails.Body.String(), "RECON_RESULTS_INCONSISTENT")
	require.Contains(t, invalidDetails.Body.String(), "Start a new reconciliation")
	require.NotContains(t, invalidDetails.Body.String(), `"items"`)

	partial := addRun("one_to_one", "in_progress", false, 0, 0)
	partialSummary := get(t, partial, readKey.Key, http.StatusOK)
	require.Contains(t, partialSummary.Body.String(), `"status":"in_progress"`)
	partialDetails := get(t, partial+"/unmatched", readKey.Key, http.StatusConflict)
	require.Contains(t, partialDetails.Body.String(), "RECON_NOT_COMPLETED")
	require.NotContains(t, partialDetails.Body.String(), `"items"`)

	zeroDetails := get(t, clean+"/unmatched", readKey.Key, http.StatusOK)
	require.JSONEq(t, `{"items":[],"next_cursor":null}`, zeroDetails.Body.String())
	t.Logf("finalized inconsistent summary HTTP %d: %s", summaryResponse.Code, summaryResponse.Body.String())
	t.Logf("finalized inconsistent details HTTP %d: %s", invalidDetails.Code, invalidDetails.Body.String())
	t.Logf("partial details HTTP %d: %s", partialDetails.Code, partialDetails.Body.String())
	t.Logf("verified zero details HTTP %d: %s", zeroDetails.Code, zeroDetails.Body.String())
	t.Run("cursor from another run", func(t *testing.T) {
		res := get(t, clean+"/unmatched?cursor="+cursor, readKey.Key, http.StatusBadRequest)
		require.Contains(t, res.Body.String(), "Invalid reconciliation cursor")
	})
	historical := addRun("", "completed", false, 0, 0)
	require.Contains(t, get(t, historical+"/unmatched", readKey.Key, http.StatusConflict).Body.String(), "RECON_DETAILS_UNAVAILABLE")
	dry := addRun("one_to_one", "completed", true, 2, 0)
	require.Contains(t, get(t, dry+"/unmatched", readKey.Key, http.StatusConflict).Body.String(), "RECON_DRY_RUN")
	for _, summaryPath := range []string{dry, historical, path} {
		var summary map[string]any
		require.NoError(t, json.Unmarshal(get(t, summaryPath, readKey.Key, http.StatusOK).Body.Bytes(), &summary))
		require.Len(t, summary, 8)
		require.Equal(t, false, summary["is_dry_run"], "preserve the legacy summary contract")
		require.Equal(t, upload, summary["upload_id"])
	}
}
