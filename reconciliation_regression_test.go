package blnk

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	_ "github.com/lib/pq"
	"github.com/stretchr/testify/require"

	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/model"
)

// reconRegressionEnv connects to the local test Postgres and Redis used by the
// other integration tests. Override with BLNK_DATA_SOURCE_DNS / BLNK_REDIS_DNS.
func reconRegressionEnv(t *testing.T) (*Blnk, database.IDataSource, *sql.DB) {
	t.Helper()
	dsn := "postgres://postgres:password@localhost:5432/blnk?sslmode=disable"
	if v := os.Getenv("BLNK_DATA_SOURCE_DNS"); v != "" {
		dsn = v
	}
	redisDSN := "localhost:6379"
	if v := os.Getenv("BLNK_REDIS_DNS"); v != "" {
		redisDSN = v
	}
	if previous := config.ConfigStore.Load(); previous != nil {
		t.Cleanup(func() { config.ConfigStore.Store(previous) })
	}
	config.MockConfig(&config.Configuration{
		DataSource:     config.DataSourceConfig{Dns: dsn},
		Redis:          config.RedisConfig{Dns: redisDSN},
		Reconciliation: config.ReconciliationConfig{ProgressInterval: 10},
		Transaction:    config.TransactionConfig{MaxWorkers: 1, BatchSize: 100},
	})
	cfg, err := config.Fetch()
	require.NoError(t, err)
	ds, err := database.NewDataSource(cfg)
	if err != nil {
		t.Skipf("test database unavailable: %v", err)
	}
	raw, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	if err := raw.Ping(); err != nil {
		t.Skipf("test database unavailable: %v", err)
	}
	t.Cleanup(func() { _ = raw.Close() })
	core, err := NewBlnk(ds)
	require.NoError(t, err)
	t.Cleanup(func() { _ = core.Close() })
	return core, ds, raw
}

func reconWaitCompleted(t *testing.T, ds database.IDataSource, id string) *model.Reconciliation {
	t.Helper()
	for i := 0; i < 600; i++ {
		rec, err := ds.GetReconciliation(t.Context(), id)
		require.NoError(t, err)
		if rec.Status == StatusCompleted || rec.Status == StatusFailed {
			require.Equal(t, StatusCompleted, rec.Status)
			return rec
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("reconciliation %s did not finish", id)
	return nil
}

// A one_to_one run must classify every external row exactly once: matched rows
// must not also be stored as unmatched, and the counters must agree with the rows.
func TestReconRegression_MatchedRowsAreNotAlsoUnmatched(t *testing.T) {
	core, ds, raw := reconRegressionEnv(t)
	ctx := context.Background()
	prefix := fmt.Sprintf("rr%d", time.Now().UnixNano())

	src, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: GeneralLedgerID, Indicator: prefix + "-src"})
	require.NoError(t, err)
	dst, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: GeneralLedgerID, Indicator: prefix + "-dst"})
	require.NoError(t, err)
	const matchedWant = 5
	for i := 0; i < matchedWant; i++ {
		_, err := core.QueueTransaction(ctx, &model.Transaction{
			Reference: fmt.Sprintf("%s-ref-%d", prefix, i), Source: src.BalanceID, Destination: dst.BalanceID,
			Amount: float64(10 + i), Currency: "USD", AllowOverdraft: true, Precision: 100, SkipQueue: true,
		})
		require.NoError(t, err)
	}
	rule, err := core.CreateMatchingRule(ctx, model.MatchingRule{Name: prefix, Criteria: []model.MatchingCriteria{{Field: "reference", Operator: "equals"}}})
	require.NoError(t, err)

	upload := model.GenerateUUIDWithSuffix("upload")
	const total = 230
	for i := 0; i < total; i++ {
		ref := fmt.Sprintf("%s-nomatch-%d", prefix, i)
		if i < matchedWant {
			ref = fmt.Sprintf("%s-ref-%d", prefix, i)
		}
		require.NoError(t, ds.RecordExternalTransaction(ctx, &model.ExternalTransaction{
			ID: fmt.Sprintf("%s-ext-%03d", prefix, i), Reference: ref, Amount: float64(10 + i%matchedWant), Currency: "USD", Date: time.Now(), Source: "test",
		}, upload))
	}

	id, err := core.StartReconciliation(ctx, upload, "one_to_one", "", []string{rule.RuleID}, false)
	require.NoError(t, err)
	rec := reconWaitCompleted(t, ds, id)

	var matchRows, unmatchedRows, both int
	require.NoError(t, raw.QueryRow(`SELECT count(*) FROM blnk.matches WHERE reconciliation_id = $1`, id).Scan(&matchRows))
	require.NoError(t, raw.QueryRow(`SELECT count(*) FROM blnk.unmatched WHERE reconciliation_id = $1`, id).Scan(&unmatchedRows))
	require.NoError(t, raw.QueryRow(`SELECT count(*) FROM blnk.matches m JOIN blnk.unmatched u
		ON u.reconciliation_id = m.reconciliation_id AND u.external_transaction_id = m.external_transaction_id
		WHERE m.reconciliation_id = $1`, id).Scan(&both))

	require.Equal(t, matchedWant, rec.MatchedTransactions, "matched counter")
	require.Equal(t, total-matchedWant, rec.UnmatchedTransactions, "unmatched counter")
	require.Equal(t, matchedWant, matchRows, "rows in matches")
	require.Equal(t, total-matchedWant, unmatchedRows, "rows in unmatched")
	require.Zero(t, both, "no external row may be both matched and unmatched")
}

// Two uploads reconciled back to back must each be processed with their own
// external rows; the page cache must not serve one upload's rows to another.
func TestReconRegression_BackToBackUploadsUseTheirOwnRows(t *testing.T) {
	core, ds, raw := reconRegressionEnv(t)
	ctx := context.Background()
	prefix := fmt.Sprintf("rb%d", time.Now().UnixNano())

	rule, err := core.CreateMatchingRule(ctx, model.MatchingRule{Name: prefix, Criteria: []model.MatchingCriteria{{Field: "reference", Operator: "equals"}}})
	require.NoError(t, err)

	makeUpload := func(tag string, n int) (string, map[string]bool) {
		upload := model.GenerateUUIDWithSuffix("upload")
		ids := map[string]bool{}
		for i := 0; i < n; i++ {
			id := fmt.Sprintf("%s-%s-ext-%03d", prefix, tag, i)
			require.NoError(t, ds.RecordExternalTransaction(ctx, &model.ExternalTransaction{
				ID: id, Reference: prefix + "-" + tag + "-nomatch", Amount: 1, Currency: "USD", Date: time.Now(), Source: "test",
			}, upload))
			ids[id] = true
		}
		return upload, ids
	}
	uploadA, idsA := makeUpload("a", 30)
	uploadB, idsB := makeUpload("b", 20)

	for _, up := range []struct {
		upload string
		ids    map[string]bool
	}{{uploadA, idsA}, {uploadB, idsB}} {
		id, err := core.StartReconciliation(ctx, up.upload, "one_to_one", "", []string{rule.RuleID}, false)
		require.NoError(t, err)
		rec := reconWaitCompleted(t, ds, id)
		rows, err := raw.Query(`SELECT external_transaction_id FROM blnk.unmatched WHERE reconciliation_id = $1`, id)
		require.NoError(t, err)
		seen := map[string]bool{}
		for rows.Next() {
			var e string
			require.NoError(t, rows.Scan(&e))
			require.True(t, up.ids[e], "run %s stored external %s from another upload", id, e)
			require.False(t, seen[e], "duplicate unmatched row %s", e)
			seen[e] = true
		}
		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())
		require.Len(t, seen, len(up.ids), "every external row of the upload should be unmatched exactly once")
		require.Equal(t, len(up.ids), rec.UnmatchedTransactions)
	}
}
