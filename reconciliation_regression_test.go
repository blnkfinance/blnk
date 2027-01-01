package blnk

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	_ "github.com/lib/pq"
	"github.com/stretchr/testify/assert"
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
	var raw *sql.DB
	if pg, ok := ds.(*database.Datasource); ok && pg.Conn != nil {
		raw = pg.Conn
	} else {
		raw, err = sql.Open("postgres", dsn)
		require.NoError(t, err)
		t.Cleanup(func() { _ = raw.Close() })
	}
	if err := raw.Ping(); err != nil {
		t.Skipf("test database unavailable: %v", err)
	}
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

// Exact-reference one_to_one matching must keep case-insensitive equals, queued
// _q copies, currency filtering, and one-claim-per-internal semantics.
func TestReconRegression_ExactReferenceLookupPreservesMatchSemantics(t *testing.T) {
	core, ds, raw := reconRegressionEnv(t)
	ctx := context.Background()
	prefix := fmt.Sprintf("rx%d", time.Now().UnixNano())

	src, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: GeneralLedgerID, Indicator: prefix + "-src"})
	require.NoError(t, err)
	dst, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: GeneralLedgerID, Indicator: prefix + "-dst"})
	require.NoError(t, err)
	eurSrc, err := ds.CreateBalance(model.Balance{Currency: "EUR", LedgerID: GeneralLedgerID, Indicator: prefix + "-eursrc"})
	require.NoError(t, err)
	eurDst, err := ds.CreateBalance(model.Balance{Currency: "EUR", LedgerID: GeneralLedgerID, Indicator: prefix + "-eurdst"})
	require.NoError(t, err)

	post := func(ref, currency, source, dest string, amount float64, skipQueue bool) *model.Transaction {
		txn, err := core.QueueTransaction(ctx, &model.Transaction{
			Reference: ref, Source: source, Destination: dest, Amount: amount, Currency: currency,
			AllowOverdraft: true, Precision: 100, SkipQueue: skipQueue,
		})
		require.NoError(t, err)
		return txn
	}

	applied := post(prefix+"-Pay", "USD", src.BalanceID, dst.BalanceID, 10, true)
	queued := post(prefix+"-queued", "USD", src.BalanceID, dst.BalanceID, 11, false)
	queuedCopy := post(prefix+"-queued_q", "USD", src.BalanceID, dst.BalanceID, 11, true)
	joined := post(prefix+"-part1 | "+prefix+"-part2", "USD", src.BalanceID, dst.BalanceID, 13, true)
	nonASCII := post(prefix+"-οδος", "USD", src.BalanceID, dst.BalanceID, 14, true)
	post(prefix+"-eur", "EUR", eurSrc.BalanceID, eurDst.BalanceID, 12, true)

	rule, err := core.CreateMatchingRule(ctx, model.MatchingRule{Name: prefix, Criteria: []model.MatchingCriteria{{Field: "reference", Operator: "equals"}}})
	require.NoError(t, err)

	upload := model.GenerateUUIDWithSuffix("upload")
	rows := []model.ExternalTransaction{
		{ID: prefix + "-ext-case", Reference: prefix + "-pay", Amount: 10, Currency: "USD", Date: time.Now(), Source: "test"},
		{ID: prefix + "-ext-q", Reference: queuedCopy.Reference, Amount: 11, Currency: "USD", Date: time.Now(), Source: "test"},
		{ID: prefix + "-ext-plain-vs-q", Reference: prefix + "-queued", Amount: 11, Currency: "USD", Date: time.Now(), Source: "test"},
		{ID: prefix + "-ext-eur", Reference: prefix + "-eur", Amount: 12, Currency: "USD", Date: time.Now(), Source: "test"},
		{ID: prefix + "-ext-dup", Reference: prefix + "-PAY", Amount: 10, Currency: "USD", Date: time.Now(), Source: "test"},
		{ID: prefix + "-ext-joined-part", Reference: prefix + "-PART2", Amount: 13, Currency: "USD", Date: time.Now(), Source: "test"},
		{ID: prefix + "-ext-joined-whole", Reference: joined.Reference, Amount: 13, Currency: "USD", Date: time.Now(), Source: "test"},
		{ID: prefix + "-ext-nonascii", Reference: prefix + "-ΟΔΟΣ", Amount: 14, Currency: "USD", Date: time.Now(), Source: "test"},
	}
	for i := range rows {
		require.NoError(t, ds.RecordExternalTransaction(ctx, &rows[i], upload))
	}

	id, err := core.StartReconciliation(ctx, upload, "one_to_one", "", []string{rule.RuleID}, false)
	require.NoError(t, err)
	rec := reconWaitCompleted(t, ds, id)

	matched := map[string]string{}
	q, err := raw.Query(`SELECT external_transaction_id, internal_transaction_id FROM blnk.matches WHERE reconciliation_id = $1`, id)
	require.NoError(t, err)
	for q.Next() {
		var ext, internal string
		require.NoError(t, q.Scan(&ext, &internal))
		matched[ext] = internal
	}
	require.NoError(t, q.Err())
	require.NoError(t, q.Close())

	caseMatched, caseOK := matched[prefix+"-ext-case"]
	dupMatched, dupOK := matched[prefix+"-ext-dup"]
	require.True(t, caseOK != dupOK, "exactly one of the two case-variant external rows may claim the same internal transaction")
	if caseOK {
		require.Equal(t, applied.TransactionID, caseMatched, "equals must ignore reference case")
	} else {
		require.Equal(t, applied.TransactionID, dupMatched, "equals must ignore reference case")
	}
	require.Equal(t, queuedCopy.TransactionID, matched[prefix+"-ext-q"], "an external _q reference must match the queued copy")
	require.Equal(t, queued.TransactionID, matched[prefix+"-ext-plain-vs-q"], "equals must match the original reference, not the _q copy")
	require.Equal(t, joined.TransactionID, matched[prefix+"-ext-joined-part"], "equals must match any part of a joined reference ignoring case")
	require.NotContains(t, matched, prefix+"-ext-joined-whole", "equals compares against split parts, not the whole joined string")
	require.Equal(t, nonASCII.TransactionID, matched[prefix+"-ext-nonascii"], "non-ASCII reference must preserve Go EqualFold semantics")
	require.NotContains(t, matched, prefix+"-ext-eur", "currency prefilter must still reject a different currency")
	require.Equal(t, 5, rec.MatchedTransactions)
	require.Equal(t, 3, rec.UnmatchedTransactions)
}

// A date rule must compare the moment a bank record names, whatever offset it is
// written with. Rows 1 to 3 name the moment of the payment. Rows 4 and 5 are an
// hour away from it, and row 5 shows the same clock time as the payment.
func TestReconRegression_DateRuleHonoursOffset(t *testing.T) {
	core, ds, raw := reconRegressionEnv(t)
	ctx := context.Background()
	prefix := fmt.Sprintf("rr%d", time.Now().UnixNano())
	src, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: GeneralLedgerID, Indicator: prefix + "-src"})
	require.NoError(t, err)
	dst, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: GeneralLedgerID, Indicator: prefix + "-dst"})
	require.NoError(t, err)
	rule, err := core.CreateMatchingRule(ctx, model.MatchingRule{Name: prefix, Criteria: []model.MatchingCriteria{
		{Field: "reference", Operator: "equals"},
		{Field: "date", Operator: "equals", AllowableDrift: 1800},
	}})
	require.NoError(t, err)

	lagos := time.FixedZone("", 3600)
	newYork := time.FixedZone("", -5*3600)
	rows := func(run string) []model.ExternalTransaction {
		out := make([]model.ExternalTransaction, 5)
		for i := range out {
			ref := fmt.Sprintf("%s-%s-%d", prefix, run, i+1)
			txn, err := core.QueueTransaction(ctx, &model.Transaction{
				Reference: ref, Source: src.BalanceID, Destination: dst.BalanceID,
				Amount: 10, Currency: "USD", AllowOverdraft: true, Precision: 100, SkipQueue: true,
			})
			require.NoError(t, err)
			at := txn.CreatedAt.UTC()
			date := []time.Time{
				at.In(lagos), at, at.In(newYork),
				at.Add(time.Hour), at.Add(-time.Hour).In(lagos),
			}[i]
			out[i] = model.ExternalTransaction{ID: ref, Reference: ref, Amount: 10, Currency: "USD", Date: date, Source: "test"}
		}
		return out
	}

	for run, start := range map[string]func([]model.ExternalTransaction) (string, error){
		"upload": func(ext []model.ExternalTransaction) (string, error) {
			upload := model.GenerateUUIDWithSuffix("upload")
			for i := range ext {
				require.NoError(t, ds.RecordExternalTransaction(ctx, &ext[i], upload))
			}
			return core.StartReconciliation(ctx, upload, "one_to_one", "", []string{rule.RuleID}, false)
		},
		"instant": func(ext []model.ExternalTransaction) (string, error) {
			return core.StartInstantReconciliation(ctx, ext, "one_to_one", "", []string{rule.RuleID}, false)
		},
	} {
		t.Run(run, func(t *testing.T) {
			ext := rows(run)
			id, err := start(ext)
			require.NoError(t, err)
			rec := reconWaitCompleted(t, ds, id)

			for i, row := range ext {
				var matched int
				require.NoError(t, raw.QueryRow(`SELECT count(*) FROM blnk.matches m
					JOIN blnk.external_transactions e ON e.id = m.external_transaction_id
					WHERE m.reconciliation_id = $1 AND e.reference = $2`, id, row.Reference).Scan(&matched))
				want := 0
				if i < 3 {
					want = 1
				}
				assert.Equal(t, want, matched, "row %d, dated %s", i+1, row.Date.Format(time.RFC3339))
			}
			assert.Equal(t, 3, rec.MatchedTransactions)
			assert.Equal(t, 2, rec.UnmatchedTransactions)
		})
	}
}
