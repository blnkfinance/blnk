package database

import (
	"database/sql"
	"os"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/internal/apierror"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

func TestListUnmatchedExternal_RealDB(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set TEST_DATABASE_URL for an isolated PostgreSQL instance")
	}
	ctx := t.Context()
	db, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	ds := Datasource{Conn: db}

	upload, otherUpload := model.GenerateUUIDWithSuffix("upload"), model.GenerateUUIDWithSuffix("upload")
	recon := func(upload, strategy, status string, dry bool, matched, unmatched int) string {
		t.Helper()
		id := model.GenerateUUIDWithSuffix("recon")
		require.NoError(t, ds.RecordReconciliation(ctx, &model.Reconciliation{
			ReconciliationID: id, UploadID: upload, Strategy: strategy, IsDryRun: dry,
			Status: status, StartedAt: time.Now(), MatchedTransactions: matched, UnmatchedTransactions: unmatched,
		}))
		return id
	}
	assertCode := func(id string, code apierror.ErrorCode) {
		t.Helper()
		items, err := ds.ListUnmatchedExternal(ctx, id, 0, 10)
		var apiErr apierror.APIError
		require.ErrorAs(t, err, &apiErr)
		require.Equal(t, code, apiErr.Code)
		require.Nil(t, items)
	}
	oldRun := recon(upload, "one_to_one", "completed", false, 0, 3)
	var ids []string
	for _, amount := range []string{"1234567890123456.123456789", "1.02", "0.03"} {
		id := model.GenerateUUIDWithSuffix("external")
		_, err := db.ExecContext(ctx, `INSERT INTO blnk.external_transactions
			(id, reference, currency, amount, date, source, upload_id)
			VALUES ($1, $2, 'USD', $3, NOW(), 'test', $4)`, id, id, amount, upload)
		require.NoError(t, err)
		ids = append(ids, id)
	}
	// Interleave rows from the next run in index order and share the upload.
	neighbor := oldRun + "_neighbor"
	require.NoError(t, ds.RecordReconciliation(ctx, &model.Reconciliation{
		ReconciliationID: neighbor, UploadID: upload, Strategy: "one_to_one", Status: "in_progress", StartedAt: time.Now(),
	}))
	require.NoError(t, ds.RecordUnmatched(ctx, neighbor, ids[:1]))
	require.NoError(t, ds.RecordUnmatched(ctx, oldRun, ids[:2]))
	require.NoError(t, ds.RecordUnmatched(ctx, neighbor, ids[1:]))
	require.NoError(t, ds.RecordUnmatched(ctx, oldRun, ids[2:]))
	first, err := ds.ListUnmatchedExternal(ctx, oldRun, 0, 2)
	require.NoError(t, err)
	require.Len(t, first, 2)
	require.Equal(t, ids[0], first[0].ID)
	require.Equal(t, "1234567890123456.123456789", first[0].Amount)
	last, err := ds.ListUnmatchedExternal(ctx, oldRun, first[1].RowID, 2)
	require.NoError(t, err)
	require.Len(t, last, 1)
	require.Equal(t, ids[2], last[0].ID)

	newRun := recon(upload, "one_to_one", "completed", false, 3, 0)
	for _, id := range ids {
		require.NoError(t, ds.RecordMatch(ctx, &model.Match{
			ReconciliationID: newRun, ExternalTransactionID: id,
			InternalTransactionID: model.GenerateUUIDWithSuffix("txn"), Date: time.Now(),
		}))
	}
	empty, err := ds.ListUnmatchedExternal(ctx, newRun, 0, 2)
	require.NoError(t, err)
	require.NotNil(t, empty)
	require.Empty(t, empty)
	history, err := ds.ListUnmatchedExternal(ctx, oldRun, 0, 10)
	require.NoError(t, err)
	require.Equal(t, append(first, last...), history)

	duplicateLedgerRun := recon(upload, "one_to_one", "completed", false, 3, 0)
	for _, id := range ids {
		require.NoError(t, ds.RecordMatch(ctx, &model.Match{
			ReconciliationID: duplicateLedgerRun, ExternalTransactionID: id,
			InternalTransactionID: "same_ledger", Date: time.Now(),
		}))
	}
	assertCode(duplicateLedgerRun, apierror.ErrReconResultsInconsistent)

	wrongUpload := recon(otherUpload, "one_to_one", "completed", false, 0, 1)
	require.NoError(t, ds.RecordUnmatched(ctx, wrongUpload, ids[:1]))
	assertCode(wrongUpload, apierror.ErrReconResultsInconsistent)
	assertCode(recon(upload, "one_to_one", "completed", false, 0, 0), apierror.ErrReconResultsInconsistent)
	assertCode(recon(otherUpload, "one_to_one", "completed", false, 0, 0), apierror.ErrReconDetailsUnavailable)
	assertCode(recon(upload, "", "completed", false, 0, 0), apierror.ErrReconDetailsUnavailable)
	assertCode(recon(upload, "one_to_one", "completed", true, 0, 0), apierror.ErrReconDryRun)
	assertCode(recon(upload, "many_to_one", "completed", false, 0, 0), apierror.ErrReconUnsupportedStrategy)
	assertCode(recon(upload, "one_to_one", "started", false, 0, 0), apierror.ErrReconNotCompleted)
}

func TestCompleteReconciliationResults_RealDB(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set TEST_DATABASE_URL for an isolated PostgreSQL instance")
	}
	ctx := t.Context()
	conn, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	ds := Datasource{Conn: conn}
	upload := model.GenerateUUIDWithSuffix("upload")
	newRun := func(uploadID string) string {
		t.Helper()
		id := model.GenerateUUIDWithSuffix("recon")
		require.NoError(t, ds.RecordReconciliation(ctx, &model.Reconciliation{
			ReconciliationID: id, UploadID: uploadID, Strategy: "one_to_one", Status: "in_progress", StartedAt: time.Now(),
		}))
		return id
	}
	assertCode := func(id string, code apierror.ErrorCode) {
		t.Helper()
		rows, err := ds.ListUnmatchedExternal(ctx, id, 0, 2)
		var resultErr apierror.APIError
		require.ErrorAs(t, err, &resultErr)
		require.Equal(t, code, resultErr.Code)
		require.Nil(t, rows)
	}
	addInput := func(uploadID string) *model.ExternalTransaction {
		t.Helper()
		row := &model.ExternalTransaction{ID: model.GenerateUUIDWithSuffix("ext"), Reference: "fixture", Amount: 1.25, Currency: "USD", Date: time.Now(), Source: "fixture"}
		require.NoError(t, ds.RecordExternalTransaction(ctx, row, uploadID))
		return row
	}
	row := addInput(upload)
	run := newRun(upload)
	assertCode(run, apierror.ErrReconNotCompleted)
	require.NoError(t, ds.RecordMatch(ctx, &model.Match{ReconciliationID: run, ExternalTransactionID: row.ID, InternalTransactionID: "ledger", Amount: 1.25, Date: time.Now()}))
	require.NoError(t, ds.CompleteReconciliationResults(ctx, run, 1, 0))
	require.NoError(t, ds.CompleteReconciliationResults(ctx, run, 1, 0))
	require.Error(t, ds.CompleteReconciliationResults(ctx, run, 0, 1))
	require.Error(t, ds.UpdateReconciliationStatus(ctx, run, "failed", 0, 0))
	empty, err := ds.ListUnmatchedExternal(ctx, run, 0, 2)
	require.NoError(t, err)
	require.NotNil(t, empty)
	require.Empty(t, empty)
	var writeErr apierror.APIError
	require.ErrorAs(t, ds.RecordUnmatched(ctx, run, []string{row.ID}), &writeErr)
	require.Contains(t, writeErr.Details.(error).Error(), "Cannot change validated reconciliation results")
	require.ErrorAs(t, ds.RecordExternalTransaction(ctx, &model.ExternalTransaction{ID: row.ID + "late", Reference: "late", Amount: 1.25, Currency: "USD", Date: time.Now(), Source: "fixture"}, upload), &writeErr)
	require.Contains(t, writeErr.Details.(error).Error(), "Cannot change an upload with validated reconciliation results")
	missing := newRun(upload)
	require.NoError(t, ds.CompleteReconciliationResults(ctx, missing, 0, 0))
	assertCode(missing, apierror.ErrReconResultsInconsistent)
	unpopulated := newRun(model.GenerateUUIDWithSuffix("upload"))
	require.NoError(t, ds.CompleteReconciliationResults(ctx, unpopulated, 0, 0))
	assertCode(unpopulated, apierror.ErrReconDetailsUnavailable)

	secondRun := newRun(upload)
	writer, err := conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = writer.Rollback() }()
	_, err = writer.ExecContext(ctx, `INSERT INTO blnk.unmatched (external_transaction_id, reconciliation_id, date) VALUES ($1,$2,NOW())`, row.ID, secondRun)
	require.NoError(t, err)
	result := make(chan error, 1)
	go func() { result <- ds.CompleteReconciliationResults(ctx, secondRun, 0, 1) }()
	// The writer owns the shared lock until commit. The finalizer must wait.
	require.Eventually(t, func() bool {
		var waiting bool
		err := conn.QueryRowContext(ctx, `
			SELECT EXISTS (SELECT 1 FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock'
			AND query LIKE '%result_validation, matched_transactions%' AND query LIKE '%FOR UPDATE%')`).Scan(&waiting)
		return err == nil && waiting
	}, 3*time.Second, 10*time.Millisecond)
	assertCode(secondRun, apierror.ErrReconNotCompleted)
	require.NoError(t, writer.Commit())
	select {
	case err := <-result:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("finalization did not finish after the result writer committed")
	}
	page, err := ds.ListUnmatchedExternal(ctx, secondRun, 0, 2)
	require.NoError(t, err)
	require.Len(t, page, 1)
	require.Equal(t, row.ID, page[0].ID)
}
