package database

import (
	"context"
	"database/sql"
	"encoding/json"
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
	run := recon(upload, "one_to_one", "in_progress", false, 0, 0)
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
	neighbor := run + "_neighbor"
	require.NoError(t, ds.RecordReconciliation(ctx, &model.Reconciliation{
		ReconciliationID: neighbor, UploadID: upload, Strategy: "one_to_one", Status: "in_progress", StartedAt: time.Now(),
	}))
	require.NoError(t, ds.RecordUnmatched(ctx, neighbor, ids[:1]))
	require.NoError(t, ds.RecordUnmatched(ctx, run, ids[:2]))
	require.NoError(t, ds.RecordUnmatched(ctx, neighbor, ids[1:]))
	require.NoError(t, ds.RecordUnmatched(ctx, run, ids[2:]))
	require.NoError(t, ds.CompleteReconciliationResults(ctx, run, 0, 3))
	first, err := ds.ListUnmatchedExternal(ctx, run, 0, 2)
	require.NoError(t, err)
	require.Len(t, first, 2)
	require.Equal(t, ids[0], first[0].ID)
	require.Equal(t, json.Number("1234567890123456.123456789"), first[0].Amount)
	last, err := ds.ListUnmatchedExternal(ctx, run, first[1].RowID, 2)
	require.NoError(t, err)
	require.Len(t, last, 1)
	require.Equal(t, ids[2], last[0].ID)

	newRun := recon(upload, "one_to_one", "in_progress", false, 0, 0)
	for _, id := range ids {
		require.NoError(t, ds.RecordMatch(ctx, &model.Match{
			ReconciliationID: newRun, ExternalTransactionID: id,
			InternalTransactionID: model.GenerateUUIDWithSuffix("txn"), Date: time.Now(),
		}))
	}
	require.NoError(t, ds.CompleteReconciliationResults(ctx, newRun, 3, 0))
	empty, err := ds.ListUnmatchedExternal(ctx, newRun, 0, 2)
	require.NoError(t, err)
	require.NotNil(t, empty)
	require.Empty(t, empty)
	all, err := ds.ListUnmatchedExternal(ctx, run, 0, 10)
	require.NoError(t, err)
	require.Equal(t, append(first, last...), all)
	var neighborRowID int64
	require.NoError(t, db.QueryRowContext(ctx, "SELECT min(id) FROM blnk.unmatched WHERE reconciliation_id = $1", neighbor).Scan(&neighborRowID))
	_, err = ds.ListUnmatchedExternal(ctx, run, neighborRowID, 2)
	requireReconciliationError(t, err, apierror.ErrGenValidation)

	duplicateLedgerRun := recon(upload, "one_to_one", "in_progress", false, 0, 0)
	for _, id := range ids {
		require.NoError(t, ds.RecordMatch(ctx, &model.Match{
			ReconciliationID: duplicateLedgerRun, ExternalTransactionID: id,
			InternalTransactionID: "same_ledger", Date: time.Now(),
		}))
	}
	require.NoError(t, ds.CompleteReconciliationResults(ctx, duplicateLedgerRun, 3, 0))
	assertCode(duplicateLedgerRun, apierror.ErrReconResultsInconsistent)

	wrongUpload := recon(otherUpload, "one_to_one", "in_progress", false, 0, 0)
	require.NoError(t, ds.RecordUnmatched(ctx, wrongUpload, ids[:1]))
	require.NoError(t, ds.CompleteReconciliationResults(ctx, wrongUpload, 0, 1))
	assertCode(wrongUpload, apierror.ErrReconResultsInconsistent)
	assertCode(recon(upload, "one_to_one", "completed", false, 0, 0), apierror.ErrReconDetailsUnavailable)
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
	requireReconciliationError(t, ds.RecordMatch(ctx, &model.Match{ReconciliationID: run}), apierror.ErrGenConflict)
	requireReconciliationError(t, ds.RecordMatches(ctx, run, []model.Match{{ExternalTransactionID: row.ID}}), apierror.ErrGenConflict)
	requireReconciliationError(t, ds.RecordUnmatched(ctx, run, []string{row.ID}), apierror.ErrGenConflict)
	late := &model.ExternalTransaction{ID: row.ID + "late", Reference: "late", Amount: 1.25, Currency: "USD", Date: time.Now(), Source: "fixture"}
	requireReconciliationError(t, ds.RecordExternalTransaction(ctx, late, upload), apierror.ErrGenConflict)

	missing := newRun(upload)
	require.NoError(t, ds.CompleteReconciliationResults(ctx, missing, 0, 0))
	assertCode(missing, apierror.ErrReconResultsInconsistent)
	unpopulated := newRun(model.GenerateUUIDWithSuffix("upload"))
	require.NoError(t, ds.CompleteReconciliationResults(ctx, unpopulated, 0, 0))
	assertCode(unpopulated, apierror.ErrReconDetailsUnavailable)

	// Administration can update or delete its own fixture rows. Roll back the
	// changes so this test only verifies the absence of database write guards.
	admin, err := conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = admin.Rollback() }()
	updated, err := admin.ExecContext(ctx, "UPDATE blnk.matches SET date = NOW() WHERE reconciliation_id = $1", run)
	require.NoError(t, err)
	affected, err := updated.RowsAffected()
	require.NoError(t, err)
	require.EqualValues(t, 1, affected)
	deleted, err := admin.ExecContext(ctx, "DELETE FROM blnk.external_transactions WHERE id = $1", row.ID)
	require.NoError(t, err)
	affected, err = deleted.RowsAffected()
	require.NoError(t, err)
	require.EqualValues(t, 1, affected)
	require.NoError(t, admin.Rollback())
}

func requireReconciliationError(t *testing.T, err error, code apierror.ErrorCode) {
	t.Helper()
	var resultErr apierror.APIError
	require.ErrorAs(t, err, &resultErr)
	require.Equal(t, code, resultErr.Code)
}

func TestReconciliationWritesRaceWithFinalization_RealDB(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set TEST_DATABASE_URL for an isolated PostgreSQL instance")
	}
	conn, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	ds := Datasource{Conn: conn}

	newRun := func(t *testing.T) (string, string, *model.ExternalTransaction) {
		t.Helper()
		run, upload := model.GenerateUUIDWithSuffix("recon"), model.GenerateUUIDWithSuffix("upload")
		require.NoError(t, ds.RecordReconciliation(t.Context(), &model.Reconciliation{
			ReconciliationID: run, UploadID: upload, Strategy: "one_to_one", Status: "in_progress", StartedAt: time.Now(),
		}))
		row := &model.ExternalTransaction{ID: model.GenerateUUIDWithSuffix("ext"), Amount: 1.25, Currency: "USD", Date: time.Now(), Source: "test"}
		return run, upload, row
	}
	hold := func(t *testing.T, statement string) *sql.Tx {
		t.Helper()
		tx, err := conn.BeginTx(t.Context(), nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback() })
		_, err = tx.ExecContext(t.Context(), statement)
		require.NoError(t, err)
		return tx
	}
	waitForLock := func(t *testing.T, queryPart string) {
		t.Helper()
		require.Eventually(t, func() bool {
			var waiting bool
			err := conn.QueryRowContext(t.Context(), `
				SELECT EXISTS (SELECT 1 FROM pg_stat_activity
				WHERE datname = current_database() AND wait_event_type = 'Lock' AND strpos(query, $1) > 0)`, queryPart).Scan(&waiting)
			return err == nil && waiting
		}, 5*time.Second, 10*time.Millisecond, "query did not block: %s", queryPart)
	}
	start := func(ctx context.Context, fn func(context.Context) error) <-chan error {
		done := make(chan error, 1)
		go func() { done <- fn(ctx) }()
		return done
	}
	finish := func(t *testing.T, done <-chan error) error {
		t.Helper()
		select {
		case err := <-done:
			return err
		case <-time.After(5 * time.Second):
			t.Fatal("database operation did not finish")
			return nil
		}
	}

	t.Run("result writer commits before finalization", func(t *testing.T) {
		ctx := t.Context()
		run, upload, row := newRun(t)
		require.NoError(t, ds.RecordExternalTransaction(ctx, row, upload))
		gate := hold(t, "LOCK TABLE blnk.unmatched IN SHARE MODE")
		writer := start(ctx, func(ctx context.Context) error { return ds.RecordUnmatched(ctx, run, []string{row.ID}) })
		waitForLock(t, "INSERT INTO blnk.unmatched")
		finalizer := start(ctx, func(ctx context.Context) error { return ds.CompleteReconciliationResults(ctx, run, 0, 1) })
		waitForLock(t, "FOR UPDATE")
		require.NoError(t, gate.Commit())
		require.NoError(t, finish(t, writer))
		require.NoError(t, finish(t, finalizer))

		page, err := ds.ListUnmatchedExternal(ctx, run, 0, 2)
		require.NoError(t, err)
		require.Len(t, page, 1)
		require.Equal(t, row.ID, page[0].ID)
	})

	t.Run("upload writer commits before finalization", func(t *testing.T) {
		ctx := t.Context()
		run, upload, row := newRun(t)
		require.NoError(t, ds.RecordUnmatched(ctx, run, []string{row.ID}))
		gate := hold(t, "LOCK TABLE blnk.external_transactions IN SHARE MODE")
		writer := start(ctx, func(ctx context.Context) error { return ds.RecordExternalTransaction(ctx, row, upload) })
		waitForLock(t, "INSERT INTO blnk.external_transactions")
		finalizer := start(ctx, func(ctx context.Context) error { return ds.CompleteReconciliationResults(ctx, run, 0, 1) })
		waitForLock(t, "SELECT pg_advisory_xact_lock(")
		require.NoError(t, gate.Commit())
		require.NoError(t, finish(t, writer))
		require.NoError(t, finish(t, finalizer))

		page, err := ds.ListUnmatchedExternal(ctx, run, 0, 2)
		require.NoError(t, err)
		require.Len(t, page, 1)
		require.Equal(t, row.ID, page[0].ID)
	})

	t.Run("finalizer commits before either writer", func(t *testing.T) {
		ctx := t.Context()
		run, upload, row := newRun(t)
		require.NoError(t, ds.RecordExternalTransaction(ctx, row, upload))
		require.NoError(t, ds.RecordMatch(ctx, &model.Match{
			ReconciliationID: run, ExternalTransactionID: row.ID, InternalTransactionID: "ledger", Amount: row.Amount, Date: time.Now(),
		}))
		gate := hold(t, "LOCK TABLE blnk.matches IN ACCESS EXCLUSIVE MODE")
		finalizer := start(ctx, func(ctx context.Context) error { return ds.CompleteReconciliationResults(ctx, run, 1, 0) })
		waitForLock(t, "WITH classified AS")
		resultWriter := start(ctx, func(ctx context.Context) error { return ds.RecordUnmatched(ctx, run, []string{row.ID}) })
		waitForLock(t, "FOR SHARE")
		late := *row
		late.ID += "-late"
		uploadWriter := start(ctx, func(ctx context.Context) error { return ds.RecordExternalTransaction(ctx, &late, upload) })
		waitForLock(t, "SELECT pg_advisory_xact_lock_shared(")
		require.NoError(t, gate.Commit())
		require.NoError(t, finish(t, finalizer))
		requireReconciliationError(t, finish(t, resultWriter), apierror.ErrGenConflict)
		requireReconciliationError(t, finish(t, uploadWriter), apierror.ErrGenConflict)

		page, err := ds.ListUnmatchedExternal(ctx, run, 0, 2)
		require.NoError(t, err)
		require.Empty(t, page)
	})
}
