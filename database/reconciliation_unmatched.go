package database

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/blnkfinance/blnk/internal/apierror"
	"github.com/blnkfinance/blnk/model"
)

const reconciliationUploadLockKey = "hashtextextended('blnk.reconciliation.upload:' || $1, 0)"

// ListUnmatchedExternal reads the validation marker and page in the same snapshot.
func (d Datasource) ListUnmatchedExternal(ctx context.Context, id string, after int64, limit int) ([]model.UnmatchedExternalTransaction, error) {
	tx, err := d.Conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	var uploadID, status string
	var strategy, validation sql.NullString
	var dryRun sql.NullBool
	err = tx.QueryRowContext(ctx, `
		SELECT upload_id, status, strategy, is_dry_run, result_validation
		FROM blnk.reconciliations WHERE reconciliation_id = $1`, id).
		Scan(&uploadID, &status, &strategy, &dryRun, &validation)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return nil, apierror.NewAPIError(apierror.ErrReconNotFound, "Reconciliation not found", nil)
	case err != nil:
		return nil, err
	case !strategy.Valid || !dryRun.Valid:
		return nil, apierror.NewAPIError(apierror.ErrReconDetailsUnavailable, "This reconciliation predates stored result details", nil)
	case dryRun.Bool:
		return nil, apierror.NewAPIError(apierror.ErrReconDryRun, "Dry runs do not store result details", nil)
	case strategy.String != "one_to_one":
		return nil, apierror.NewAPIError(apierror.ErrReconUnsupportedStrategy, "Result details require the one_to_one strategy", nil)
	case status != "completed":
		return nil, apierror.NewAPIError(apierror.ErrReconNotCompleted, "Reconciliation did not complete successfully", nil)
	}

	switch validation.String {
	case "valid":
	case "empty":
		return nil, apierror.NewAPIError(apierror.ErrReconDetailsUnavailable, "No stored input records for this reconciliation upload", nil)
	case "inconsistent":
		return nil, apierror.NewAPIError(apierror.ErrReconResultsInconsistent, "Stored results do not agree with the reconciliation upload. Start a new reconciliation to regenerate the results", nil)
	default:
		return nil, apierror.NewAPIError(apierror.ErrReconDetailsUnavailable, "Result details have not been validated for this reconciliation", nil)
	}
	if after != 0 {
		var exists bool
		err := tx.QueryRowContext(ctx, `SELECT EXISTS (
			SELECT 1 FROM blnk.unmatched WHERE reconciliation_id = $1 AND id = $2
		)`, id, after).Scan(&exists)
		if err != nil {
			return nil, err
		}
		if !exists {
			return nil, apierror.NewAPIError(apierror.ErrGenValidation, "Invalid reconciliation cursor", nil)
		}
	}

	// Bound the scan on both index keys so it can seek directly to this run.
	rows, err := tx.QueryContext(ctx, `
		SELECT u.id, e.id, e.reference, e.amount::text, e.currency
		FROM blnk.unmatched u
		LEFT JOIN blnk.external_transactions e ON e.id = u.external_transaction_id AND e.upload_id = $2
		WHERE (u.reconciliation_id, u.id) > ($1, $3) AND u.reconciliation_id <= $1
		ORDER BY u.reconciliation_id, u.id LIMIT $4`, id, uploadID, after, limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	items := make([]model.UnmatchedExternalTransaction, 0)
	for rows.Next() {
		var item model.UnmatchedExternalTransaction
		var id, reference, amount, currency sql.NullString
		if err := rows.Scan(&item.RowID, &id, &reference, &amount, &currency); err != nil {
			return nil, err
		}
		if !id.Valid || !amount.Valid || !json.Valid([]byte(amount.String)) {
			return nil, apierror.NewAPIError(apierror.ErrReconResultsInconsistent, "Stored results cannot be read. Start a new reconciliation to regenerate the results", nil)
		}
		item.ID, item.Reference, item.Amount, item.Currency = id.String, reference.String, json.Number(amount.String), currency.String
		items = append(items, item)
	}
	return items, rows.Err()
}

// checkReconciliationResultWrite holds the same run rows that finalization locks
// exclusively. Check and write must use the same transaction.
func checkReconciliationResultWrite(ctx context.Context, tx *sql.Tx, id string) error {
	var finalized bool
	err := tx.QueryRowContext(ctx, `
		SELECT COALESCE(bool_or(result_validation = 'valid'), false)
		FROM (
			SELECT result_validation FROM blnk.reconciliations
			WHERE reconciliation_id = $1 ORDER BY id FOR SHARE
		) AS runs`, id).Scan(&finalized)
	if err != nil {
		return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to check reconciliation result state", err)
	}
	if finalized {
		return apierror.NewAPIError(apierror.ErrGenConflict, "Cannot change validated reconciliation results", nil)
	}
	return nil
}

// checkReconciliationUploadWrite serializes upload writes with finalization.
// Read the marker in a separate statement so it sees the finalizer's commit
// even when acquiring the shared lock had to wait.
func checkReconciliationUploadWrite(ctx context.Context, tx *sql.Tx, uploadID string) error {
	if _, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock_shared("+reconciliationUploadLockKey+")", uploadID); err != nil {
		return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to lock reconciliation upload", err)
	}
	var finalized bool
	err := tx.QueryRowContext(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM blnk.reconciliations WHERE upload_id = $1 AND result_validation = 'valid'
		)`, uploadID).Scan(&finalized)
	if err != nil {
		return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to check reconciliation upload state", err)
	}
	if finalized {
		return apierror.NewAPIError(apierror.ErrGenConflict, "Cannot change an upload with validated reconciliation results", nil)
	}
	return nil
}

// CompleteReconciliationResults atomically publishes the summary and the audit.
// Result writers take shared row locks. Upload writers share the upload lock
// even when a run does not yet exist.
func (d Datasource) CompleteReconciliationResults(ctx context.Context, id string, matched, unmatched int) error {
	tx, err := d.Conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	var uploadID string
	if err := tx.QueryRowContext(ctx, `SELECT upload_id FROM blnk.reconciliations WHERE reconciliation_id = $1`, id).Scan(&uploadID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock("+reconciliationUploadLockKey+")", uploadID); err != nil {
		return err
	}
	var rowID int64
	var validation sql.NullString
	var existingMatched, existingUnmatched int
	err = tx.QueryRowContext(ctx, `
		SELECT id, result_validation, matched_transactions, unmatched_transactions
		FROM blnk.reconciliations
		WHERE reconciliation_id = $1 AND upload_id = $2 AND strategy = 'one_to_one' AND is_dry_run = false
		FOR UPDATE`, id, uploadID).Scan(&rowID, &validation, &existingMatched, &existingUnmatched)
	if err != nil {
		return err
	}
	if validation.Valid && validation.String == "valid" {
		if existingMatched != matched || existingUnmatched != unmatched {
			return apierror.NewAPIError(apierror.ErrReconResultsInconsistent, "Finalized counters cannot change", nil)
		}
		return tx.Commit()
	}
	state, err := validateReconciliationResults(ctx, tx, id, uploadID, int64(matched), int64(unmatched))
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE blnk.reconciliations
		SET status = 'completed', completed_at = NOW(), matched_transactions = $2,
		    unmatched_transactions = $3, result_validation = $4
		WHERE id = $1`, rowID, matched, unmatched, state); err != nil {
		return err
	}
	return tx.Commit()
}

func validateReconciliationResults(ctx context.Context, tx *sql.Tx, id, uploadID string, matched, unmatched int64) (string, error) {
	var savedMatches, savedUnmatched, distinctLedger, joined, distinctJoined, uploaded int64
	err := tx.QueryRowContext(ctx, `
		WITH classified AS (
			SELECT external_transaction_id AS external_id, internal_transaction_id AS ledger_id, true AS is_match FROM blnk.matches WHERE reconciliation_id = $1
			UNION ALL
			SELECT external_transaction_id, NULL, false FROM blnk.unmatched WHERE reconciliation_id = $1
		)
		SELECT count(*) FILTER (WHERE is_match), count(*) FILTER (WHERE NOT is_match),
		       count(DISTINCT c.ledger_id), count(e.id), count(DISTINCT e.id),
		       (SELECT count(*) FROM blnk.external_transactions WHERE upload_id = $2)
		FROM classified c
		LEFT JOIN blnk.external_transactions e ON e.id = c.external_id AND e.upload_id = $2`, id, uploadID).
		Scan(&savedMatches, &savedUnmatched, &distinctLedger, &joined, &distinctJoined, &uploaded)
	if err != nil {
		return "", err
	}
	if savedMatches != matched || savedUnmatched != unmatched || distinctLedger != matched || joined != matched+unmatched || distinctJoined != joined || uploaded != joined {
		return "inconsistent", nil
	}
	if uploaded == 0 {
		return "empty", nil
	}
	return "valid", nil
}
