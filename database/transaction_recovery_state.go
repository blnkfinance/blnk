package database

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/blnkfinance/blnk/model"
)

// GetPendingAtomicBatchTransaction returns a queued or scheduled original
// without a terminal execution. Split originals carry their batch in metadata.
func (d Datasource) GetPendingAtomicBatchTransaction(ctx context.Context, batchID string) (*model.Transaction, error) {
	var transactionID string
	err := d.Conn.QueryRowContext(ctx, `
		SELECT t.transaction_id FROM blnk.transactions t
		WHERE t.status IN ('QUEUED', 'SCHEDULED')
		AND (t.parent_transaction = $1 OR t.meta_data->>'QUEUED_PARENT_TRANSACTION' = $1)
		AND NOT EXISTS (
			SELECT 1 FROM blnk.transactions child
			WHERE child.parent_transaction = t.transaction_id
			AND child.reference = t.reference || '_q'
			AND child.source = t.source AND child.destination = t.destination
			AND child.currency = t.currency AND child.precision = t.precision
			AND child.precise_amount = t.precise_amount
			AND child.status IN ('APPLIED', 'INFLIGHT', 'VOID', 'REJECTED')
		)
		ORDER BY t.created_at, t.transaction_id
		LIMIT 1
	`, batchID).Scan(&transactionID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to find pending transaction for atomic batch %s: %w", batchID, err)
	}
	return d.GetTransaction(ctx, transactionID)
}

// BatchHasRejectedTransaction reads durable failure evidence for an atomic
// group. Every REJECTED row of a queued atomic item carries the batch in
// QUEUED_PARENT_TRANSACTION: RejectTransaction requires it, and
// persistQueuedAtomicBatchFailure sets it. Synchronous/legacy children may
// point directly at the group instead.
//
// Workers call this for every queued atomic item, so each branch is its own
// indexed probe (idx_txn_rejected_queued_parent and idx_txn_rejected_parent)
// rather than a scan of every REJECTED row.
func (d Datasource) BatchHasRejectedTransaction(ctx context.Context, batchID string) (bool, error) {
	var rejected bool
	err := d.Conn.QueryRowContext(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM blnk.transactions
			WHERE status = 'REJECTED'
			AND meta_data->>'QUEUED_PARENT_TRANSACTION' = $1
		) OR EXISTS (
			SELECT 1 FROM blnk.transactions
			WHERE status = 'REJECTED'
			AND parent_transaction = $1
		)
	`, batchID).Scan(&rejected)
	if err != nil {
		return false, fmt.Errorf("failed to check rejected transactions for atomic batch %s: %w", batchID, err)
	}
	return rejected, nil
}
