package database

import (
	"context"
	"fmt"

	"github.com/blnkfinance/blnk/model"
)

// GetPendingAtomicBatchTransactions returns the queued and scheduled originals
// of an atomic batch that have no terminal execution, in the order sent. Split
// originals carry their batch in metadata.
func (d Datasource) GetPendingAtomicBatchTransactions(ctx context.Context, batchID string) ([]*model.Transaction, error) {
	rows, err := d.Conn.QueryContext(ctx, `
		SELECT `+stuckTransactionColumns+`
		FROM blnk.transactions t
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
		ORDER BY t.meta_data->'sequence', t.created_at, length(t.reference), t.reference
	`, batchID)
	if err != nil {
		return nil, fmt.Errorf("failed to find pending transactions of atomic batch %s: %w", batchID, err)
	}
	return scanQueuedTransactions(rows)
}

// BatchHasRejectedTransaction reads durable failure evidence for an atomic
// group. Every REJECTED row of a queued atomic item carries the batch in
// QUEUED_PARENT_TRANSACTION, which RejectTransaction requires.
// Synchronous/legacy children may point directly at the group instead.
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
