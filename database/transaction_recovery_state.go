package database

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/blnkfinance/blnk/model"
)

// GetPendingAtomicBatchTransaction returns one accepted queued original that
// has not landed. This lookup is authoritative: cached parent pages may miss
// newly queued items, and split originals identify their batch in metadata.
// Callers serialize selection and rejection with the atomic batch lock.
func (d Datasource) GetPendingAtomicBatchTransaction(ctx context.Context, batchID string) (*model.Transaction, error) {
	var transactionID string
	err := d.Conn.QueryRowContext(ctx, `
		SELECT t.transaction_id FROM blnk.transactions t
		WHERE t.status = 'QUEUED'
		AND (t.parent_transaction = $1 OR t.meta_data->>'QUEUED_PARENT_TRANSACTION' = $1)
		AND NOT EXISTS (
			SELECT 1 FROM blnk.transactions child
			WHERE child.parent_transaction = t.transaction_id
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
// group. Queued execution children carry their queued original as the parent,
// while synchronous/legacy children may point directly at the group.
func (d Datasource) BatchHasRejectedTransaction(ctx context.Context, batchID string) (bool, error) {
	var rejected bool
	err := d.Conn.QueryRowContext(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM blnk.transactions t
			WHERE t.status = 'REJECTED'
			AND (
				t.parent_transaction = $1
				OR t.meta_data->>'QUEUED_PARENT_TRANSACTION' = $1
				OR EXISTS (
					SELECT 1 FROM blnk.transactions original
					WHERE original.transaction_id = t.parent_transaction
					AND original.parent_transaction = $1
				)
			)
		)
	`, batchID).Scan(&rejected)
	if err != nil {
		return false, fmt.Errorf("failed to check rejected transactions for atomic batch %s: %w", batchID, err)
	}
	return rejected, nil
}
