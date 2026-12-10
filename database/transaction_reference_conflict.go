package database

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"

	"github.com/blnkfinance/blnk/model"
)

const queuedReferenceConflictColumns = `transaction_id, parent_transaction, source, reference,
	amount, precise_amount::text, precision, currency, destination, description, status,
	created_at, meta_data, scheduled_for, hash, effective_date`

const queuedReferenceConflictInsertAttempts = 3

// RecordQueuedReferenceConflictRejection resolves an occupied execution reference
// without reusing an unrelated transaction as the queued original's result. The
// caller supplies a REJECTED copy of a QUEUED or SCHEDULED original with its execution reference. Only
// this exceptional path uses an alternate reference; normal execution remains
// protected by its canonical reference's unique index.
//
// The original row lock serializes conflict rejecters even after a Redis lease
// expires. The occupied, immutable execution reference prevents ordinary posting
// from succeeding while this method records a terminal child. The bool reports
// whether a child was inserted, so callers can avoid repeating post hooks.
func (d Datasource) RecordQueuedReferenceConflictRejection(ctx context.Context, rejection *model.Transaction) (*model.Transaction, bool, error) {
	if rejection == nil || rejection.Status != "REJECTED" || rejection.ParentTransaction == "" || rejection.PreciseAmount == nil {
		return nil, false, fmt.Errorf("queued reference conflict requires a rejected execution copy")
	}
	tx, err := d.Conn.BeginTx(ctx, nil)
	if err != nil {
		return nil, false, fmt.Errorf("begin queued reference conflict rejection: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	original, err := scanQueuedReferenceConflictTransaction(tx.QueryRowContext(ctx,
		`SELECT `+queuedReferenceConflictColumns+` FROM blnk.transactions
		 WHERE transaction_id = $1 AND status IN ('QUEUED', 'SCHEDULED') FOR UPDATE`, rejection.ParentTransaction))
	if err != nil {
		return nil, false, fmt.Errorf("load queued original for reference conflict: %w", err)
	}
	if (original.Status != "QUEUED" && original.Status != "SCHEDULED") || original.TransactionID != rejection.ParentTransaction || rejection.Reference != original.Reference+"_q" || !sameQueuedReferenceConflictMovement(rejection, original) {
		return nil, false, fmt.Errorf("reference conflict rejection does not match queued original %s", original.TransactionID)
	}

	var occupantParent sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT parent_transaction FROM blnk.transactions WHERE reference = $1`, rejection.Reference).Scan(&occupantParent)
	if err != nil {
		return nil, false, fmt.Errorf("load occupied queued execution reference: %w", err)
	}
	if occupantParent.String == original.TransactionID {
		return nil, false, fmt.Errorf("queued execution reference belongs to original %s, not an unrelated transaction", original.TransactionID)
	}

	// An earlier attempt may have chosen any free rejection reference. Other
	// payments can share a parent, so match the original movement as well.
	rows, err := tx.QueryContext(ctx, `SELECT `+queuedReferenceConflictColumns+` FROM blnk.transactions
		WHERE parent_transaction = $1
		  AND source = $2 AND destination = $3 AND currency = $4
		  AND precision = $5 AND precise_amount = $6
		  AND status = 'REJECTED' AND reference LIKE 'queued\_rejection\_%' ESCAPE '\'
		ORDER BY created_at, transaction_id LIMIT 2`, original.TransactionID, original.Source,
		original.Destination, original.Currency, original.Precision, original.PreciseAmount.String())
	if err != nil {
		return nil, false, fmt.Errorf("load prior queued conflict rejection: %w", err)
	}
	var prior *model.Transaction
	for rows.Next() {
		child, scanErr := scanQueuedReferenceConflictTransaction(rows)
		if scanErr != nil {
			_ = rows.Close()
			return nil, false, fmt.Errorf("read prior queued conflict rejection: %w", scanErr)
		}
		if prior != nil || child.Status != "REJECTED" || child.ParentTransaction != original.TransactionID || child.Reference == "" || child.Reference == rejection.Reference || !sameQueuedReferenceConflictMovement(child, original) {
			_ = rows.Close()
			return nil, false, fmt.Errorf("existing child does not match queued conflict rejection for %s", original.TransactionID)
		}
		prior = child
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, false, fmt.Errorf("read prior queued conflict rejection: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, false, fmt.Errorf("close prior queued conflict rejection: %w", err)
	}
	if prior != nil {
		if err := tx.Commit(); err != nil {
			return nil, false, fmt.Errorf("finish prior queued conflict rejection lookup: %w", err)
		}
		return prior, false, nil
	}

	stored := rejection.Clone()
	// Materialize both numeric columns from the validated precise amount.
	model.ApplyPrecision(stored)
	if !sameQueuedReferenceConflictMovement(stored, original) {
		return nil, false, fmt.Errorf("reference conflict rejection amount changed during normalization")
	}
	amount, preciseAmount, err := persistNumericColumns(stored)
	if err != nil {
		return nil, false, err
	}
	metadata, err := json.Marshal(stored.MetaData)
	if err != nil {
		return nil, false, fmt.Errorf("encode queued conflict rejection metadata: %w", err)
	}
	for attempt := 0; attempt < queuedReferenceConflictInsertAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		stored.TransactionID = model.GenerateUUIDWithSuffix("txn")
		stored.Reference = model.GenerateUUIDWithSuffix("queued_rejection")
		stored.Hash = stored.HashTxn()
		result, err := tx.ExecContext(ctx, `INSERT INTO blnk.transactions
			(transaction_id, parent_transaction, source, reference, amount, precise_amount, precision, currency, destination, description, status, created_at, meta_data, scheduled_for, hash, effective_date)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
			ON CONFLICT DO NOTHING`, stored.TransactionID, stored.ParentTransaction, stored.Source,
			stored.Reference, amount, preciseAmount, stored.Precision, stored.Currency, stored.Destination,
			stored.Description, stored.Status, stored.CreatedAt.UTC(), metadata, stored.ScheduledFor.UTC(), stored.Hash, utcOrNil(stored.EffectiveDate))
		if err != nil {
			return nil, false, fmt.Errorf("insert queued conflict rejection: %w", err)
		}
		inserted, err := result.RowsAffected()
		if err != nil {
			return nil, false, fmt.Errorf("confirm queued conflict rejection: %w", err)
		}
		if inserted == 0 {
			continue
		}
		if inserted != 1 {
			return nil, false, fmt.Errorf("queued conflict rejection inserted %d rows", inserted)
		}
		if err := tx.Commit(); err != nil {
			return nil, false, fmt.Errorf("commit queued conflict rejection: %w", err)
		}
		return stored, true, nil
	}
	return nil, false, fmt.Errorf("could not allocate an unused queued conflict rejection reference")
}

func sameQueuedReferenceConflictMovement(transaction, original *model.Transaction) bool {
	return transaction.Source == original.Source && transaction.Destination == original.Destination &&
		transaction.Currency == original.Currency && transaction.Precision == original.Precision &&
		transaction.PreciseAmount != nil && original.PreciseAmount != nil && transaction.PreciseAmount.Cmp(original.PreciseAmount) == 0
}

func scanQueuedReferenceConflictTransaction(row interface{ Scan(...interface{}) error }) (*model.Transaction, error) {
	transaction := &model.Transaction{}
	var parent sql.NullString
	var scheduled sql.NullTime
	var precise string
	var metadata []byte
	if err := row.Scan(&transaction.TransactionID, &parent, &transaction.Source, &transaction.Reference,
		&transaction.Amount, &precise, &transaction.Precision, &transaction.Currency, &transaction.Destination,
		&transaction.Description, &transaction.Status, &transaction.CreatedAt, &metadata, &scheduled,
		&transaction.Hash, &transaction.EffectiveDate); err != nil {
		return nil, err
	}
	transaction.ParentTransaction = parent.String
	transaction.ScheduledFor = scheduled.Time
	var err error
	transaction.PreciseAmount, err = parseBigInt(precise)
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(metadata, &transaction.MetaData); err != nil {
		return nil, err
	}
	return transaction, nil
}
