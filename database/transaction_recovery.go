/*
Copyright 2024 Blnk Finance Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package database

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"github.com/blnkfinance/blnk/internal/apierror"
	"github.com/blnkfinance/blnk/model"
	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// UpdateQueuedRecoveryMetadata updates just the scanned queued original.
// A parent link can group independent payments with separate retry budgets.
func (d Datasource) UpdateQueuedRecoveryMetadata(ctx context.Context, id string, patch map[string]interface{}) error {
	_, err := d.Conn.ExecContext(ctx, `
		UPDATE blnk.transactions
		SET meta_data = (CASE WHEN jsonb_typeof(meta_data) = 'object' THEN meta_data ELSE '{}'::jsonb END)
			|| jsonb_build_object('recovery_attempts', $2::int, 'recovery_status', $3::text, 'recovery_last_attempt', $4::text)
		WHERE transaction_id = $1 AND status IN ('QUEUED', 'SCHEDULED')
	`, id, patch["recovery_attempts"], patch["recovery_status"], patch["recovery_last_attempt"])
	return err
}

// inflightTimerGrace is how long past its due time a hold is left to the queue's own expiry or
// auto-commit task before recovery settles it.
const inflightTimerGrace = 2 * time.Minute

const stuckTransactionColumns = `t.transaction_id, t.parent_transaction, t.source, t.reference, t.amount, COALESCE(t.precise_amount::text, '0') AS precise_amount, t.precision, t.currency, t.destination, t.description, t.status, t.created_at, t.meta_data, t.scheduled_for, t.hash, t.effective_date, COALESCE(t.inflight_expiry_date, '0001-01-01') AS inflight_expiry_date, COALESCE(t.inflight_commit_date, '0001-01-01') AS inflight_commit_date`

// stuckSince is the time a stuck transaction has been due since: when it was accepted, or when
// its schedule or the first of its hold timers ran out. GetStuckQueuedTransactions pages by it.
func stuckSince(txn *model.Transaction) time.Time {
	switch {
	case txn.Status == "SCHEDULED":
		return txn.ScheduledFor
	case txn.Status != "INFLIGHT":
		return txn.CreatedAt
	case txn.InflightCommitDate.IsZero() || (!txn.InflightExpiryDate.IsZero() && txn.InflightExpiryDate.Before(txn.InflightCommitDate)):
		return txn.InflightExpiryDate
	default:
		return txn.InflightCommitDate
	}
}

func (d Datasource) GetStuckQueuedTransactions(ctx context.Context, threshold time.Duration, after *model.Transaction, batchSize int) ([]*model.Transaction, error) {
	ctx, span := otel.Tracer("transaction.database").Start(ctx, "GetStuckQueuedTransactions")
	defer span.End()

	now := time.Now().UTC()
	var afterTime time.Time
	var afterID string
	if after != nil {
		afterTime, afterID = stuckSince(after).UTC(), after.TransactionID
	}

	// Leave the parent in this set until a terminal child exists. Metadata
	// flags must not hide a QUEUED row with no lineage: recovery has to retry
	// a failed REJECTED write, and operators can still find it here or via
	// POST /transactions/recover.
	//
	// A hold keeps its INFLIGHT row, so it is open while no VOID child exists
	// and its APPLIED children (see GetTotalCommittedTransactions) leave a
	// remainder.
	rows, err := d.Conn.QueryContext(ctx, `
		(SELECT `+stuckTransactionColumns+`, t.created_at AS stuck_since
		FROM blnk.transactions t
		WHERE t.status = 'QUEUED'
		  AND t.created_at < $1
		  AND (t.created_at, t.transaction_id) > ($3, $4)
		  AND NOT EXISTS (
		      SELECT 1 FROM blnk.transactions child
		      WHERE child.parent_transaction = t.transaction_id
		  )
		ORDER BY t.created_at, t.transaction_id
		LIMIT $5)
		UNION ALL
		(SELECT `+stuckTransactionColumns+`, t.scheduled_for
		FROM blnk.transactions t
		WHERE t.status = 'SCHEDULED'
		  AND t.scheduled_for < $1
		  AND (t.scheduled_for, t.transaction_id) > ($3, $4)
		  AND NOT EXISTS (
		      SELECT 1 FROM blnk.transactions child
		      WHERE child.parent_transaction = t.transaction_id
		  )
		ORDER BY t.scheduled_for, t.transaction_id
		LIMIT $5)
		UNION ALL
		(SELECT `+stuckTransactionColumns+`, LEAST(t.inflight_expiry_date, t.inflight_commit_date)
		FROM blnk.transactions t
		WHERE t.status = 'INFLIGHT'
		  AND LEAST(t.inflight_expiry_date, t.inflight_commit_date) < $2
		  AND (LEAST(t.inflight_expiry_date, t.inflight_commit_date), t.transaction_id) > ($3, $4)
		  AND NOT EXISTS (
		      SELECT 1 FROM blnk.transactions child
		      WHERE child.parent_transaction = t.transaction_id AND child.status = 'VOID'
		  )
		  AND t.precise_amount > COALESCE((
		      SELECT SUM(child.precise_amount) FROM blnk.transactions child
		      WHERE child.parent_transaction = t.transaction_id AND child.status = 'APPLIED'
		        AND child.source = t.source AND child.destination = t.destination
		        AND child.currency = t.currency AND child.precision = t.precision
		  ), 0)
		ORDER BY LEAST(t.inflight_expiry_date, t.inflight_commit_date), t.transaction_id
		LIMIT $5)
		ORDER BY stuck_since, transaction_id
		LIMIT $5
	`, now.Add(-threshold), now.Add(-inflightTimerGrace), afterTime, afterID, batchSize)
	if err != nil {
		span.RecordError(err)
		return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to retrieve stuck queued transactions", err)
	}
	defer func() {
		if err := rows.Close(); err != nil {
			logrus.Errorf("Error closing rows: %v", err)
		}
	}()

	var transactions []*model.Transaction
	for rows.Next() {
		txn := &model.Transaction{}
		var metaDataJSON []byte
		var preciseAmountStr string
		var parentTransaction sql.NullString
		var scheduledFor sql.NullTime
		var since time.Time
		err = rows.Scan(
			&txn.TransactionID, &parentTransaction, &txn.Source, &txn.Reference,
			&txn.Amount, &preciseAmountStr, &txn.Precision,
			&txn.Currency, &txn.Destination, &txn.Description, &txn.Status,
			&txn.CreatedAt, &metaDataJSON, &scheduledFor, &txn.Hash, &txn.EffectiveDate,
			&txn.InflightExpiryDate, &txn.InflightCommitDate, &since,
		)
		if err != nil {
			span.RecordError(err)
			return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to scan stuck queued transaction", err)
		}
		txn.ParentTransaction = nullableString(parentTransaction)
		txn.ScheduledFor = nullableTime(scheduledFor)

		// A single row with malformed metadata (e.g. a legacy array-shaped
		// meta_data) must not abort the whole recovery sweep; skip it and keep
		// recovering the rest.
		if err = json.Unmarshal(metaDataJSON, &txn.MetaData); err != nil {
			logrus.Warnf("skipping stuck transaction %s: unparseable metadata: %v", txn.TransactionID, err)
			continue
		}

		txn.PreciseAmount, err = parseBigInt(preciseAmountStr)
		if err != nil {
			span.RecordError(err)
			return nil, fmt.Errorf("failed to parse precise_amount: %w", err)
		}

		model.ApplyPrecision(txn)

		transactions = append(transactions, txn)
	}

	if err = rows.Err(); err != nil {
		span.RecordError(err)
		return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Error iterating stuck queued transactions", err)
	}

	span.AddEvent("Stuck queued transactions retrieved", trace.WithAttributes(
		attribute.Int("transaction.count", len(transactions)),
	))
	return transactions, nil
}

// GetQueuedTransactionsForCoalescing retrieves QUEUED transactions for the exact same pair that
// are ready to be coalesced because they do not yet have a child transaction.
