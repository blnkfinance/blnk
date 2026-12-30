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
	"github.com/lib/pq"
	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// queuedExecutionRowsSQL identifies terminal executions of the queued row
// aliased as t. Parent links alone can also group independent transactions.
const queuedExecutionRowsSQL = `FROM blnk.transactions child
	WHERE child.parent_transaction = t.transaction_id
	  AND child.status IN ('APPLIED', 'INFLIGHT', 'VOID', 'REJECTED')
	  AND child.source = t.source AND child.destination = t.destination
	  AND child.currency = t.currency AND child.precision = t.precision
	  AND child.precise_amount = t.precise_amount
	  AND (child.reference = t.reference || '_q' OR
	       (child.status = 'REJECTED' AND child.reference LIKE 'queued\_rejection\_%' ESCAPE '\'))`

const queuedExecutionExistsSQL = `EXISTS (
	SELECT 1 ` + queuedExecutionRowsSQL + `
)`

// QueuedTransactionHasChild reports whether a transaction has already been created with the
// given queued transaction as its parent, using the same rule the sibling queries use to skip
// queued transactions whose work is already done.
func (d Datasource) QueuedTransactionHasChild(ctx context.Context, transactionID string) (bool, error) {
	ctx, span := otel.Tracer("transaction.database").Start(ctx, "QueuedTransactionHasChild")
	defer span.End()

	var exists bool
	err := d.Conn.QueryRowContext(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM blnk.transactions t
			WHERE t.transaction_id = $1 AND `+queuedExecutionExistsSQL+`
		)
	`, transactionID).Scan(&exists)
	if err != nil {
		span.RecordError(err)
		return false, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to check queued transaction for an existing child", err)
	}

	return exists, nil
}

// GetQueuedCoalescingState answers, in one round trip, the two questions a queue task asks
// before it builds a coalesced batch: whether its queued original already has an execution
// (applied), and whether any other unapplied queued transaction in the same currency shares
// its source or its destination from its creation time on (hasCandidates). The pair, source
// and destination sibling scopes are all covered by the second question, so when it is false
// no batch can form and the sibling lookups can be skipped.
func (d Datasource) GetQueuedCoalescingState(ctx context.Context, parentID, source, destination, currency string, createdAtOrAfter time.Time) (applied bool, hasCandidates bool, err error) {
	ctx, span := otel.Tracer("transaction.database").Start(ctx, "GetQueuedCoalescingState")
	defer span.End()

	err = d.Conn.QueryRowContext(ctx, `
		SELECT
		    EXISTS (
		        SELECT 1 FROM blnk.transactions t
		        WHERE t.transaction_id = $1 AND `+queuedExecutionExistsSQL+`
		    ),
		    EXISTS (
		        SELECT 1 FROM blnk.transactions t
		        WHERE t.status = 'QUEUED'
		          AND t.source = $2
		          AND t.currency = $4
		          AND t.transaction_id <> $1
		          AND t.created_at >= $5
		          AND NOT `+queuedExecutionExistsSQL+`
		    ) OR EXISTS (
		        SELECT 1 FROM blnk.transactions t
		        WHERE t.status = 'QUEUED'
		          AND t.destination = $3
		          AND t.currency = $4
		          AND t.transaction_id <> $1
		          AND t.created_at >= $5
		          AND NOT `+queuedExecutionExistsSQL+`
		    )
	`, parentID, source, destination, currency, createdAtOrAfter.UTC()).Scan(&applied, &hasCandidates)
	if err != nil {
		span.RecordError(err)
		return false, false, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to check queued transaction coalescing state", err)
	}

	span.SetAttributes(attribute.Bool("queued.applied", applied), attribute.Bool("queued.has_candidates", hasCandidates))
	return applied, hasCandidates, nil
}

// GetAppliedQueuedParents returns which of the given queued transactions already have an
// execution, that is, whose work has already been applied or rejected. A transaction that only
// names one of them as its parent does not count. It returns an empty set for empty input
// without touching the database.
func (d Datasource) GetAppliedQueuedParents(ctx context.Context, parentIDs []string) (map[string]struct{}, error) {
	ctx, span := otel.Tracer("transaction.database").Start(ctx, "GetAppliedQueuedParents")
	defer span.End()

	applied := make(map[string]struct{})
	if len(parentIDs) == 0 {
		return applied, nil
	}

	rows, err := d.Conn.QueryContext(ctx, `
		SELECT t.transaction_id
		FROM blnk.transactions t
		WHERE t.transaction_id = ANY($1) AND `+queuedExecutionExistsSQL+`
	`, pq.Array(parentIDs))
	if err != nil {
		span.RecordError(err)
		return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to check queued transactions for existing children", err)
	}
	defer func() {
		if err := rows.Close(); err != nil {
			logrus.Errorf("Error closing rows: %v", err)
		}
	}()

	for rows.Next() {
		var parent string
		if err := rows.Scan(&parent); err != nil {
			span.RecordError(err)
			return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to scan applied queued transaction", err)
		}
		applied[parent] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		span.RecordError(err)
		return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Error iterating applied queued transactions", err)
	}

	span.SetAttributes(attribute.Int("parents.requested", len(parentIDs)), attribute.Int("parents.applied", len(applied)))
	return applied, nil
}

func (d Datasource) GetQueuedTransactionsForCoalescing(ctx context.Context, source, destination, currency, excludeTransactionID string, createdAtOrAfter time.Time, limit int) ([]*model.Transaction, error) {
	ctx, span := otel.Tracer("transaction.database").Start(ctx, "GetQueuedTransactionsForCoalescing")
	defer span.End()

	rows, err := d.Conn.QueryContext(ctx, `
		SELECT transaction_id, parent_transaction, source, reference, amount, precise_amount, precision, currency, destination, description, status, created_at, meta_data, scheduled_for, hash, effective_date, COALESCE(inflight_expiry_date, '0001-01-01'), COALESCE(inflight_commit_date, '0001-01-01')
		FROM blnk.transactions t
		WHERE t.status = 'QUEUED'
		  AND t.source = $1
		  AND t.destination = $2
		  AND t.currency = $3
		  AND t.transaction_id <> $4
		  AND t.created_at >= $5
		  AND NOT `+queuedExecutionExistsSQL+`
		ORDER BY t.created_at ASC
		LIMIT $6
	`, source, destination, currency, excludeTransactionID, createdAtOrAfter.UTC(), limit)
	if err != nil {
		span.RecordError(err)
		return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to retrieve queued transactions for coalescing", err)
	}
	transactions, err := scanQueuedTransactions(rows)
	if err != nil {
		span.RecordError(err)
		return nil, err
	}

	span.AddEvent("Queued transactions for coalescing retrieved", trace.WithAttributes(
		attribute.Int("transaction.count", len(transactions)),
		attribute.String("source.balance_id", source),
		attribute.String("destination.balance_id", destination),
	))

	return transactions, nil
}

func (d Datasource) GetQueuedTransactionsForSourceCoalescing(ctx context.Context, source, currency, excludeTransactionID string, createdAtOrAfter time.Time, limit int) ([]*model.Transaction, error) {
	ctx, span := otel.Tracer("transaction.database").Start(ctx, "GetQueuedTransactionsForSourceCoalescing")
	defer span.End()

	rows, err := d.Conn.QueryContext(ctx, `
		SELECT transaction_id, parent_transaction, source, reference, amount, precise_amount, precision, currency, destination, description, status, created_at, meta_data, scheduled_for, hash, effective_date, COALESCE(inflight_expiry_date, '0001-01-01'), COALESCE(inflight_commit_date, '0001-01-01')
		FROM blnk.transactions t
		WHERE t.status = 'QUEUED'
		  AND t.source = $1
		  AND t.currency = $2
		  AND t.transaction_id <> $3
		  AND t.created_at >= $4
		  AND NOT `+queuedExecutionExistsSQL+`
		ORDER BY t.created_at ASC
		LIMIT $5
	`, source, currency, excludeTransactionID, createdAtOrAfter.UTC(), limit)
	if err != nil {
		span.RecordError(err)
		return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to retrieve source-scoped queued transactions for coalescing", err)
	}

	transactions, err := scanQueuedTransactions(rows)
	if err != nil {
		span.RecordError(err)
		return nil, err
	}

	span.AddEvent("Source-scoped queued transactions for coalescing retrieved", trace.WithAttributes(
		attribute.Int("transaction.count", len(transactions)),
		attribute.String("source.balance_id", source),
	))

	return transactions, nil
}

func (d Datasource) GetQueuedTransactionsForDestinationCoalescing(ctx context.Context, destination, currency, excludeTransactionID string, createdAtOrAfter time.Time, limit int) ([]*model.Transaction, error) {
	ctx, span := otel.Tracer("transaction.database").Start(ctx, "GetQueuedTransactionsForDestinationCoalescing")
	defer span.End()

	rows, err := d.Conn.QueryContext(ctx, `
		SELECT transaction_id, parent_transaction, source, reference, amount, precise_amount, precision, currency, destination, description, status, created_at, meta_data, scheduled_for, hash, effective_date, COALESCE(inflight_expiry_date, '0001-01-01'), COALESCE(inflight_commit_date, '0001-01-01')
		FROM blnk.transactions t
		WHERE t.status = 'QUEUED'
		  AND t.destination = $1
		  AND t.currency = $2
		  AND t.transaction_id <> $3
		  AND t.created_at >= $4
		  AND NOT `+queuedExecutionExistsSQL+`
		ORDER BY t.created_at ASC
		LIMIT $5
	`, destination, currency, excludeTransactionID, createdAtOrAfter.UTC(), limit)
	if err != nil {
		span.RecordError(err)
		return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to retrieve destination-scoped queued transactions for coalescing", err)
	}

	transactions, err := scanQueuedTransactions(rows)
	if err != nil {
		span.RecordError(err)
		return nil, err
	}

	span.AddEvent("Destination-scoped queued transactions for coalescing retrieved", trace.WithAttributes(
		attribute.Int("transaction.count", len(transactions)),
		attribute.String("destination.balance_id", destination),
	))

	return transactions, nil
}

func scanQueuedTransactions(rows *sql.Rows) ([]*model.Transaction, error) {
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
		if err := rows.Scan(
			&txn.TransactionID, &parentTransaction, &txn.Source, &txn.Reference,
			&txn.Amount, &preciseAmountStr, &txn.Precision,
			&txn.Currency, &txn.Destination, &txn.Description, &txn.Status,
			&txn.CreatedAt, &metaDataJSON, &scheduledFor, &txn.Hash, &txn.EffectiveDate,
			&txn.InflightExpiryDate, &txn.InflightCommitDate,
		); err != nil {
			return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to scan queued transaction", err)
		}
		txn.ParentTransaction = nullableString(parentTransaction)
		txn.ScheduledFor = nullableTime(scheduledFor)

		if err := json.Unmarshal(metaDataJSON, &txn.MetaData); err != nil {
			return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to unmarshal metadata", err)
		}

		preciseAmount, err := parseBigInt(preciseAmountStr)
		if err != nil {
			return nil, fmt.Errorf("failed to parse precise_amount: %w", err)
		}
		txn.PreciseAmount = preciseAmount

		model.ApplyPrecision(txn)
		transactions = append(transactions, txn)
	}

	if err := rows.Err(); err != nil {
		return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Error iterating queued transactions", err)
	}

	return transactions, nil
}

func (d Datasource) CountQueuedTransactionsForPairLane(ctx context.Context, source, destination, currency, lane string) (int, error) {
	ctx, span := otel.Tracer("transaction.database").Start(ctx, "CountQueuedTransactionsForPairLane")
	defer span.End()

	var count int
	err := d.Conn.QueryRowContext(ctx, `
		SELECT COUNT(*)
		FROM blnk.transactions t
		WHERE t.status = 'QUEUED'
		  AND t.source = $1
		  AND t.destination = $2
		  AND t.currency = $3
		  AND COALESCE(t.meta_data->>'queue_lane', 'normal') = $4
		  AND NOT `+queuedExecutionExistsSQL+`
	`, source, destination, currency, lane).Scan(&count)
	if err != nil {
		span.RecordError(err)
		return 0, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to count queued transactions for pair lane", err)
	}

	return count, nil
}
