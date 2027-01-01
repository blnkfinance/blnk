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
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/blnkfinance/blnk/internal/apierror"
	"github.com/blnkfinance/blnk/model"
	"github.com/lib/pq"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// maxLineageOutboxesPerInsert keeps one INSERT under the 65,535 parameters
// Postgres accepts.
const maxLineageOutboxesPerInsert = 1000

// utcOrNil normalizes an optional timestamp to UTC so the naive value stored
// in timestamp-without-time-zone columns is timezone-independent.
func utcOrNil(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	u := t.UTC()
	return &u
}

// timeOrNil stores an unset timestamp as NULL and any other as utcOrNil does.
func timeOrNil(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return utcOrNil(&t)
}

// persistNumericColumns is the amount pair written to numeric columns.
// Every status requires both fields; RejectTransaction materializes them via
// ApplyPrecision before persist. Missing values must fail, not be coerced.
func persistNumericColumns(txn *model.Transaction) (amount string, preciseAmount string, err error) {
	if txn == nil {
		return "", "", fmt.Errorf("transaction is required")
	}
	if txn.AmountString == "" {
		return "", "", fmt.Errorf("amount is required")
	}
	if txn.PreciseAmount == nil {
		return "", "", fmt.Errorf("precise_amount is required")
	}
	return txn.AmountString, txn.PreciseAmount.String(), nil
}

func (d Datasource) RecordTransaction(ctx context.Context, txn *model.Transaction) (*model.Transaction, error) {
	// Start a new tracing span for the database operation
	ctx, span := otel.Tracer("transaction.database").Start(ctx, "PersistTransaction")
	defer span.End()

	// Marshal transaction metadata into JSON format
	metaDataJSON, err := json.Marshal(txn.MetaData)
	if err != nil {
		span.RecordError(err) // Record the error in the tracing span
		return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to marshal metadata", err)
	}

	amount, preciseAmount, err := persistNumericColumns(txn)
	if err != nil {
		span.RecordError(err)
		return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to record transaction", err)
	}

	// Execute the SQL insert statement to record the transaction
	_, err = d.Conn.ExecContext(ctx,
		`INSERT INTO blnk.transactions(transaction_id, parent_transaction, source, reference, amount, precise_amount, precision, currency, destination, description, status, created_at, meta_data, scheduled_for, hash, effective_date, inflight_expiry_date, inflight_commit_date)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18)`,
		txn.TransactionID, txn.ParentTransaction, txn.Source, txn.Reference, amount, preciseAmount, txn.Precision, txn.Currency, txn.Destination, txn.Description, txn.Status, txn.CreatedAt.UTC(), metaDataJSON, txn.ScheduledFor.UTC(), txn.Hash, utcOrNil(txn.EffectiveDate), timeOrNil(txn.InflightExpiryDate), timeOrNil(txn.InflightCommitDate),
	)
	// Handle errors that may occur during the execution of the query
	if err != nil {
		span.RecordError(err)
		if pqErr, ok := err.(*pq.Error); ok && pqErr.Code.Name() == "unique_violation" && strings.Contains(pqErr.Constraint, "reference") {
			return nil, apierror.NewAPIError(apierror.ErrTxnDuplicateReference, fmt.Sprintf("reference %s has already been used", txn.Reference), err)
		}
		return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to record transaction", err)
	}

	// Log the successful transaction recording as an event in the tracing span
	span.AddEvent("Transaction recorded", trace.WithAttributes(
		attribute.String("transaction.id", txn.TransactionID),
		attribute.String("transaction.reference", txn.Reference),
	))

	return txn, nil
}

// recordTransactionInTx inserts a transaction record within an existing database transaction.
// This is a helper function used by RecordPosting for atomic operations.
func recordTransactionInTx(ctx context.Context, tx *sql.Tx, txn *model.Transaction) error {
	ctx, span := otel.Tracer("transaction.database").Start(ctx, "recordTransactionInTx")
	defer span.End()

	metaDataJSON, err := json.Marshal(txn.MetaData)
	if err != nil {
		span.RecordError(err)
		return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to marshal metadata", err)
	}

	amount, preciseAmount, err := persistNumericColumns(txn)
	if err != nil {
		span.RecordError(err)
		return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to record transaction", err)
	}

	_, err = tx.ExecContext(ctx,
		`INSERT INTO blnk.transactions(transaction_id, parent_transaction, source, reference, amount, precise_amount, precision, currency, destination, description, status, created_at, meta_data, scheduled_for, hash, effective_date, inflight_expiry_date, inflight_commit_date)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18)`,
		txn.TransactionID, txn.ParentTransaction, txn.Source, txn.Reference, amount, preciseAmount, txn.Precision, txn.Currency, txn.Destination, txn.Description, txn.Status, txn.CreatedAt.UTC(), metaDataJSON, txn.ScheduledFor.UTC(), txn.Hash, utcOrNil(txn.EffectiveDate), timeOrNil(txn.InflightExpiryDate), timeOrNil(txn.InflightCommitDate),
	)
	if err != nil {
		span.RecordError(err)
		// A reused reference keeps the same ErrTxnDuplicateReference that
		// RecordTransaction returns for one row: single-leg postings come
		// through here, and the race recovery only recognises that code.
		var pqErr *pq.Error
		if errors.As(err, &pqErr) && pqErr.Code.Name() == "unique_violation" && strings.Contains(pqErr.Constraint, "reference") {
			return apierror.NewAPIError(apierror.ErrTxnDuplicateReference, fmt.Sprintf("reference %s has already been used", txn.Reference), err)
		}
		return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to record transaction", err)
	}

	span.AddEvent("Transaction recorded in transaction", trace.WithAttributes(
		attribute.String("transaction.id", txn.TransactionID),
	))

	return nil
}

// transactionCopyError maps a COPY failure to an API error. A COPY error can
// arrive while streaming rows or flushing the batch; a reused reference keeps
// the same ErrTxnDuplicateReference that RecordTransaction returns for one row.
func transactionCopyError(message string, err error) error {
	var pqErr *pq.Error
	if errors.As(err, &pqErr) && pqErr.Code == "23505" && strings.Contains(pqErr.Constraint, "reference") {
		return apierror.NewAPIError(apierror.ErrTxnDuplicateReference, "a transaction reference has already been used", err)
	}
	return apierror.NewAPIError(apierror.ErrInternalServer, message, err)
}

// recordTransactionsInTx inserts multiple transaction records within an existing database
// transaction using PostgreSQL's COPY protocol to reduce SQL parsing and roundtrips.
func recordTransactionsInTx(ctx context.Context, tx *sql.Tx, txns []*model.Transaction) error {
	ctx, span := otel.Tracer("transaction.database").Start(ctx, "recordTransactionsInTx")
	defer span.End()

	if len(txns) == 0 {
		return nil
	}

	stmt, err := tx.PrepareContext(ctx, pq.CopyInSchema(
		"blnk",
		"transactions",
		"transaction_id",
		"parent_transaction",
		"source",
		"reference",
		"amount",
		"precise_amount",
		"precision",
		"currency",
		"destination",
		"description",
		"status",
		"created_at",
		"meta_data",
		"scheduled_for",
		"hash",
		"effective_date",
		"inflight_expiry_date",
		"inflight_commit_date",
	))
	if err != nil {
		span.RecordError(err)
		return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to prepare transaction copy", err)
	}

	defer func() {
		_ = stmt.Close()
	}()

	for _, txn := range txns {
		metaDataJSON, err := json.Marshal(txn.MetaData)
		if err != nil {
			span.RecordError(err)
			return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to marshal metadata", err)
		}

		amount, preciseAmount, err := persistNumericColumns(txn)
		if err != nil {
			span.RecordError(err)
			return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to stream transaction copy row", err)
		}

		if _, err := stmt.ExecContext(ctx,
			txn.TransactionID,
			txn.ParentTransaction,
			txn.Source,
			txn.Reference,
			amount,
			preciseAmount,
			txn.Precision,
			txn.Currency,
			txn.Destination,
			txn.Description,
			txn.Status,
			txn.CreatedAt.UTC(),
			string(metaDataJSON),
			txn.ScheduledFor.UTC(),
			txn.Hash,
			utcOrNil(txn.EffectiveDate),
			timeOrNil(txn.InflightExpiryDate),
			timeOrNil(txn.InflightCommitDate),
		); err != nil {
			span.RecordError(err)
			return transactionCopyError("Failed to stream transaction copy row", err)
		}
	}

	if _, err := stmt.ExecContext(ctx); err != nil {
		span.RecordError(err)
		return transactionCopyError("Failed to flush transaction copy", err)
	}

	if err := stmt.Close(); err != nil {
		span.RecordError(err)
		return transactionCopyError("Failed to finalize transaction copy", err)
	}

	span.AddEvent("Transactions recorded in transaction", trace.WithAttributes(
		attribute.Int("transaction.count", len(txns)),
	))

	return nil
}

// RecordPosting inserts the created balances, updates the changed balances,
// records the transactions and queues their lineage work in one database
// transaction. A created balance is inserted as given and may also be listed
// in balances with what the posting did to it. Balances are updated in the
// order given, so callers sort them to keep row locks in one global order.
func (d Datasource) RecordPosting(ctx context.Context, txns []*model.Transaction, created, balances []*model.Balance, outboxes []*model.LineageOutbox) error {
	ctx, span := otel.Tracer("transaction.database").Start(ctx, "RecordPosting", trace.WithAttributes(
		attribute.Int("transaction.count", len(txns)),
		attribute.Int("balance.count", len(balances)),
		attribute.Int("outbox.count", len(outboxes)),
	))
	defer span.End()

	if err := d.recordPosting(ctx, txns, created, balances, outboxes); err != nil {
		span.RecordError(err)
		return err
	}
	return nil
}

func (d Datasource) recordPosting(ctx context.Context, txns []*model.Transaction, created, balances []*model.Balance, outboxes []*model.LineageOutbox) error {
	tx, err := d.Conn.BeginTx(ctx, nil)
	if err != nil {
		return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to begin transaction", err)
	}
	defer func() { _ = tx.Rollback() }()

	// A hold is locked before any balance in every settlement, so two of them
	// cannot deadlock.
	for _, txn := range txns {
		if txn.SettlesHold {
			if err := lockHoldForSettlement(ctx, tx, txn); err != nil {
				return err
			}
		}
	}
	for _, balance := range created {
		if err := insertBalance(ctx, tx, balance); err != nil {
			return err
		}
	}
	if err := updateBalanceSet(ctx, tx, balances); err != nil {
		return err
	}
	// COPY takes three round trips, so one row is inserted instead.
	if len(txns) == 1 {
		err = recordTransactionInTx(ctx, tx, txns[0])
	} else {
		err = recordTransactionsInTx(ctx, tx, txns)
	}
	if err != nil {
		return err
	}
	for chunk := range slices.Chunk(outboxes, maxLineageOutboxesPerInsert) {
		if err := insertLineageOutboxesInTx(ctx, tx, chunk); err != nil {
			return fmt.Errorf("failed to insert lineage outboxes: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		// The commit may have landed and only its reply been lost.
		recorded, checkErr := d.postingRecorded(ctx, txns[0])
		switch {
		case checkErr != nil:
			return fmt.Errorf("%w: %w", ErrPostingOutcomeUnknown, errors.Join(err, checkErr))
		case !recorded:
			return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to commit transaction", err)
		}
	}
	return nil
}

// ErrPostingOutcomeUnknown means the database stopped answering during the
// commit, so the posting may or may not be recorded. The caller must not
// reverse it or report it as refused; sending the same references again is
// safe, because each of them can be recorded only once.
var ErrPostingOutcomeUnknown = errors.New("the outcome of the commit is unknown")

const (
	postingOutcomeTimeout = 10 * time.Second
	postingOutcomeRetry   = 200 * time.Millisecond
)

// postingRecorded finds out whether a posting whose commit failed was recorded.
// It outlives the caller's context, and retries until the database answers.
func (d Datasource) postingRecorded(ctx context.Context, txn *model.Transaction) (bool, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), postingOutcomeTimeout)
	defer cancel()
	for {
		recorded, err := d.checkPostingRecorded(ctx, txn)
		if err == nil {
			return recorded, nil
		}
		select {
		case <-ctx.Done():
			return false, err
		case <-time.After(postingOutcomeRetry):
		}
	}
}

// checkPostingRecorded first inserts the transaction again and rolls that back.
// While the original commit is still running on the server, the unique index
// makes this insert wait for it, so the read that follows sees its outcome.
func (d Datasource) checkPostingRecorded(ctx context.Context, txn *model.Transaction) (recorded bool, err error) {
	tx, err := d.Conn.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	insertErr := recordTransactionInTx(ctx, tx, txn)
	_ = tx.Rollback()
	if insertErr != nil && !isConstraintViolation(insertErr) {
		return false, insertErr
	}
	err = d.Conn.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM blnk.transactions WHERE transaction_id = $1)", txn.TransactionID).Scan(&recorded)
	return recorded, err
}

func isConstraintViolation(err error) bool {
	var apiErr apierror.APIError
	if errors.As(err, &apiErr) {
		if cause, ok := apiErr.Details.(error); ok {
			err = cause
		}
	}
	var pqErr *pq.Error
	return errors.As(err, &pqErr) && pqErr.Code.Class() == "23"
}

// GetTransaction retrieves a transaction by its ID from the database.
// It logs the transaction retrieval using OpenTelemetry tracing.
// Parameters:
// - ctx: Context for managing the request and tracing.
// - id: The unique transaction ID.
// Returns:
// - The retrieved transaction if successful, or an error if retrieval fails.
