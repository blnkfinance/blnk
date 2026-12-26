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
	"errors"
	"fmt"
	"math/big"

	"github.com/blnkfinance/blnk/internal/apierror"
	"github.com/blnkfinance/blnk/model"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// commitsHold matches the children that consume a hold's reservation. A parent
// link also groups ordinary payments. Only a movement between the held accounts
// in the same currency can consume the reservation.
const commitsHold = `child.status = 'APPLIED'
		  AND child.source = hold.source AND child.destination = hold.destination
		  AND child.currency = hold.currency AND child.precision = hold.precision`

// lockHoldForSettlement locks the hold that txn commits or voids until tx ends,
// and refuses txn if the hold can no longer cover it. Callers have already
// checked the hold, but only under a Redis lock that can expire or be lost.
//
// An amount that no longer fits is a conflict, not a final answer: the caller
// may have meant "all that remains", which a retry works out again.
func lockHoldForSettlement(ctx context.Context, tx *sql.Tx, txn *model.Transaction) error {
	var locked bool
	err := tx.QueryRowContext(ctx, `
		SELECT TRUE FROM blnk.transactions
		WHERE transaction_id = $1 AND status = 'INFLIGHT'
		FOR UPDATE
	`, txn.ParentTransaction).Scan(&locked)
	if errors.Is(err, sql.ErrNoRows) {
		return errors.New("transaction is not in inflight status")
	}
	if err != nil {
		return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to lock inflight transaction", err)
	}

	// This has to be a second statement. Its snapshot is taken once the lock is
	// held, so it sees what the previous holder of the lock committed.
	var left string
	var voided bool
	err = tx.QueryRowContext(ctx, `
		SELECT hold.precise_amount - COALESCE(SUM(child.precise_amount) FILTER (WHERE `+commitsHold+`), 0),
		       COALESCE(BOOL_OR(child.status = 'VOID'), FALSE)
		FROM blnk.transactions hold
		LEFT JOIN blnk.transactions child ON child.parent_transaction = hold.transaction_id
		WHERE hold.transaction_id = $1
		GROUP BY hold.id
	`, txn.ParentTransaction).Scan(&left, &voided)
	if err != nil {
		return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to get remaining inflight amount", err)
	}
	remaining, ok := new(big.Int).SetString(left, 10)
	if !ok {
		return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to parse remaining inflight amount", nil)
	}

	switch {
	case voided:
		return errors.New("transaction has already been voided")
	case remaining.Sign() <= 0 && txn.Status == "VOID":
		return errors.New("cannot void. Transaction already committed")
	case remaining.Sign() <= 0:
		return errors.New("cannot commit. Transaction already committed")
	case txn.PreciseAmount.Cmp(remaining) > 0:
		return apierror.NewAPIError(apierror.ErrConflict, fmt.Sprintf("Inflight transaction '%s' was partly settled by another request", txn.ParentTransaction), nil)
	}
	return nil
}

func (d Datasource) GetTotalCommittedTransactions(ctx context.Context, parentID string) (*big.Int, error) {
	// Start a new tracing span for the operation
	ctx, span := otel.Tracer("transaction.database").Start(ctx, "GetTotalCommittedTransactions")
	defer span.End()

	query := `
		SELECT SUM(child.precise_amount)
		FROM blnk.transactions hold
		JOIN blnk.transactions child ON child.parent_transaction = hold.transaction_id
		WHERE hold.transaction_id = $1 AND ` + commitsHold + `
		GROUP BY child.parent_transaction
	`

	// Initialize the variable to store the total amount
	var totalAmountStr string

	// Execute the query and scan the result into totalAmount
	err := d.Conn.QueryRowContext(ctx, query, parentID).Scan(&totalAmountStr)
	if err != nil {
		// If no rows are found, return 0 without error
		if errors.Is(err, sql.ErrNoRows) {
			return new(big.Int), nil
		}
		// Record the error in the tracing span and return the error
		span.RecordError(err)
		return big.NewInt(0), apierror.NewAPIError(apierror.ErrInternalServer, "Failed to get total committed transactions", err)
	}

	total, ok := new(big.Int).SetString(totalAmountStr, 10)
	if !ok {
		return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to parse precise amount", nil)
	}

	// Log the successful retrieval of the total amount
	span.AddEvent("Total committed transactions retrieved", trace.WithAttributes(
		attribute.String("parent_transaction.id", parentID),
		attribute.String("total_amount", total.String()),
	))

	// Return the total amount
	return total, nil
}

// GetTransactionsPaginated retrieves a batch of transactions from the database with pagination support and caches the result.
// If the data is found in cache, it is returned from there; otherwise, it is fetched from the database and then cached.
// Parameters:
// - ctx: Context for managing request and tracing.
// - batchSize: Number of transactions to retrieve in one batch.
// - offset: Number of transactions to skip before retrieving the batch.
// Returns:
// - A slice of transactions, or an error if the retrieval or caching fails.
