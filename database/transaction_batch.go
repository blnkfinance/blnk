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
	"math/big"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/blnkfinance/blnk/internal/apierror"
	"github.com/blnkfinance/blnk/model"
	"github.com/lib/pq"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
)

// postgresBindParamLimit is the most bind parameters one Postgres statement
// accepts.
const postgresBindParamLimit = 65535

// insertChunkSafetyMargin keeps a statement under the Postgres limit even if
// a row binds a few extra values later.
const insertChunkSafetyMargin = 535

// transactionInsertColumns is the column count of one transaction row in
// RecordTransactions. It must match the VALUES tuple built there.
const transactionInsertColumns = 18

// MaxRecordTransactionsBatch caps the rows of one RecordTransactions
// statement, well under Postgres' 65535 bind parameter limit.
const MaxRecordTransactionsBatch = 1000

// indicatorInsertColumns is the bind-parameter count of one indicator
// balance row in CreateIndicatorBalancesForKeys.
const indicatorInsertColumns = 7

// MaxIndicatorBalancesBatch caps the rows of one indicator-balance INSERT.
const MaxIndicatorBalancesBatch = 1000

// sqlQueryer is the QueryContext surface shared by *sql.DB and *sql.Tx.
type sqlQueryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// maxInsertRows is how many rows of paramsPerRow values fit in one INSERT,
// capped so chunks stay similar to the rest of the package.
func maxInsertRows(paramsPerRow, cap int) int {
	limit := (postgresBindParamLimit - insertChunkSafetyMargin) / paramsPerRow
	if cap > 0 && cap < limit {
		return cap
	}
	if limit < 1 {
		return 1
	}
	return limit
}

// RecordTransactions saves several transactions with multi-row INSERT
// statements, so a group of queued transactions costs few round trips and
// one commit instead of one each. It returns one error per transaction, in
// order; a nil error means that transaction is saved and committed.
//
// Rows are inserted with ON CONFLICT DO NOTHING so one duplicate reference
// cannot fail its neighbours. Any row the statement did not insert, and every
// row when the statement itself fails, is retried on its own with
// RecordTransaction, so each caller gets exactly the error a single insert
// gives (for example TXN_DUPLICATE_REFERENCE).
func (d Datasource) RecordTransactions(ctx context.Context, txns []*model.Transaction) []error {
	ctx, span := otel.Tracer("transaction.database").Start(ctx, "PersistTransactionBatch")
	defer span.End()
	span.SetAttributes(attribute.Int("batch.size", len(txns)))

	errs := make([]error, len(txns))
	if len(txns) == 0 {
		return errs
	}
	if len(txns) == 1 {
		_, errs[0] = d.RecordTransaction(ctx, txns[0])
		return errs
	}

	inserted, err := d.insertTransactionRows(ctx, txns)
	if err != nil {
		span.RecordError(err)
		inserted = nil
	}
	for i, txn := range txns {
		if inserted[txn.TransactionID] {
			continue
		}
		_, errs[i] = d.RecordTransaction(ctx, txn)
	}
	return errs
}

// insertTransactionRows runs the multi-row insert and returns the ids it
// inserted. A row whose numeric columns or metadata cannot be encoded leaves
// the batch, and RecordTransaction reports its error.
func (d Datasource) insertTransactionRows(ctx context.Context, txns []*model.Transaction) (map[string]bool, error) {
	rows := make([][]interface{}, 0, len(txns))
	for _, txn := range txns {
		metaDataJSON, err := json.Marshal(txn.MetaData)
		if err != nil {
			continue
		}
		amount, preciseAmount, err := persistNumericColumns(txn)
		if err != nil {
			continue
		}
		rows = append(rows, []interface{}{
			txn.TransactionID, txn.ParentTransaction, txn.Source, txn.Reference, amount, preciseAmount, txn.Precision, txn.Currency, txn.Destination, txn.Description, txn.Status, txn.CreatedAt.UTC(), metaDataJSON, txn.ScheduledFor.UTC(), txn.Hash, utcOrNil(txn.EffectiveDate), timeOrNil(txn.InflightExpiryDate), timeOrNil(txn.InflightCommitDate),
		})
	}
	if len(rows) == 0 {
		return nil, nil
	}

	chunkSize := maxInsertRows(transactionInsertColumns, MaxRecordTransactionsBatch)
	if len(rows) <= chunkSize {
		return insertTransactionRowChunk(ctx, d.Conn, rows)
	}

	tx, err := d.Conn.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	inserted := make(map[string]bool, len(rows))
	for chunk := range slices.Chunk(rows, chunkSize) {
		part, err := insertTransactionRowChunk(ctx, tx, chunk)
		if err != nil {
			return nil, err
		}
		for id := range part {
			inserted[id] = true
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return inserted, nil
}

func insertTransactionRowChunk(ctx context.Context, q sqlQueryer, rows [][]interface{}) (map[string]bool, error) {
	var sb strings.Builder
	sb.WriteString(`INSERT INTO blnk.transactions(transaction_id, parent_transaction, source, reference, amount, precise_amount, precision, currency, destination, description, status, created_at, meta_data, scheduled_for, hash, effective_date, inflight_expiry_date, inflight_commit_date) VALUES `)
	args := make([]interface{}, 0, len(rows)*transactionInsertColumns)
	for i, row := range rows {
		if i > 0 {
			sb.WriteString(", ")
		}
		base := len(args)
		sb.WriteByte('(')
		for c := 1; c <= transactionInsertColumns; c++ {
			if c > 1 {
				sb.WriteString(", ")
			}
			fmt.Fprintf(&sb, "$%d", base+c)
		}
		sb.WriteByte(')')
		args = append(args, row...)
	}
	sb.WriteString(" ON CONFLICT DO NOTHING RETURNING transaction_id")

	result, err := q.QueryContext(ctx, sb.String(), args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = result.Close() }()
	inserted := make(map[string]bool, len(rows))
	for result.Next() {
		var id string
		if err := result.Scan(&id); err != nil {
			return nil, err
		}
		inserted[id] = true
	}
	if err := result.Err(); err != nil {
		return nil, err
	}
	return inserted, nil
}

// IndicatorKey names the balance of an @indicator in a currency.
type IndicatorKey struct {
	Indicator string
	Currency  string
}

// indicatorBalanceRow is one planned indicator balance ready to insert.
type indicatorBalanceRow struct {
	key     IndicatorKey
	balance *model.Balance
	meta    []byte
}

// CreateIndicatorBalancesForKeys creates the balances for any number of
// @indicator and currency pairs with INSERT ... ON CONFLICT DO NOTHING,
// so the new balances of many requests cost few round trips and one commit.
// It returns the balances it created; a pair missing from the result already
// had a balance.
func (d Datasource) CreateIndicatorBalancesForKeys(ctx context.Context, keys []IndicatorKey, ledgerID string) (map[IndicatorKey]*model.Balance, error) {
	created := make(map[IndicatorKey]*model.Balance, len(keys))
	if len(keys) == 0 {
		return created, nil
	}

	// Insert in (indicator, currency) order. Each new row takes a lock on its
	// unique (indicator, currency) index entry until commit, so two concurrent
	// inserts that list the same new keys in different orders could each hold
	// one entry and wait on the other's (pq: deadlock detected). One global
	// order means the second insert simply waits for the first.
	keys = sortedIndicatorKeys(keys)
	planned := make(map[IndicatorKey]*model.Balance, len(keys))
	rows := make([]indicatorBalanceRow, 0, len(keys))
	for _, key := range keys {
		if _, dup := planned[key]; dup {
			continue
		}
		balance := &model.Balance{
			BalanceID:             model.GenerateUUIDWithSuffix("bln"),
			Indicator:             key.Indicator,
			Currency:              key.Currency,
			LedgerID:              ledgerID,
			CreatedAt:             time.Now(),
			Balance:               big.NewInt(0),
			CreditBalance:         big.NewInt(0),
			DebitBalance:          big.NewInt(0),
			InflightBalance:       big.NewInt(0),
			InflightCreditBalance: big.NewInt(0),
			InflightDebitBalance:  big.NewInt(0),
			AllocationStrategy:    "FIFO",
		}
		metaDataJSON, err := json.Marshal(balance.MetaData)
		if err != nil {
			return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to marshal metadata", err)
		}
		planned[key] = balance
		rows = append(rows, indicatorBalanceRow{key: key, balance: balance, meta: metaDataJSON})
	}

	chunkSize := maxInsertRows(indicatorInsertColumns, MaxIndicatorBalancesBatch)
	insertAll := func(q sqlQueryer) error {
		for chunk := range slices.Chunk(rows, chunkSize) {
			if err := insertIndicatorBalanceChunk(ctx, q, chunk, ledgerID, planned, created); err != nil {
				return err
			}
		}
		return nil
	}

	if len(rows) <= chunkSize {
		if err := insertAll(d.Conn); err != nil {
			return nil, indicatorBalanceInsertError(err)
		}
		return created, nil
	}

	tx, err := d.Conn.BeginTx(ctx, nil)
	if err != nil {
		return nil, indicatorBalanceInsertError(err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := insertAll(tx); err != nil {
		return nil, indicatorBalanceInsertError(err)
	}
	if err := tx.Commit(); err != nil {
		return nil, indicatorBalanceInsertError(err)
	}
	return created, nil
}

func insertIndicatorBalanceChunk(ctx context.Context, q sqlQueryer, rows []indicatorBalanceRow, ledgerID string, planned, created map[IndicatorKey]*model.Balance) error {
	var sb strings.Builder
	sb.WriteString(`INSERT INTO blnk.balances (balance_id, balance, credit_balance, debit_balance, currency, ledger_id, identity_id, indicator, created_at, meta_data, track_fund_lineage, allocation_strategy) VALUES `)
	args := make([]interface{}, 0, len(rows)*indicatorInsertColumns)
	for i, row := range rows {
		if i > 0 {
			sb.WriteString(", ")
		}
		b := len(args)
		fmt.Fprintf(&sb, "($%d, '0', '0', '0', $%d, $%d, NULL, $%d, $%d, $%d, false, $%d)", b+1, b+2, b+3, b+4, b+5, b+6, b+7)
		args = append(args, row.balance.BalanceID, row.key.Currency, ledgerID, row.key.Indicator, row.balance.CreatedAt, row.meta, row.balance.AllocationStrategy)
	}
	sb.WriteString(" ON CONFLICT (indicator, currency) DO NOTHING RETURNING indicator, currency")

	result, err := q.QueryContext(ctx, sb.String(), args...)
	if err != nil {
		return err
	}
	defer func() { _ = result.Close() }()
	for result.Next() {
		var key IndicatorKey
		if err := result.Scan(&key.Indicator, &key.Currency); err != nil {
			return err
		}
		created[key] = planned[key]
	}
	return result.Err()
}

// sortedIndicatorKeys returns a copy of keys sorted by indicator, then currency.
func sortedIndicatorKeys(keys []IndicatorKey) []IndicatorKey {
	out := append([]IndicatorKey(nil), keys...)
	sort.Slice(out, func(i, j int) bool {
		if out[i].Indicator != out[j].Indicator {
			return out[i].Indicator < out[j].Indicator
		}
		return out[i].Currency < out[j].Currency
	})
	return out
}

// indicatorBalanceInsertError maps an insert error the way CreateBalance does.
func indicatorBalanceInsertError(err error) error {
	if pqErr, ok := err.(*pq.Error); ok && pqErr.Code.Name() == "foreign_key_violation" {
		return apierror.NewAPIError(apierror.ErrBadRequest, "Invalid ledger ID", err)
	}
	return apierror.NewAPIError(apierror.ErrInternalServer, "Database error occurred", err)
}
