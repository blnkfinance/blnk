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
	"encoding/json"
	"fmt"
	"math/big"
	"strings"
	"time"

	"github.com/blnkfinance/blnk/internal/apierror"
	"github.com/blnkfinance/blnk/model"
	"github.com/lib/pq"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
)

// transactionInsertColumns is the column count of one transaction row in
// RecordTransactions. It must match the VALUES tuple built there.
const transactionInsertColumns = 16

// MaxRecordTransactionsBatch caps the rows of one RecordTransactions
// statement, well under Postgres' 65535 bind parameter limit.
const MaxRecordTransactionsBatch = 1000

// RecordTransactions saves several transactions with one INSERT statement,
// so a group of queued transactions costs one round trip and one commit
// instead of one each. It returns one error per transaction, in order; a nil
// error means that transaction is saved and committed.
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
	var sb strings.Builder
	sb.WriteString(`INSERT INTO blnk.transactions(transaction_id, parent_transaction, source, reference, amount, precise_amount, precision, currency, destination, description, status, created_at, meta_data, scheduled_for, hash, effective_date) VALUES `)
	args := make([]interface{}, 0, len(txns)*transactionInsertColumns)
	rows := 0
	for _, txn := range txns {
		metaDataJSON, err := json.Marshal(txn.MetaData)
		if err != nil {
			continue
		}
		amount, preciseAmount, err := persistNumericColumns(txn)
		if err != nil {
			continue
		}
		if rows > 0 {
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
		args = append(args,
			txn.TransactionID, txn.ParentTransaction, txn.Source, txn.Reference, amount, preciseAmount, txn.Precision, txn.Currency, txn.Destination, txn.Description, txn.Status, txn.CreatedAt.UTC(), metaDataJSON, txn.ScheduledFor.UTC(), txn.Hash, utcOrNil(txn.EffectiveDate),
		)
		rows++
	}
	if rows == 0 {
		return nil, nil
	}
	sb.WriteString(" ON CONFLICT DO NOTHING RETURNING transaction_id")

	result, err := d.Conn.QueryContext(ctx, sb.String(), args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = result.Close() }()
	inserted := make(map[string]bool, rows)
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

// CreateIndicatorBalancesIfAbsent creates the balances for one or more
// @indicators in a currency, skipping any that already exist, in one
// statement. It returns the balances it created, keyed by indicator; an
// indicator missing from the result already had a balance (or another
// request created it first) and the caller reads the existing row.
func (d Datasource) CreateIndicatorBalancesIfAbsent(ctx context.Context, indicators []string, currency, ledgerID string) (map[string]*model.Balance, error) {
	keys := make([]IndicatorKey, len(indicators))
	for i, indicator := range indicators {
		keys[i] = IndicatorKey{Indicator: indicator, Currency: currency}
	}
	created, err := d.CreateIndicatorBalancesForKeys(ctx, keys, ledgerID)
	if err != nil {
		return nil, err
	}
	byIndicator := make(map[string]*model.Balance, len(created))
	for key, balance := range created {
		byIndicator[key.Indicator] = balance
	}
	return byIndicator, nil
}

// CreateIndicatorBalancesForKeys creates the balances for any number of
// @indicator and currency pairs with one INSERT ... ON CONFLICT DO NOTHING,
// so the new balances of many requests cost one round trip and one commit.
// It returns the balances it created; a pair missing from the result already
// had a balance.
func (d Datasource) CreateIndicatorBalancesForKeys(ctx context.Context, keys []IndicatorKey, ledgerID string) (map[IndicatorKey]*model.Balance, error) {
	created := make(map[IndicatorKey]*model.Balance, len(keys))
	if len(keys) == 0 {
		return created, nil
	}
	var sb strings.Builder
	sb.WriteString(`INSERT INTO blnk.balances (balance_id, balance, credit_balance, debit_balance, currency, ledger_id, identity_id, indicator, created_at, meta_data, track_fund_lineage, allocation_strategy) VALUES `)
	args := make([]interface{}, 0, len(keys)*7)
	planned := make(map[IndicatorKey]*model.Balance, len(keys))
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
		if len(planned) > 0 {
			sb.WriteString(", ")
		}
		b := len(args)
		fmt.Fprintf(&sb, "($%d, '0', '0', '0', $%d, $%d, NULL, $%d, $%d, $%d, false, $%d)", b+1, b+2, b+3, b+4, b+5, b+6, b+7)
		args = append(args, balance.BalanceID, key.Currency, ledgerID, key.Indicator, balance.CreatedAt, metaDataJSON, balance.AllocationStrategy)
		planned[key] = balance
	}
	sb.WriteString(" ON CONFLICT (indicator, currency) DO NOTHING RETURNING indicator, currency")

	rows, err := d.Conn.QueryContext(ctx, sb.String(), args...)
	if err != nil {
		return nil, indicatorBalanceInsertError(err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var key IndicatorKey
		if err := rows.Scan(&key.Indicator, &key.Currency); err != nil {
			return nil, indicatorBalanceInsertError(err)
		}
		created[key] = planned[key]
	}
	if err := rows.Err(); err != nil {
		return nil, indicatorBalanceInsertError(err)
	}
	return created, nil
}

// indicatorBalanceInsertError maps an insert error the way CreateBalance does.
func indicatorBalanceInsertError(err error) error {
	if pqErr, ok := err.(*pq.Error); ok && pqErr.Code.Name() == "foreign_key_violation" {
		return apierror.NewAPIError(apierror.ErrBadRequest, "Invalid ledger ID", err)
	}
	return apierror.NewAPIError(apierror.ErrInternalServer, "Database error occurred", err)
}
