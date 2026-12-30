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
	"fmt"
	"math/big"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestInsertTransactionRowsOverPostgresParamLimit(t *testing.T) {
	ds := openRealTestDB(t)
	src, dst := createParamLimitBalances(t, ds)
	n := postgresBindParamLimit/transactionInsertColumns + 1
	txns := queuedParamLimitRows(n, src, dst, "txn-over")
	t.Cleanup(func() { deleteParamLimitTransactions(t, ds, txns) })

	inserted, err := ds.insertTransactionRows(context.Background(), txns)
	require.NoError(t, err)
	require.Len(t, inserted, n)
	for _, txn := range txns {
		assert.True(t, inserted[txn.TransactionID], txn.TransactionID)
	}
}

func TestRecordTransactionsOverPostgresParamLimit(t *testing.T) {
	ds := openRealTestDB(t)
	src, dst := createParamLimitBalances(t, ds)
	n := postgresBindParamLimit/transactionInsertColumns + 1
	txns := queuedParamLimitRows(n, src, dst, "rec-over")
	t.Cleanup(func() { deleteParamLimitTransactions(t, ds, txns) })

	errs := ds.RecordTransactions(context.Background(), txns)
	require.Len(t, errs, n)
	for i, err := range errs {
		assert.NoError(t, err, "row %d", i)
	}
}

func TestCreateIndicatorBalancesForKeysOverPostgresParamLimit(t *testing.T) {
	ds := openRealTestDB(t)
	n := postgresBindParamLimit/indicatorInsertColumns + 1
	prefix := fmt.Sprintf("@pl-%d", time.Now().UnixNano())
	keys := make([]IndicatorKey, n)
	for i := range keys {
		keys[i] = IndicatorKey{Indicator: fmt.Sprintf("%s-%d", prefix, i), Currency: "USD"}
	}
	t.Cleanup(func() {
		_, _ = ds.Conn.Exec(`DELETE FROM blnk.balances WHERE indicator LIKE $1`, prefix+"%")
	})

	created, err := ds.CreateIndicatorBalancesForKeys(context.Background(), keys, "general_ledger_id")
	require.NoError(t, err)
	require.Len(t, created, n)
	for _, key := range keys {
		require.Contains(t, created, key)
		assert.Equal(t, key.Indicator, created[key].Indicator)
		assert.Equal(t, key.Currency, created[key].Currency)
	}
}

func TestInsertTransactionRowsRollsBackWhenLaterChunkFails(t *testing.T) {
	ds := openRealTestDB(t)
	src, dst := createParamLimitBalances(t, ds)
	n := MaxRecordTransactionsBatch + 1
	txns := queuedParamLimitRows(n, src, dst, "txn-rollback")
	txns[n-1].Source = "bln_missing_param_limit"
	t.Cleanup(func() { deleteParamLimitTransactions(t, ds, txns) })

	inserted, err := ds.insertTransactionRows(context.Background(), txns)
	require.Error(t, err)
	assert.Nil(t, inserted)

	var count int
	require.NoError(t, ds.Conn.QueryRow(`SELECT count(*) FROM blnk.transactions WHERE reference LIKE $1`, "txn-rollback-%").Scan(&count))
	assert.Equal(t, 0, count)
}

func TestCreateIndicatorBalancesForKeysRollsBackWhenLaterChunkFails(t *testing.T) {
	ds := openRealTestDB(t)
	n := MaxIndicatorBalancesBatch + 1
	prefix := fmt.Sprintf("@rb-%d", time.Now().UnixNano())
	keys := make([]IndicatorKey, n)
	for i := 0; i < n-1; i++ {
		keys[i] = IndicatorKey{Indicator: fmt.Sprintf("%s-%04d", prefix, i), Currency: "USD"}
	}
	failKey := IndicatorKey{Indicator: prefix + "-zzzz-fail", Currency: "USD"}
	keys[n-1] = failKey
	t.Cleanup(func() {
		_, _ = ds.Conn.Exec(`DROP TRIGGER IF EXISTS param_limit_fail_indicator ON blnk.balances`)
		_, _ = ds.Conn.Exec(`DROP FUNCTION IF EXISTS blnk.param_limit_fail_indicator()`)
		_, _ = ds.Conn.Exec(`DELETE FROM blnk.balances WHERE indicator LIKE $1`, prefix+"%")
	})

	_, err := ds.Conn.Exec(`
		CREATE OR REPLACE FUNCTION blnk.param_limit_fail_indicator() RETURNS trigger AS $$
		BEGIN
			IF NEW.indicator LIKE '%-zzzz-fail' THEN
				RAISE EXCEPTION 'forced later chunk failure';
			END IF;
			RETURN NEW;
		END;
		$$ LANGUAGE plpgsql`)
	require.NoError(t, err)
	_, err = ds.Conn.Exec(`
		CREATE TRIGGER param_limit_fail_indicator
		BEFORE INSERT ON blnk.balances
		FOR EACH ROW EXECUTE FUNCTION blnk.param_limit_fail_indicator()`)
	require.NoError(t, err)

	created, err := ds.CreateIndicatorBalancesForKeys(context.Background(), keys, "general_ledger_id")
	require.Error(t, err)
	assert.Nil(t, created)

	var count int
	require.NoError(t, ds.Conn.QueryRow(`SELECT count(*) FROM blnk.balances WHERE indicator LIKE $1`, prefix+"%").Scan(&count))
	assert.Equal(t, 0, count)
}

func createParamLimitBalances(t *testing.T, ds Datasource) (string, string) {
	t.Helper()
	src, err := ds.CreateBalance(model.Balance{LedgerID: "general_ledger_id", Currency: "USD"})
	require.NoError(t, err)
	dst, err := ds.CreateBalance(model.Balance{LedgerID: "general_ledger_id", Currency: "USD"})
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = ds.Conn.Exec(`DELETE FROM blnk.balances WHERE balance_id IN ($1, $2)`, src.BalanceID, dst.BalanceID)
	})
	return src.BalanceID, dst.BalanceID
}

func queuedParamLimitRows(n int, source, destination, prefix string) []*model.Transaction {
	now := time.Now()
	rows := make([]*model.Transaction, n)
	for i := range rows {
		rows[i] = &model.Transaction{
			TransactionID: model.GenerateUUIDWithSuffix("txn"),
			Source:        source,
			Destination:   destination,
			Reference:     fmt.Sprintf("%s-%d-%d", prefix, now.UnixNano(), i),
			Amount:        1,
			AmountString:  "1",
			PreciseAmount: big.NewInt(100),
			Precision:     100,
			Currency:      "USD",
			Status:        "QUEUED",
			CreatedAt:     now,
			EffectiveDate: &now,
			MetaData:      map[string]interface{}{"k": "v"},
		}
	}
	return rows
}

func deleteParamLimitTransactions(t *testing.T, ds Datasource, txns []*model.Transaction) {
	t.Helper()
	for _, txn := range txns {
		_, _ = ds.Conn.Exec(`DELETE FROM blnk.transactions WHERE transaction_id = $1`, txn.TransactionID)
	}
}
