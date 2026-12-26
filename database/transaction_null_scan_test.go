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
	"math/big"
	"strconv"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

func TestTransactionQueriesScanNullParentAndScheduledFor(t *testing.T) {
	ds := openRealTestDB(t)
	ds.Cache = newMockCache()
	ctx := context.Background()

	src, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: "general_ledger_id"})
	require.NoError(t, err)
	dst, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: "general_ledger_id"})
	require.NoError(t, err)

	txnID := model.GenerateUUIDWithSuffix("txn")
	ref := model.GenerateUUIDWithSuffix("nullscan")
	createdAt := time.Now().UTC().Add(-3 * time.Hour).Truncate(time.Microsecond)
	_, err = ds.Conn.ExecContext(ctx, `
		INSERT INTO blnk.transactions(
			transaction_id, parent_transaction, source, reference, amount, precise_amount, precision,
			currency, destination, description, status, created_at, meta_data, scheduled_for, hash, effective_date
		) VALUES ($1, NULL, $2, $3, 10, 1000, 100, 'USD', $4, 'null-scan', 'QUEUED', $5, '{"inflight":true}'::jsonb, NULL, $6, NULL)
	`, txnID, src.BalanceID, ref, dst.BalanceID, createdAt, "hash-"+txnID)
	require.NoError(t, err)

	// Locate the fixture's pages directly, without reading unrelated ledger history.
	var rowOffset, groupOffset int64
	err = ds.Conn.QueryRowContext(ctx, `
		SELECT count(*) FILTER (WHERE created_at < $1),
		       count(DISTINCT reference) FILTER (WHERE reference <> '' AND reference < $2)
		FROM blnk.transactions`, createdAt, ref).Scan(&rowOffset, &groupOffset)
	require.NoError(t, err)
	paginated, err := ds.GetTransactionsPaginated(ctx, "", 1, rowOffset)
	require.NoError(t, err)
	require.Len(t, paginated, 1)
	require.Equal(t, txnID, paginated[0].TransactionID)

	grouped, err := ds.GroupTransactions(ctx, "reference", 1, groupOffset)
	require.NoError(t, err)
	require.Len(t, grouped[ref], 1)
	require.Empty(t, grouped[ref][0].ParentTransaction)
	require.True(t, grouped[ref][0].ScheduledFor.IsZero())

	byCriteria, err := ds.GetTransactionsByCriteria(ctx, nil, nil, nil, &createdAt, &createdAt, 1, 0)
	require.NoError(t, err)
	require.Len(t, byCriteria, 1)
	require.Equal(t, txnID, byCriteria[0].TransactionID)

	inflight, err := ds.GetInflightTransactionsByParentID(ctx, txnID, 1, 0)
	require.NoError(t, err)
	require.Len(t, inflight, 1)
	require.Equal(t, txnID, inflight[0].TransactionID)

	stuck, err := ds.GetStuckQueuedTransactions(ctx, time.Hour, 100000)
	require.NoError(t, err)
	for _, txn := range stuck {
		if txn.TransactionID == txnID {
			return
		}
	}
	t.Fatal("recovery scan omitted the NULL-parent row")
}

func TestGroupTransactionsKeepsGroupTogetherAcrossRowBoundary(t *testing.T) {
	ds := openRealTestDB(t)
	ds.Cache = newMockCache()
	ctx := context.Background()
	src, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: "general_ledger_id"})
	require.NoError(t, err)
	dst, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: "general_ledger_id"})
	require.NoError(t, err)

	prefix := model.GenerateUUIDWithSuffix("grp")
	insert := func(n int, parent string) {
		t.Helper()
		suffix := strconv.Itoa(n)
		_, err := ds.RecordTransaction(ctx, &model.Transaction{
			TransactionID:     prefix + "-txn-" + suffix,
			ParentTransaction: parent,
			Source:            src.BalanceID,
			Destination:       dst.BalanceID,
			Reference:         prefix + "-ref-" + suffix,
			Amount:            1,
			AmountString:      "1",
			PreciseAmount:     big.NewInt(100),
			Precision:         100,
			Currency:          "USD",
			Status:            "APPLIED",
			CreatedAt:         time.Now().UTC(),
			MetaData:          map[string]interface{}{},
			Hash:              prefix + "-hash-" + suffix,
		})
		require.NoError(t, err)
	}

	parentA, parentB := prefix+"-a", prefix+"-b"
	insert(1, parentA)
	insert(2, parentA)
	insert(3, parentA)
	insert(4, parentB)
	insert(5, parentB)

	// A page size of one guarantees both groups span a row boundary.
	var offset int64
	err = ds.Conn.QueryRowContext(ctx, `
		SELECT count(DISTINCT parent_transaction) FROM blnk.transactions
		WHERE parent_transaction <> '' AND parent_transaction < $1`, parentA).Scan(&offset)
	require.NoError(t, err)
	first, err := ds.GroupTransactions(ctx, "parent_transaction", 1, offset)
	require.NoError(t, err)
	require.Len(t, first, 1)
	require.Len(t, first[parentA], 3)
	second, err := ds.GroupTransactions(ctx, "parent_transaction", 1, offset+1)
	require.NoError(t, err)
	require.Len(t, second, 1)
	require.Len(t, second[parentB], 2)
}
