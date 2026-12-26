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
	"testing"
	"time"

	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

func TestTransactionQueriesScanNullParentAndScheduledFor(t *testing.T) {
	ds := openRealTestDB(t)
	if ds.Cache == nil {
		ds.Cache = newMockCache()
	}
	ctx := context.Background()

	src, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: "general_ledger_id"})
	require.NoError(t, err)
	dst, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: "general_ledger_id"})
	require.NoError(t, err)

	txnID := model.GenerateUUIDWithSuffix("txn")
	ref := model.GenerateUUIDWithSuffix("nullscan")
	_, err = ds.Conn.ExecContext(ctx, `
		INSERT INTO blnk.transactions(
			transaction_id, parent_transaction, source, reference, amount, precise_amount, precision,
			currency, destination, description, status, created_at, meta_data, scheduled_for, hash, effective_date
		) VALUES ($1, NULL, $2, $3, 10, 1000, 100, 'USD', $4, 'null-scan', 'QUEUED', $5, '{}'::jsonb, NULL, $6, NULL)
	`, txnID, src.BalanceID, ref, dst.BalanceID, time.Now().UTC().Add(-3*time.Hour), "hash-"+txnID)
	require.NoError(t, err)

	paginated, err := ds.GetTransactionsPaginated(ctx, "", 100000, 0)
	require.NoError(t, err)
	require.True(t, containsTxn(paginated, txnID), "paginated read must include the NULL-parent row")

	grouped, err := ds.GroupTransactions(ctx, "reference", 100000, 0)
	require.NoError(t, err)
	require.NotEmpty(t, grouped[ref])
	require.Equal(t, "", grouped[ref][0].ParentTransaction)
	require.True(t, grouped[ref][0].ScheduledFor.IsZero())

	byCriteria, err := ds.GetTransactionsByCriteria(ctx, nil, nil, nil, nil, nil, 100000, 0)
	require.NoError(t, err)
	require.True(t, containsTxn(byCriteria, txnID))

	stuck, err := ds.GetStuckQueuedTransactions(ctx, time.Hour, nil, 100000)
	require.NoError(t, err)
	require.True(t, containsTxn(stuck, txnID), "recovery scan must accept NULL parent_transaction and scheduled_for")
}

func TestGroupTransactionsKeepsGroupTogetherAcrossRowBoundary(t *testing.T) {
	ds := openRealTestDB(t)
	if ds.Cache == nil {
		ds.Cache = newMockCache()
	}
	ctx := context.Background()
	src, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: "general_ledger_id"})
	require.NoError(t, err)
	dst, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: "general_ledger_id"})
	require.NoError(t, err)

	prefix := model.GenerateUUIDWithSuffix("grp")
	insert := func(n int, parent string) {
		t.Helper()
		_, err := ds.RecordTransaction(ctx, &model.Transaction{
			TransactionID:     prefix + "-txn-" + string(rune('0'+n)),
			ParentTransaction: parent,
			Source:            src.BalanceID,
			Destination:       dst.BalanceID,
			Reference:         prefix + "-ref-" + string(rune('0'+n)),
			Amount:            1,
			AmountString:      "1",
			PreciseAmount:     big.NewInt(100),
			Precision:         100,
			Currency:          "USD",
			Status:            "APPLIED",
			CreatedAt:         time.Now().UTC(),
			MetaData:          map[string]interface{}{},
			Hash:              prefix + "-hash-" + string(rune('0'+n)),
		})
		require.NoError(t, err)
	}

	parentA, parentB := prefix+"-a", prefix+"-b"
	insert(1, parentA)
	insert(2, parentA)
	insert(3, parentA)
	insert(4, parentB)
	insert(5, parentB)

	foundA, foundB := 0, 0
	for offset := int64(0); offset < 100000; offset += 4 {
		page, err := ds.GroupTransactions(ctx, "parent_transaction", 4, offset)
		require.NoError(t, err)
		if len(page) == 0 {
			break
		}
		if rows := page[parentA]; len(rows) > 0 {
			require.Len(t, rows, 3, "parent A must not be split across pages")
			foundA++
		}
		if rows := page[parentB]; len(rows) > 0 {
			require.Len(t, rows, 2, "a group that would span rows 4-5 must be returned together")
			foundB++
		}
	}
	require.Equal(t, 1, foundA)
	require.Equal(t, 1, foundB)
}

func containsTxn(txns []*model.Transaction, id string) bool {
	for _, txn := range txns {
		if txn.TransactionID == id {
			return true
		}
	}
	return false
}
