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

	"github.com/blnkfinance/blnk/internal/apierror"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

func TestGroupedTransactionsQueryRejectsInvalidCriteria(t *testing.T) {
	for _, criteria := range []string{
		"",
		"amount",
		"CURRENCY",
		"status ",
		"currency; DROP TABLE blnk.transactions;--",
		"currency::text, (SELECT 1)",
	} {
		query, ok := groupedTransactionsQuery(criteria)
		require.False(t, ok, "criteria %q must be rejected", criteria)
		require.Empty(t, query)
	}
}

func TestGroupedTransactionsQueryUsesAllowedColumns(t *testing.T) {
	for _, column := range []string{
		"transaction_id", "parent_transaction", "source", "reference",
		"currency", "destination", "status", "created_at",
	} {
		query, ok := groupedTransactionsQuery(column)
		require.True(t, ok, "criteria %q must be accepted", column)
		require.Contains(t, query, column+"::text AS group_key")
		require.Contains(t, query, "FROM blnk.transactions")
	}
}

func TestGroupedExternalTransactionsQueryRejectsInvalidCriteria(t *testing.T) {
	for _, criteria := range []string{
		"",
		"status",
		"AMOUNT",
		"amount ",
		"amount; DROP TABLE blnk.external_transactions;--",
		"amount::text, (SELECT 1)",
	} {
		query, ok := groupedExternalTransactionsQuery(criteria)
		require.False(t, ok, "criteria %q must be rejected", criteria)
		require.Empty(t, query)
	}
}

func TestGroupedExternalTransactionsQueryUsesAllowedColumns(t *testing.T) {
	for _, column := range []string{
		"id", "amount", "reference", "currency", "description", "date", "source",
	} {
		query, ok := groupedExternalTransactionsQuery(column)
		require.True(t, ok, "criteria %q must be accepted", column)
		require.Contains(t, query, column+"::text AS group_key")
		require.Contains(t, query, "FROM blnk.external_transactions")
	}
}

func TestGroupTransactionsRejectsInvalidCriteria(t *testing.T) {
	ds := Datasource{Cache: newMockCache()}
	_, err := ds.GroupTransactions(context.Background(), "currency; DROP TABLE blnk.transactions;--", 10, 0)
	require.Error(t, err)
	apiErr, ok := err.(apierror.APIError)
	require.True(t, ok)
	require.Equal(t, apierror.ErrBadRequest, apiErr.Code)
}

func TestFetchAndGroupExternalTransactionsRejectsInvalidCriteria(t *testing.T) {
	ds := Datasource{Cache: newMockCacheRecon()}
	_, err := ds.FetchAndGroupExternalTransactions(context.Background(), "upload123", "amount; DROP TABLE blnk.external_transactions;--", 10, 0)
	require.Error(t, err)
	apiErr, ok := err.(apierror.APIError)
	require.True(t, ok)
	require.Equal(t, apierror.ErrBadRequest, apiErr.Code)
}

func TestGroupTransactionsGroupsByValidCriteria(t *testing.T) {
	ds := openRealTestDB(t)
	ds.Cache = newMockCache()
	ctx := context.Background()

	src, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: "general_ledger_id"})
	require.NoError(t, err)
	dst, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: "general_ledger_id"})
	require.NoError(t, err)

	prefix := model.GenerateUUIDWithSuffix("grpcrit")
	insert := func(n int, currency, status string) string {
		t.Helper()
		id := prefix + "-txn-" + string(rune('0'+n))
		_, err := ds.RecordTransaction(ctx, &model.Transaction{
			TransactionID: id,
			Source:        src.BalanceID,
			Destination:   dst.BalanceID,
			Reference:     prefix + "-ref-" + string(rune('0'+n)),
			Amount:        1,
			AmountString:  "1",
			PreciseAmount: big.NewInt(100),
			Precision:     100,
			Currency:      currency,
			Status:        status,
			CreatedAt:     time.Now().UTC(),
			MetaData:      map[string]interface{}{},
			Hash:          prefix + "-hash-" + string(rune('0'+n)),
		})
		require.NoError(t, err)
		return id
	}

	usdApplied := insert(1, "USD", "APPLIED")
	usdQueued := insert(2, "USD", "QUEUED")
	eurApplied := insert(3, "EUR", "APPLIED")

	byCurrency, err := ds.GroupTransactions(ctx, "currency", 100000, 0)
	require.NoError(t, err)
	require.True(t, groupedContains(byCurrency["USD"], usdApplied))
	require.True(t, groupedContains(byCurrency["USD"], usdQueued))
	require.True(t, groupedContains(byCurrency["EUR"], eurApplied))
	require.False(t, groupedContains(byCurrency["USD"], eurApplied))
	require.False(t, groupedContains(byCurrency["EUR"], usdApplied))

	byStatus, err := ds.GroupTransactions(ctx, "status", 100000, 0)
	require.NoError(t, err)
	require.True(t, groupedContains(byStatus["APPLIED"], usdApplied))
	require.True(t, groupedContains(byStatus["APPLIED"], eurApplied))
	require.True(t, groupedContains(byStatus["QUEUED"], usdQueued))
	require.False(t, groupedContains(byStatus["APPLIED"], usdQueued))
}

func TestFetchAndGroupExternalTransactionsGroupsByValidCriteria(t *testing.T) {
	ds := openRealTestDB(t)
	ds.Cache = newMockCacheRecon()
	ctx := context.Background()

	uploadID := model.GenerateUUIDWithSuffix("upl")
	now := time.Now().UTC()
	rows := []*model.ExternalTransaction{
		{ID: uploadID + "-1", Amount: 10, Reference: "ref-a", Currency: "USD", Description: "one", Date: now, Source: "bank"},
		{ID: uploadID + "-2", Amount: 20, Reference: "ref-a", Currency: "USD", Description: "two", Date: now, Source: "bank"},
		{ID: uploadID + "-3", Amount: 30, Reference: "ref-b", Currency: "EUR", Description: "three", Date: now, Source: "bank"},
	}
	for _, row := range rows {
		require.NoError(t, ds.RecordExternalTransaction(ctx, row, uploadID))
	}

	byCurrency, err := ds.FetchAndGroupExternalTransactions(ctx, uploadID, "currency", 10, 0)
	require.NoError(t, err)
	require.Len(t, byCurrency["USD"], 2)
	require.Len(t, byCurrency["EUR"], 1)
	require.Equal(t, uploadID+"-3", byCurrency["EUR"][0].TransactionID)

	byReference, err := ds.FetchAndGroupExternalTransactions(ctx, uploadID, "reference", 10, 0)
	require.NoError(t, err)
	require.Len(t, byReference["ref-a"], 2)
	require.Len(t, byReference["ref-b"], 1)
	require.Equal(t, uploadID+"-3", byReference["ref-b"][0].TransactionID)
}

func groupedContains(txns []*model.Transaction, id string) bool {
	for _, txn := range txns {
		if txn.TransactionID == id {
			return true
		}
	}
	return false
}
