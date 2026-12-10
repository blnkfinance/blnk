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

package api

import (
	"context"
	"math/big"
	"testing"
	"time"

	"github.com/blnkfinance/blnk"
	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type transactionBatchRecorder interface {
	RecordTransactions(ctx context.Context, txns []*model.Transaction) []error
}

func queuedRow(reference, source, destination string) *model.Transaction {
	now := time.Now()
	return &model.Transaction{
		TransactionID: model.GenerateUUIDWithSuffix("txn"),
		Reference:     reference,
		Source:        source,
		Destination:   destination,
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

// One duplicate reference in a shared INSERT fails only its own row, with the
// same error a single insert gives.
func TestRecordTransactionsIsolatesDuplicateReferences(t *testing.T) {
	_, b, err := setupRouter()
	require.NoError(t, err)
	src, dst := newDryRunFixture(t, b)
	recorder, ok := b.GetDataSource().(transactionBatchRecorder)
	require.True(t, ok)

	existing := model.GenerateUUIDWithSuffix("batch-existing")
	errs := recorder.RecordTransactions(t.Context(), []*model.Transaction{queuedRow(existing, src, dst)})
	require.NoError(t, errs[0])

	fresh := model.GenerateUUIDWithSuffix("batch-fresh")
	rows := []*model.Transaction{
		queuedRow(fresh, src, dst),
		queuedRow(existing, src, dst),
		queuedRow(fresh, src, dst),
		queuedRow(model.GenerateUUIDWithSuffix("batch-other"), src, dst),
	}
	errs = recorder.RecordTransactions(t.Context(), rows)
	require.Len(t, errs, 4)
	assert.NoError(t, errs[0])
	assert.True(t, blnk.IsDuplicateReferenceError(errs[1]), "%v", errs[1])
	assert.True(t, blnk.IsDuplicateReferenceError(errs[2]), "%v", errs[2])
	assert.NoError(t, errs[3])

	saved, err := b.GetDataSource().GetTransactionByRef(t.Context(), fresh)
	require.NoError(t, err)
	assert.Equal(t, rows[0].TransactionID, saved.TransactionID)
	assert.Equal(t, "v", saved.MetaData["k"])
	_, err = b.GetDataSource().GetTransactionByRef(t.Context(), rows[3].Reference)
	assert.NoError(t, err)
}

// A row that cannot be saved (unknown balance) does not take its neighbours
// down with it.
func TestRecordTransactionsIsolatesFailedRows(t *testing.T) {
	_, b, err := setupRouter()
	require.NoError(t, err)
	src, dst := newDryRunFixture(t, b)
	recorder := b.GetDataSource().(transactionBatchRecorder)

	good := queuedRow(model.GenerateUUIDWithSuffix("batch-good"), src, dst)
	bad := queuedRow(model.GenerateUUIDWithSuffix("batch-bad"), "bln_missing", dst)
	errs := recorder.RecordTransactions(t.Context(), []*model.Transaction{good, bad})
	assert.NoError(t, errs[0])
	assert.Error(t, errs[1])
	_, err = b.GetDataSource().GetTransactionByRef(t.Context(), good.Reference)
	assert.NoError(t, err)
}

type indicatorBalancesCreator interface {
	CreateIndicatorBalancesForKeys(ctx context.Context, keys []database.IndicatorKey, ledgerID string) (map[database.IndicatorKey]*model.Balance, error)
}

// Both new indicators of a transfer are created by one statement; an
// indicator that already has a balance is left alone and reported as not
// created, so the caller reads the existing row.
func TestCreateIndicatorBalancesForKeys(t *testing.T) {
	_, b, err := setupRouter()
	require.NoError(t, err)
	creator, ok := b.GetDataSource().(indicatorBalancesCreator)
	require.True(t, ok)

	existing := "@ind-existing-" + model.GenerateUUIDWithSuffix("x")
	existingKey := database.IndicatorKey{Indicator: existing, Currency: "USD"}
	first, err := creator.CreateIndicatorBalancesForKeys(t.Context(), []database.IndicatorKey{existingKey}, "general_ledger_id")
	require.NoError(t, err)
	require.Contains(t, first, existingKey)

	fresh := "@ind-fresh-" + model.GenerateUUIDWithSuffix("x")
	freshKey := database.IndicatorKey{Indicator: fresh, Currency: "USD"}
	created, err := creator.CreateIndicatorBalancesForKeys(t.Context(), []database.IndicatorKey{freshKey, existingKey, freshKey}, "general_ledger_id")
	require.NoError(t, err)
	assert.Contains(t, created, freshKey)
	assert.NotContains(t, created, existingKey)

	got, err := b.GetDataSource().GetBalanceByIndicator(fresh, "USD")
	require.NoError(t, err)
	assert.Equal(t, created[freshKey].BalanceID, got.BalanceID)
	again, err := b.GetDataSource().GetBalanceByIndicator(existing, "USD")
	require.NoError(t, err)
	assert.Equal(t, first[existingKey].BalanceID, again.BalanceID)
}

type referenceBatchLookup interface {
	TransactionIDsByReference(ctx context.Context, references []string) (map[string]string, error)
}

func TestTransactionIDsByReference(t *testing.T) {
	_, b, err := setupRouter()
	require.NoError(t, err)
	src, dst := newDryRunFixture(t, b)
	recorder := b.GetDataSource().(transactionBatchRecorder)
	lookup, ok := b.GetDataSource().(referenceBatchLookup)
	require.True(t, ok)

	row := queuedRow(model.GenerateUUIDWithSuffix("lookup-known"), src, dst)
	require.NoError(t, recorder.RecordTransactions(t.Context(), []*model.Transaction{row})[0])
	missing := model.GenerateUUIDWithSuffix("lookup-missing")

	ids, err := lookup.TransactionIDsByReference(t.Context(), []string{row.Reference, missing})
	require.NoError(t, err)
	assert.Equal(t, map[string]string{row.Reference: row.TransactionID}, ids)
}
