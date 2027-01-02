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
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/blnkfinance/blnk/internal/apierror"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Re-importing an identical external transaction (same deterministic
// camt.053 ID, amount, currency and reference) reports the duplicate
// sentinel so the importer skips it instead of failing the upload.
func TestRecordExternalTransaction_DuplicateIdentical(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()
	ds := Datasource{Conn: db}
	txn := &model.ExternalTransaction{
		ID: "camt053_abc", Amount: -75.50, Reference: "PAY-RENT",
		Currency: "EUR", Description: "Office rent", Date: time.Now(), Source: "bank",
	}

	mock.ExpectBegin()
	mock.ExpectExec("SELECT pg_advisory_xact_lock_shared").WithArgs("upl2").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("SELECT EXISTS").WithArgs("upl2").WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))
	mock.ExpectExec("INSERT INTO blnk.external_transactions").
		WithArgs(txn.ID, txn.Amount, txn.Reference, txn.Currency, txn.Description, txn.Date, txn.Source, "upl2").
		WillReturnResult(sqlmock.NewResult(0, 0)) // ON CONFLICT DO NOTHING
	mock.ExpectQuery("SELECT amount, currency, reference FROM blnk.external_transactions").
		WithArgs(txn.ID).
		WillReturnRows(sqlmock.NewRows([]string{"amount", "currency", "reference"}).
			AddRow("-75.50", "EUR", "PAY-RENT"))
	mock.ExpectRollback()

	err = ds.RecordExternalTransaction(context.Background(), txn, "upl2")
	require.ErrorIs(t, err, model.ErrDuplicateExternalTransaction)
	assert.NoError(t, mock.ExpectationsWereMet())
}

// The same ID with different money details is a conflict, never a silent
// skip.
func TestRecordExternalTransaction_DuplicateConflicting(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()
	ds := Datasource{Conn: db}
	txn := &model.ExternalTransaction{
		ID: "camt053_abc", Amount: -80.00, Reference: "PAY-RENT",
		Currency: "EUR", Description: "Office rent", Date: time.Now(), Source: "bank",
	}

	mock.ExpectBegin()
	mock.ExpectExec("SELECT pg_advisory_xact_lock_shared").WithArgs("upl2").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("SELECT EXISTS").WithArgs("upl2").WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))
	mock.ExpectExec("INSERT INTO blnk.external_transactions").
		WithArgs(txn.ID, txn.Amount, txn.Reference, txn.Currency, txn.Description, txn.Date, txn.Source, "upl2").
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery("SELECT amount, currency, reference FROM blnk.external_transactions").
		WithArgs(txn.ID).
		WillReturnRows(sqlmock.NewRows([]string{"amount", "currency", "reference"}).
			AddRow("-75.50", "EUR", "PAY-RENT"))
	mock.ExpectRollback()

	err = ds.RecordExternalTransaction(context.Background(), txn, "upl2")
	require.Error(t, err)
	assert.NotErrorIs(t, err, model.ErrDuplicateExternalTransaction)
	var apiErr apierror.APIError
	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, apierror.ErrGenConflict, apiErr.Code)
	assert.NoError(t, mock.ExpectationsWereMet())
}
