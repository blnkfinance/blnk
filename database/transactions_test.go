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
	"math/big"
	"regexp"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/internal/apierror"
	"github.com/blnkfinance/blnk/internal/filter"
	"github.com/blnkfinance/blnk/model"
	"github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
)

type mockCache struct {
	data map[string]interface{}
}

func newMockCache() *mockCache {
	return &mockCache{data: make(map[string]interface{})}
}

func (m *mockCache) Set(ctx context.Context, key string, value interface{}, ttl time.Duration) error {
	m.data[key] = value
	return nil
}

func (m *mockCache) Get(ctx context.Context, key string, data interface{}) error {
	if v, ok := m.data[key]; ok {
		// For simplicity, just return the value directly
		switch d := data.(type) {
		case *[]*model.Transaction:
			*d = v.([]*model.Transaction)
		}
		return nil
	}
	return errors.New("cache miss")
}

func (m *mockCache) Delete(ctx context.Context, key string) error {
	delete(m.data, key)
	return nil
}

func TestRecordTransaction_Success(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	tracer := otel.Tracer("transaction.database")
	ctx, span := tracer.Start(context.Background(), "TestRecordTransaction")
	defer span.End()

	ds := Datasource{Conn: db}

	transaction := &model.Transaction{
		TransactionID:     "txn123",
		Source:            "src1",
		Reference:         "ref123",
		Amount:            1000,
		AmountString:      "1000",
		Currency:          "USD",
		Destination:       "dest1",
		Description:       "Test Transaction",
		Status:            "PENDING",
		CreatedAt:         time.Now(),
		MetaData:          map[string]interface{}{"key": "value"},
		ScheduledFor:      time.Now(),
		Hash:              "hash123",
		PreciseAmount:     model.Int64ToBigInt(1000),
		Precision:         2,
		ParentTransaction: "parent123",
		EffectiveDate:     nil,
	}

	metaDataJSON, err := json.Marshal(transaction.MetaData)
	assert.NoError(t, err)

	// Timestamps are normalized to UTC at the insert boundary so the naive
	// values stored in timestamp-without-time-zone columns are TZ-independent.
	mock.ExpectExec("INSERT INTO blnk.transactions").
		WithArgs(transaction.TransactionID, transaction.ParentTransaction, transaction.Source, transaction.Reference, transaction.AmountString, transaction.PreciseAmount.String(), transaction.Precision, transaction.Currency, transaction.Destination, transaction.Description, transaction.Status, transaction.CreatedAt.UTC(), metaDataJSON, transaction.ScheduledFor.UTC(), transaction.Hash, nil, nil, nil).
		WillReturnResult(sqlmock.NewResult(1, 1))

	result, err := ds.RecordTransaction(ctx, transaction)
	assert.NoError(t, err)
	assert.Equal(t, transaction, result)
}

func TestRecordTransaction_Failure(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	tracer := otel.Tracer("transaction.database")
	ctx, span := tracer.Start(context.Background(), "TestRecordTransactionFailure")
	defer span.End()

	ds := Datasource{Conn: db}

	transaction := &model.Transaction{
		TransactionID:     "txn123",
		Source:            "src1",
		Reference:         "ref123",
		Amount:            1000,
		AmountString:      "1000",
		Currency:          "USD",
		Destination:       "dest1",
		Description:       "Test Transaction",
		Status:            "PENDING",
		CreatedAt:         time.Now(),
		MetaData:          map[string]interface{}{"key": "value"},
		ScheduledFor:      time.Now(),
		Hash:              "hash123",
		PreciseAmount:     model.Int64ToBigInt(1000),
		Precision:         2,
		ParentTransaction: "parent123",
		EffectiveDate:     nil,
	}

	metaDataJSON, err := json.Marshal(transaction.MetaData)
	assert.NoError(t, err)

	mock.ExpectExec("INSERT INTO blnk.transactions").
		WithArgs(transaction.TransactionID, transaction.ParentTransaction, transaction.Source, transaction.Reference, transaction.AmountString, transaction.PreciseAmount.String(), transaction.Precision, transaction.Currency, transaction.Destination, transaction.Description, transaction.Status, transaction.CreatedAt.UTC(), metaDataJSON, transaction.ScheduledFor.UTC(), transaction.Hash, nil, nil, nil).
		WillReturnError(errors.New("db error"))

	_, err = ds.RecordTransaction(ctx, transaction)
	assert.Error(t, err)
	assert.IsType(t, apierror.APIError{}, err)
}

func TestPersistNumericColumns(t *testing.T) {
	t.Run("rejected missing amount string is rejected", func(t *testing.T) {
		_, _, err := persistNumericColumns(&model.Transaction{
			Status:        "REJECTED",
			PreciseAmount: model.Int64ToBigInt(0),
		})
		assert.EqualError(t, err, "amount is required")
	})

	t.Run("rejected missing precise amount is rejected", func(t *testing.T) {
		_, _, err := persistNumericColumns(&model.Transaction{
			Status:       "REJECTED",
			AmountString: "10",
		})
		assert.EqualError(t, err, "precise_amount is required")
	})

	t.Run("rejected explicit zero is allowed", func(t *testing.T) {
		amount, precise, err := persistNumericColumns(&model.Transaction{
			Status:        "REJECTED",
			AmountString:  "0",
			PreciseAmount: model.Int64ToBigInt(0),
		})
		assert.NoError(t, err)
		assert.Equal(t, "0", amount)
		assert.Equal(t, "0", precise)
	})

	t.Run("queued missing amount string is rejected", func(t *testing.T) {
		_, _, err := persistNumericColumns(&model.Transaction{
			Status:        "QUEUED",
			PreciseAmount: model.Int64ToBigInt(1000),
		})
		assert.EqualError(t, err, "amount is required")
	})

	t.Run("applied nil precise amount is rejected", func(t *testing.T) {
		_, _, err := persistNumericColumns(&model.Transaction{
			Status:       "APPLIED",
			AmountString: "10",
		})
		assert.EqualError(t, err, "precise_amount is required")
	})

	t.Run("queued explicit zero is allowed for legacy rows", func(t *testing.T) {
		amount, precise, err := persistNumericColumns(&model.Transaction{
			Status:        "QUEUED",
			AmountString:  "0",
			PreciseAmount: model.Int64ToBigInt(0),
		})
		assert.NoError(t, err)
		assert.Equal(t, "0", amount)
		assert.Equal(t, "0", precise)
	})
}

func TestRecordTransaction_RejectedRequiresMaterializedAmounts(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	transaction := &model.Transaction{
		TransactionID: "txn_rejected_zero",
		Source:        "src1",
		Reference:     "ref_rejected_zero",
		Currency:      "WBTC",
		Destination:   "dest1",
		Status:        "REJECTED",
		CreatedAt:     time.Now(),
		MetaData:      map[string]interface{}{},
		ScheduledFor:  time.Now(),
		Hash:          "hash123",
		AmountString:  "0",
		PreciseAmount: model.Int64ToBigInt(0),
		Precision:     100,
	}

	metaDataJSON, err := json.Marshal(transaction.MetaData)
	assert.NoError(t, err)

	mock.ExpectExec("INSERT INTO blnk.transactions").
		WithArgs(transaction.TransactionID, transaction.ParentTransaction, transaction.Source, transaction.Reference, "0", "0", transaction.Precision, transaction.Currency, transaction.Destination, transaction.Description, transaction.Status, transaction.CreatedAt.UTC(), metaDataJSON, transaction.ScheduledFor.UTC(), transaction.Hash, nil, nil, nil).
		WillReturnResult(sqlmock.NewResult(1, 1))

	result, err := ds.RecordTransaction(context.Background(), transaction)
	assert.NoError(t, err)
	assert.Equal(t, transaction, result)
}

func TestRecordTransaction_MissingAmountRejectedForAllStatuses(t *testing.T) {
	cases := []struct {
		name string
		txn  *model.Transaction
	}{
		{
			name: "queued missing amount string",
			txn: &model.Transaction{
				TransactionID: "txn_queued_missing",
				Reference:     "ref_queued_missing",
				Status:        "QUEUED",
				CreatedAt:     time.Now(),
				ScheduledFor:  time.Now(),
				PreciseAmount: model.Int64ToBigInt(0),
			},
		},
		{
			name: "applied nil precise amount",
			txn: &model.Transaction{
				TransactionID: "txn_applied_missing",
				Reference:     "ref_applied_missing",
				AmountString:  "10",
				Status:        "APPLIED",
				CreatedAt:     time.Now(),
				ScheduledFor:  time.Now(),
			},
		},
		{
			name: "rejected partial numeric fields",
			txn: &model.Transaction{
				TransactionID: "txn_rejected_partial",
				Reference:     "ref_rejected_partial",
				AmountString:  "10",
				Status:        "REJECTED",
				CreatedAt:     time.Now(),
				ScheduledFor:  time.Now(),
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			assert.NoError(t, err)
			defer func() { _ = db.Close() }()

			ds := Datasource{Conn: db}
			_, err = ds.RecordTransaction(context.Background(), tc.txn)
			assert.Error(t, err)
			assert.IsType(t, apierror.APIError{}, err)
			assert.NoError(t, mock.ExpectationsWereMet(), "missing amount fields must fail before SQL")
		})
	}
}

func TestGetTransaction_Success(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	tracer := otel.Tracer("transaction.database")
	ctx, span := tracer.Start(context.Background(), "TestGetTransaction")
	defer span.End()

	ds := Datasource{Conn: db}

	metaData := map[string]interface{}{"key": "value"}
	metaDataJSON, err := json.Marshal(metaData)
	assert.NoError(t, err)

	threeDaysAgo := time.Now().Add(-72 * time.Hour)

	rows := sqlmock.NewRows([]string{"transaction_id", "source", "reference", "amount", "precise_amount", "precision", "currency", "destination", "description", "status", "created_at", "meta_data", "parent_transaction", "hash", "effective_date", "scheduled_for"}).
		AddRow("txn123", "src1", "ref123", 1000, 1000, 2, "USD", "dest1", "Test Transaction", "PENDING", time.Now(), metaDataJSON, "parent123", "hash123", threeDaysAgo, threeDaysAgo)

	mock.ExpectQuery("SELECT transaction_id, source, reference, amount, precise_amount, precision, currency, destination, description, status, created_at, meta_data, parent_transaction, hash, effective_date, scheduled_for FROM blnk.transactions WHERE transaction_id = ?").
		WithArgs("txn123").
		WillReturnRows(rows)

	txn, err := ds.GetTransaction(ctx, "txn123")
	assert.NoError(t, err)
	assert.Equal(t, "txn123", txn.TransactionID)
	assert.Equal(t, "src1", txn.Source)
	assert.Equal(t, "dest1", txn.Destination)
	assert.Equal(t, "parent123", txn.ParentTransaction)
	assert.Equal(t, "hash123", txn.Hash)
	assert.True(t, txn.ScheduledFor.Equal(threeDaysAgo))
	if assert.NotNil(t, txn.EffectiveDate, "GetTransaction dropped effective_date") {
		assert.True(t, txn.EffectiveDate.Equal(threeDaysAgo), "expected effective_date %v, got %v", threeDaysAgo, txn.EffectiveDate)
	}
}

// TestGetTransaction_NullParentDoesNotFailScan catches GET /transactions/:id
// 500ing on a root transaction. parent_transaction is nullable; a missing
// parent must scan as "" rather than failing the request.
func TestGetTransaction_NullParentDoesNotFailScan(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()

	metaDataJSON, err := json.Marshal(map[string]interface{}{"key": "value"})
	assert.NoError(t, err)

	mock.ExpectQuery("SELECT transaction_id, source, reference, amount, precise_amount, precision, currency, destination, description, status, created_at, meta_data, parent_transaction, hash, effective_date, scheduled_for FROM blnk.transactions WHERE transaction_id = ?").
		WithArgs("txn_root").
		WillReturnRows(sqlmock.NewRows([]string{
			"transaction_id", "source", "reference", "amount", "precise_amount", "precision", "currency",
			"destination", "description", "status", "created_at", "meta_data", "parent_transaction", "hash", "effective_date", "scheduled_for",
		}).AddRow(
			"txn_root", "src1", "ref_root", 1000, "1000", 2, "USD",
			"dest1", "root transaction", "APPLIED", time.Now(), metaDataJSON, nil, "hash_root", nil, nil,
		))

	txn, err := ds.GetTransaction(ctx, "txn_root")
	assert.NoError(t, err)
	if assert.NotNil(t, txn) {
		assert.Equal(t, "txn_root", txn.TransactionID)
		assert.Equal(t, "", txn.ParentTransaction)
	}

	assert.NoError(t, mock.ExpectationsWereMet())
}

func TestGetTransaction_NotFound(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	tracer := otel.Tracer("transaction.database")
	ctx, span := tracer.Start(context.Background(), "TestGetTransactionNotFound")
	defer span.End()

	ds := Datasource{Conn: db}

	mock.ExpectQuery("SELECT transaction_id, source, reference, amount, precise_amount, precision, currency, destination, description, status, created_at, meta_data, parent_transaction, hash, effective_date, scheduled_for FROM blnk.transactions WHERE transaction_id = ?").
		WithArgs("txn123").
		WillReturnError(sql.ErrNoRows)

	_, err = ds.GetTransaction(ctx, "txn123")
	assert.Error(t, err)
	apiErr, ok := err.(apierror.APIError)
	assert.True(t, ok)
	assert.Equal(t, apierror.ErrNotFound, apiErr.Code)
}

func TestTransactionExistsByRef_Success(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	tracer := otel.Tracer("transaction.database")
	ctx, span := tracer.Start(context.Background(), "TestTransactionExistsByRef")
	defer span.End()

	ds := Datasource{Conn: db}

	// Modify the expected query to match the actual SQL query placeholder
	mock.ExpectQuery("SELECT EXISTS\\(SELECT 1 FROM blnk.transactions WHERE reference = \\$1\\)").
		WithArgs("ref123").
		WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(true))

	exists, err := ds.TransactionExistsByRef(ctx, "ref123")
	assert.NoError(t, err)
	assert.True(t, exists)
}

func TestTransactionExistsByRef_Failure(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	tracer := otel.Tracer("transaction.database")
	ctx, span := tracer.Start(context.Background(), "TestTransactionExistsByRefFailure")
	defer span.End()

	ds := Datasource{Conn: db}

	mock.ExpectQuery("SELECT EXISTS\\(SELECT 1 FROM blnk.transactions WHERE reference = ?\\)").
		WithArgs("ref123").
		WillReturnError(errors.New("db error"))

	_, err = ds.TransactionExistsByRef(ctx, "ref123")
	assert.Error(t, err)
	assert.IsType(t, apierror.APIError{}, err)
}

func TestGetExistingTransactionReferences_Success(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	tracer := otel.Tracer("transaction.database")
	ctx, span := tracer.Start(context.Background(), "TestGetExistingTransactionReferences")
	defer span.End()

	ds := Datasource{Conn: db}

	mock.ExpectQuery("SELECT reference FROM blnk.transactions WHERE reference = ANY\\(\\$1\\)").
		WithArgs(sqlmock.AnyArg()).
		WillReturnRows(sqlmock.NewRows([]string{"reference"}).
			AddRow("ref123_q").
			AddRow("ref456_q"))

	existing, err := ds.GetExistingTransactionReferences(ctx, []string{"ref123_q", "ref456_q", "ref789_q"})
	assert.NoError(t, err)
	assert.Contains(t, existing, "ref123_q")
	assert.Contains(t, existing, "ref456_q")
	assert.NotContains(t, existing, "ref789_q")
}

func TestGetQueuedCoalescingState(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()
	ds := Datasource{Conn: db}
	createdAt := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	mock.ExpectQuery("SELECT\\s+EXISTS").
		WithArgs("txn_parent", "bln_src", "bln_dst", "USD", createdAt).
		WillReturnRows(sqlmock.NewRows([]string{"applied", "has_candidates"}).AddRow(false, true))

	applied, has, err := ds.GetQueuedCoalescingState(context.Background(), "txn_parent", "bln_src", "bln_dst", "USD", createdAt)
	assert.NoError(t, err)
	assert.False(t, applied)
	assert.True(t, has)
	assert.NoError(t, mock.ExpectationsWereMet())

	mock.ExpectQuery("SELECT\\s+EXISTS").WillReturnError(assert.AnError)
	_, _, err = ds.GetQueuedCoalescingState(context.Background(), "txn_parent", "bln_src", "bln_dst", "USD", createdAt)
	assert.Error(t, err)
}

func TestGetAppliedQueuedParents(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()
	ds := Datasource{Conn: db}

	mock.ExpectQuery("SELECT DISTINCT parent_transaction FROM blnk.transactions WHERE parent_transaction = ANY\\(\\$1\\)").
		WithArgs(sqlmock.AnyArg()).
		WillReturnRows(sqlmock.NewRows([]string{"parent_transaction"}).AddRow("txn_a").AddRow("txn_c"))

	applied, err := ds.GetAppliedQueuedParents(context.Background(), []string{"txn_a", "txn_b", "txn_c"})
	assert.NoError(t, err)
	assert.Equal(t, map[string]struct{}{"txn_a": {}, "txn_c": {}}, applied)
	assert.NoError(t, mock.ExpectationsWereMet())
}

func TestGetAppliedQueuedParents_EmptyInputSkipsQuery(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()
	ds := Datasource{Conn: db}

	applied, err := ds.GetAppliedQueuedParents(context.Background(), nil)
	assert.NoError(t, err)
	assert.Empty(t, applied)
	assert.NoError(t, mock.ExpectationsWereMet())
}

func TestGetAppliedQueuedParents_QueryError(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()
	ds := Datasource{Conn: db}

	mock.ExpectQuery("SELECT DISTINCT parent_transaction").WillReturnError(assert.AnError)
	_, err = ds.GetAppliedQueuedParents(context.Background(), []string{"txn_a"})
	assert.Error(t, err)
}

func TestGetInflightTransactionsByParentID_Success(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	tracer := otel.Tracer("transaction.database")
	ctx, span := tracer.Start(context.Background(), "TestGetInflightTransactionsByParentID")
	defer span.End()

	ds := Datasource{Conn: db}

	// Create test data
	parentID := "parent123"
	metaData := map[string]interface{}{"key": "value"}
	metaDataJSON, err := json.Marshal(metaData)
	assert.NoError(t, err)
	effectiveDate := time.Now().Add(-72 * time.Hour)

	mockRows := sqlmock.NewRows([]string{
		"transaction_id", "parent_transaction", "source", "reference",
		"amount", "precise_amount", "precision", "currency",
		"destination", "description", "status", "created_at",
		"meta_data", "scheduled_for", "hash", "effective_date",
	}).AddRow(
		"txn123", parentID, "source1", "ref123",
		1000, 1000, 2, "USD",
		"dest1", "Test Transaction", "INFLIGHT", time.Now(),
		metaDataJSON, time.Now(), "hash123", effectiveDate,
	)

	// Expect the query with the correct WHERE clause
	// Updated the expected query to match the complex CTE and UNION ALL structure
	expectedQuery := `
		WITH inflight_transactions AS (
			SELECT transaction_id, parent_transaction, source, reference, amount, precise_amount, precision,
				   currency, destination, description, status, created_at, meta_data, scheduled_for, hash, effective_date
			FROM blnk.transactions
			WHERE (transaction_id = $1 OR parent_transaction = $1 OR meta_data->>'QUEUED_PARENT_TRANSACTION' = $1)
			AND status = 'INFLIGHT'
		), 
		queued_inflight_transactions AS (
			SELECT t.transaction_id, t.parent_transaction, t.source, t.reference, t.amount, t.precise_amount, t.precision, 
				   t.currency, t.destination, t.description, t.status, t.created_at, t.meta_data, t.scheduled_for, t.hash, t.effective_date
			FROM blnk.transactions t
			WHERE (t.transaction_id = $1 OR t.parent_transaction = $1 OR t.meta_data->>'QUEUED_PARENT_TRANSACTION' = $1)
			AND t.status = 'QUEUED' AND t.meta_data->>'inflight' = 'true'
			-- Don't include transactions that have been rejected (check by reference with _q suffix)
			AND NOT EXISTS (
				SELECT 1 
				FROM blnk.transactions rejected
				WHERE rejected.reference = t.reference || '_q' AND rejected.status = 'REJECTED'
			)
			-- Also don't include if there are child transactions with INFLIGHT status
			AND NOT EXISTS (
				SELECT 1 
				FROM blnk.transactions child
				WHERE child.parent_transaction = t.transaction_id AND child.status = 'INFLIGHT'
			)
		),
		all_inflight_transactions AS (
			SELECT * FROM inflight_transactions
			UNION ALL
			SELECT * FROM queued_inflight_transactions
		)
		SELECT hold.* FROM all_inflight_transactions hold
		LEFT JOIN blnk.transactions original
			ON original.transaction_id = hold.parent_transaction AND original.status = 'QUEUED'
		WHERE hold.transaction_id = $1 OR hold.parent_transaction = $1 OR NOT EXISTS (
			SELECT 1 FROM blnk.transactions voided
			WHERE voided.transaction_id = hold.parent_transaction
			AND voided.status = 'VOID'
			AND hold.reference = voided.transaction_id || $4
		)
		-- Keep a logical leg in the same position when its worker books the hold.
		ORDER BY COALESCE(original.created_at, hold.created_at) DESC,
			COALESCE(original.transaction_id, hold.transaction_id) DESC
		LIMIT $2 OFFSET $3
	`
	// Use regexp.QuoteMeta to escape regex special characters for sqlmock
	mock.ExpectQuery(regexp.QuoteMeta(expectedQuery)).
		WithArgs(parentID, 10, int64(0), model.RefundReferenceSuffix).
		WillReturnRows(mockRows)

	transactions, err := ds.GetInflightTransactionsByParentID(ctx, parentID, 10, 0)
	assert.NoError(t, err)
	assert.Len(t, transactions, 1)
	assert.Equal(t, "txn123", transactions[0].TransactionID)
	assert.Equal(t, "INFLIGHT", transactions[0].Status)
	if assert.NotNil(t, transactions[0].EffectiveDate, "inflight parent lookup dropped effective_date") {
		assert.True(t, transactions[0].EffectiveDate.Equal(effectiveDate), "expected effective_date %v, got %v", effectiveDate, transactions[0].EffectiveDate)
	}
}

func TestGetInflightTransactionsByParentID_NoRows(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	tracer := otel.Tracer("transaction.database")
	ctx, span := tracer.Start(context.Background(), "TestGetInflightTransactionsByParentID_NoRows")
	defer span.End()

	ds := Datasource{Conn: db}

	parentID := "parent123"
	// Updated the expected query to match the complex CTE and UNION ALL structure
	expectedQuery := `
		WITH inflight_transactions AS (
			SELECT transaction_id, parent_transaction, source, reference, amount, precise_amount, precision,
				   currency, destination, description, status, created_at, meta_data, scheduled_for, hash, effective_date
			FROM blnk.transactions
			WHERE (transaction_id = $1 OR parent_transaction = $1 OR meta_data->>'QUEUED_PARENT_TRANSACTION' = $1)
			AND status = 'INFLIGHT'
		), 
		queued_inflight_transactions AS (
			SELECT t.transaction_id, t.parent_transaction, t.source, t.reference, t.amount, t.precise_amount, t.precision, 
				   t.currency, t.destination, t.description, t.status, t.created_at, t.meta_data, t.scheduled_for, t.hash, t.effective_date
			FROM blnk.transactions t
			WHERE (t.transaction_id = $1 OR t.parent_transaction = $1 OR t.meta_data->>'QUEUED_PARENT_TRANSACTION' = $1)
			AND t.status = 'QUEUED' AND t.meta_data->>'inflight' = 'true'
			-- Don't include transactions that have been rejected (check by reference with _q suffix)
			AND NOT EXISTS (
				SELECT 1 
				FROM blnk.transactions rejected
				WHERE rejected.reference = t.reference || '_q' AND rejected.status = 'REJECTED'
			)
			-- Also don't include if there are child transactions with INFLIGHT status
			AND NOT EXISTS (
				SELECT 1 
				FROM blnk.transactions child
				WHERE child.parent_transaction = t.transaction_id AND child.status = 'INFLIGHT'
			)
		),
		all_inflight_transactions AS (
			SELECT * FROM inflight_transactions
			UNION ALL
			SELECT * FROM queued_inflight_transactions
		)
		SELECT hold.* FROM all_inflight_transactions hold
		LEFT JOIN blnk.transactions original
			ON original.transaction_id = hold.parent_transaction AND original.status = 'QUEUED'
		WHERE hold.transaction_id = $1 OR hold.parent_transaction = $1 OR NOT EXISTS (
			SELECT 1 FROM blnk.transactions voided
			WHERE voided.transaction_id = hold.parent_transaction
			AND voided.status = 'VOID'
			AND hold.reference = voided.transaction_id || $4
		)
		-- Keep a logical leg in the same position when its worker books the hold.
		ORDER BY COALESCE(original.created_at, hold.created_at) DESC,
			COALESCE(original.transaction_id, hold.transaction_id) DESC
		LIMIT $2 OFFSET $3
	`
	// Use regexp.QuoteMeta to escape regex special characters for sqlmock
	mock.ExpectQuery(regexp.QuoteMeta(expectedQuery)).
		WithArgs(parentID, 10, int64(0), model.RefundReferenceSuffix).
		WillReturnRows(sqlmock.NewRows([]string{}))

	transactions, err := ds.GetInflightTransactionsByParentID(ctx, parentID, 10, 0)
	assert.NoError(t, err)
	assert.Empty(t, transactions)
}

func TestGetInflightTransactionsByParentID_Error(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	tracer := otel.Tracer("transaction.database")
	ctx, span := tracer.Start(context.Background(), "TestGetInflightTransactionsByParentID_Error")
	defer span.End()

	ds := Datasource{Conn: db}

	parentID := "parent123"
	// Updated the expected query to match the complex CTE and UNION ALL structure
	expectedQuery := `
		WITH inflight_transactions AS (
			SELECT transaction_id, parent_transaction, source, reference, amount, precise_amount, precision,
				   currency, destination, description, status, created_at, meta_data, scheduled_for, hash, effective_date
			FROM blnk.transactions
			WHERE (transaction_id = $1 OR parent_transaction = $1 OR meta_data->>'QUEUED_PARENT_TRANSACTION' = $1)
			AND status = 'INFLIGHT'
		), 
		queued_inflight_transactions AS (
			SELECT t.transaction_id, t.parent_transaction, t.source, t.reference, t.amount, t.precise_amount, t.precision, 
				   t.currency, t.destination, t.description, t.status, t.created_at, t.meta_data, t.scheduled_for, t.hash, t.effective_date
			FROM blnk.transactions t
			WHERE (t.transaction_id = $1 OR t.parent_transaction = $1 OR t.meta_data->>'QUEUED_PARENT_TRANSACTION' = $1)
			AND t.status = 'QUEUED' AND t.meta_data->>'inflight' = 'true'
			-- Don't include transactions that have been rejected (check by reference with _q suffix)
			AND NOT EXISTS (
				SELECT 1 
				FROM blnk.transactions rejected
				WHERE rejected.reference = t.reference || '_q' AND rejected.status = 'REJECTED'
			)
			-- Also don't include if there are child transactions with INFLIGHT status
			AND NOT EXISTS (
				SELECT 1 
				FROM blnk.transactions child
				WHERE child.parent_transaction = t.transaction_id AND child.status = 'INFLIGHT'
			)
		),
		all_inflight_transactions AS (
			SELECT * FROM inflight_transactions
			UNION ALL
			SELECT * FROM queued_inflight_transactions
		)
		SELECT hold.* FROM all_inflight_transactions hold
		LEFT JOIN blnk.transactions original
			ON original.transaction_id = hold.parent_transaction AND original.status = 'QUEUED'
		WHERE hold.transaction_id = $1 OR hold.parent_transaction = $1 OR NOT EXISTS (
			SELECT 1 FROM blnk.transactions voided
			WHERE voided.transaction_id = hold.parent_transaction
			AND voided.status = 'VOID'
			AND hold.reference = voided.transaction_id || $4
		)
		-- Keep a logical leg in the same position when its worker books the hold.
		ORDER BY COALESCE(original.created_at, hold.created_at) DESC,
			COALESCE(original.transaction_id, hold.transaction_id) DESC
		LIMIT $2 OFFSET $3
	`
	// Use regexp.QuoteMeta to escape regex special characters for sqlmock
	mock.ExpectQuery(regexp.QuoteMeta(expectedQuery)).
		WithArgs(parentID, 10, int64(0), model.RefundReferenceSuffix).
		WillReturnError(errors.New("database error"))

	transactions, err := ds.GetInflightTransactionsByParentID(ctx, parentID, 10, 0)
	assert.Error(t, err)
	assert.Nil(t, transactions)
	apiErr, ok := err.(apierror.APIError)
	assert.True(t, ok)
	assert.Equal(t, apierror.ErrInternalServer, apiErr.Code)
}

func TestGetTotalCommittedTransactions_Success(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	tracer := otel.Tracer("transaction.database")
	ctx, span := tracer.Start(context.Background(), "TestGetTotalCommittedTransactions")
	defer span.End()

	ds := Datasource{Conn: db}

	parentID := "parent123"
	expectedTotal := big.NewInt(2000)

	mock.ExpectQuery("SELECT SUM\\(child.precise_amount\\).*child.status = 'APPLIED'").
		WithArgs(parentID).
		WillReturnRows(sqlmock.NewRows([]string{"total_amount"}).AddRow(expectedTotal.String()))

	total, err := ds.GetTotalCommittedTransactions(ctx, parentID)
	assert.NoError(t, err)
	assert.Equal(t, expectedTotal, total)
}

func TestGetTotalCommittedTransactions_NoRows(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	tracer := otel.Tracer("transaction.database")
	ctx, span := tracer.Start(context.Background(), "TestGetTotalCommittedTransactions_NoRows")
	defer span.End()

	ds := Datasource{Conn: db}

	parentID := "parent123"

	mock.ExpectQuery("SELECT SUM\\(child.precise_amount\\).*child.status = 'APPLIED'").
		WithArgs(parentID).
		WillReturnError(sql.ErrNoRows)

	total, err := ds.GetTotalCommittedTransactions(ctx, parentID)
	assert.NoError(t, err)
	assert.Equal(t, big.NewInt(0), total)
}

func TestGetTotalCommittedTransactions_Error(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	tracer := otel.Tracer("transaction.database")
	ctx, span := tracer.Start(context.Background(), "TestGetTotalCommittedTransactions_Error")
	defer span.End()

	ds := Datasource{Conn: db}

	parentID := "parent123"

	mock.ExpectQuery("SELECT SUM\\(child.precise_amount\\).*child.status = 'APPLIED'").
		WithArgs(parentID).
		WillReturnError(errors.New("database error"))

	total, err := ds.GetTotalCommittedTransactions(ctx, parentID)
	assert.Error(t, err)
	assert.Equal(t, big.NewInt(0), total)
	apiErr, ok := err.(apierror.APIError)
	assert.True(t, ok)
	assert.Equal(t, apierror.ErrInternalServer, apiErr.Code)
}

func TestRecordTransactionWithBalances_AtomicSuccess_Integration(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}

	ctx := context.Background()
	cnf := &config.Configuration{
		Redis: config.RedisConfig{
			Dns: "localhost:6379",
		},
		DataSource: config.DataSourceConfig{
			Dns: "postgres://postgres:password@localhost:5432/blnk?sslmode=disable",
		},
		Queue: config.QueueConfig{
			WebhookQueue:     "webhook_queue_test",
			IndexQueue:       "index_queue_test",
			TransactionQueue: "transaction_queue_test",
			NumberOfQueues:   1,
		},
		Server: config.ServerConfig{
			SecretKey: "test-secret",
		},
	}
	config.ConfigStore.Store(cnf)

	ds, err := NewDataSource(cnf)
	if err != nil {
		t.Skipf("Skipping test: could not connect to database: %v", err)
	}
	if ds == nil {
		t.Skip("Skipping test: database connection returned nil")
	}

	ledger, err := ds.CreateLedger(model.Ledger{Name: "test-ledger-atomicity-" + model.GenerateUUIDWithSuffix("ldg")})
	if err != nil {
		t.Fatalf("Failed to create ledger: %v", err)
	}

	sourceBalance := model.Balance{
		Currency: "USD",
		LedgerID: ledger.LedgerID,
	}
	destBalance := model.Balance{
		Currency: "USD",
		LedgerID: ledger.LedgerID,
	}

	createdSource, err := ds.CreateBalance(sourceBalance)
	if err != nil {
		t.Fatalf("Failed to create source balance: %v", err)
	}

	createdDest, err := ds.CreateBalance(destBalance)
	if err != nil {
		t.Fatalf("Failed to create destination balance: %v", err)
	}

	source, err := ds.GetBalanceByIDLite(createdSource.BalanceID)
	if err != nil {
		t.Fatalf("Failed to get source balance: %v", err)
	}
	dest, err := ds.GetBalanceByIDLite(createdDest.BalanceID)
	if err != nil {
		t.Fatalf("Failed to get destination balance: %v", err)
	}

	transferAmount := big.NewInt(50000)
	source.DebitBalance = new(big.Int).Add(source.DebitBalance, transferAmount)
	source.Balance = new(big.Int).Sub(source.Balance, transferAmount)
	dest.CreditBalance = new(big.Int).Add(dest.CreditBalance, transferAmount)
	dest.Balance = new(big.Int).Add(dest.Balance, transferAmount)

	txn := &model.Transaction{
		TransactionID: model.GenerateUUIDWithSuffix("txn"),
		Reference:     "atomic-success-test-" + model.GenerateUUIDWithSuffix("ref"),
		Source:        source.BalanceID,
		Destination:   dest.BalanceID,
		Amount:        500,
		AmountString:  "500",
		PreciseAmount: transferAmount,
		Precision:     100,
		Currency:      "USD",
		Status:        "APPLIED",
		CreatedAt:     time.Now(),
		ScheduledFor:  time.Now(),
		MetaData:      map[string]interface{}{"test": "atomicity"},
	}

	result, err := ds.RecordTransactionWithBalances(ctx, txn, source, dest)
	assert.NoError(t, err, "RecordTransactionWithBalances should succeed")
	assert.NotNil(t, result)

	finalSource, err := ds.GetBalanceByIDLite(source.BalanceID)
	assert.NoError(t, err)
	finalDest, err := ds.GetBalanceByIDLite(dest.BalanceID)
	assert.NoError(t, err)

	assert.Equal(t, 0, finalSource.DebitBalance.Cmp(transferAmount),
		"Source debit balance should be updated")
	assert.Equal(t, 0, finalDest.CreditBalance.Cmp(transferAmount),
		"Destination credit balance should be updated")

	savedTxn, err := ds.GetTransaction(ctx, txn.TransactionID)
	assert.NoError(t, err, "Transaction should be saved")
	assert.Equal(t, txn.TransactionID, savedTxn.TransactionID)
	assert.Equal(t, "APPLIED", savedTxn.Status)
}

func TestRecordTransactionWithBalances_DuplicateTxnID_Rollback_Integration(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}

	ctx := context.Background()
	cnf := &config.Configuration{
		Redis: config.RedisConfig{
			Dns: "localhost:6379",
		},
		DataSource: config.DataSourceConfig{
			Dns: "postgres://postgres:password@localhost:5432/blnk?sslmode=disable",
		},
		Queue: config.QueueConfig{
			WebhookQueue:     "webhook_queue_test",
			IndexQueue:       "index_queue_test",
			TransactionQueue: "transaction_queue_test",
			NumberOfQueues:   1,
		},
		Server: config.ServerConfig{
			SecretKey: "test-secret",
		},
	}
	config.ConfigStore.Store(cnf)

	ds, err := NewDataSource(cnf)
	if err != nil {
		t.Skipf("Skipping test: could not connect to database: %v", err)
	}

	ledger, err := ds.CreateLedger(model.Ledger{Name: "test-ledger-rollback-" + model.GenerateUUIDWithSuffix("ldg")})
	if err != nil {
		t.Fatalf("Failed to create ledger: %v", err)
	}

	sourceBalance := model.Balance{
		Currency: "USD",
		LedgerID: ledger.LedgerID,
	}
	destBalance := model.Balance{
		Currency: "USD",
		LedgerID: ledger.LedgerID,
	}

	source, err := ds.CreateBalance(sourceBalance)
	if err != nil {
		t.Fatalf("Failed to create source balance: %v", err)
	}

	dest, err := ds.CreateBalance(destBalance)
	if err != nil {
		t.Fatalf("Failed to create destination balance: %v", err)
	}

	duplicateTxnID := model.GenerateUUIDWithSuffix("txn")
	firstTxn := &model.Transaction{
		TransactionID: duplicateTxnID,
		Reference:     "first-txn-" + duplicateTxnID,
		Source:        source.BalanceID,
		Destination:   dest.BalanceID,
		Amount:        100,
		AmountString:  "100",
		PreciseAmount: big.NewInt(10000),
		Precision:     100,
		Currency:      "USD",
		Status:        "APPLIED",
		CreatedAt:     time.Now(),
		ScheduledFor:  time.Now(),
		MetaData:      map[string]interface{}{"test": "first"},
	}

	firstSource, err := ds.GetBalanceByIDLite(source.BalanceID)
	if err != nil {
		t.Fatalf("Failed to get first source balance: %v", err)
	}
	firstDest, err := ds.GetBalanceByIDLite(dest.BalanceID)
	if err != nil {
		t.Fatalf("Failed to get first dest balance: %v", err)
	}

	firstSource.DebitBalance = new(big.Int).Add(firstSource.DebitBalance, big.NewInt(10000))
	firstSource.Balance = new(big.Int).Sub(firstSource.Balance, big.NewInt(10000))
	firstDest.CreditBalance = new(big.Int).Add(firstDest.CreditBalance, big.NewInt(10000))
	firstDest.Balance = new(big.Int).Add(firstDest.Balance, big.NewInt(10000))

	_, err = ds.RecordTransactionWithBalances(ctx, firstTxn, firstSource, firstDest)
	if err != nil {
		t.Fatalf("First transaction should succeed: %v", err)
	}

	balanceAfterFirst, err := ds.GetBalanceByIDLite(source.BalanceID)
	if err != nil {
		t.Fatalf("Failed to get balance after first: %v", err)
	}
	destAfterFirst, err := ds.GetBalanceByIDLite(dest.BalanceID)
	if err != nil {
		t.Fatalf("Failed to get dest after first: %v", err)
	}

	secondTxn := &model.Transaction{
		TransactionID: duplicateTxnID,
		Reference:     "second-txn-" + duplicateTxnID,
		Source:        source.BalanceID,
		Destination:   dest.BalanceID,
		Amount:        200,
		AmountString:  "200",
		PreciseAmount: big.NewInt(20000),
		Precision:     100,
		Currency:      "USD",
		Status:        "APPLIED",
		CreatedAt:     time.Now(),
		ScheduledFor:  time.Now(),
		MetaData:      map[string]interface{}{"test": "second-should-fail"},
	}

	secondSource, err := ds.GetBalanceByIDLite(source.BalanceID)
	if err != nil {
		t.Fatalf("Failed to get second source balance: %v", err)
	}
	secondDest, err := ds.GetBalanceByIDLite(dest.BalanceID)
	if err != nil {
		t.Fatalf("Failed to get second dest balance: %v", err)
	}

	secondSource.DebitBalance = new(big.Int).Add(secondSource.DebitBalance, big.NewInt(20000))
	secondSource.Balance = new(big.Int).Sub(secondSource.Balance, big.NewInt(20000))
	secondDest.CreditBalance = new(big.Int).Add(secondDest.CreditBalance, big.NewInt(20000))
	secondDest.Balance = new(big.Int).Add(secondDest.Balance, big.NewInt(20000))

	_, err = ds.RecordTransactionWithBalances(ctx, secondTxn, secondSource, secondDest)
	assert.Error(t, err, "Second transaction with duplicate ID should fail")

	finalSource, err := ds.GetBalanceByIDLite(source.BalanceID)
	assert.NoError(t, err)
	finalDest, err := ds.GetBalanceByIDLite(dest.BalanceID)
	assert.NoError(t, err)

	t.Logf("Rollback test: attempted source balance %s, actual %s (unchanged = rollback worked)",
		secondSource.Balance.String(), finalSource.Balance.String())

	assert.Equal(t, balanceAfterFirst.Balance.String(), finalSource.Balance.String(),
		"Source balance should be unchanged after rollback (expected: %s, got: %s)",
		balanceAfterFirst.Balance.String(), finalSource.Balance.String())
	assert.Equal(t, balanceAfterFirst.DebitBalance.String(), finalSource.DebitBalance.String(),
		"Source debit balance should be unchanged after rollback")
	assert.Equal(t, destAfterFirst.Balance.String(), finalDest.Balance.String(),
		"Destination balance should be unchanged after rollback")
	assert.Equal(t, destAfterFirst.CreditBalance.String(), finalDest.CreditBalance.String(),
		"Destination credit balance should be unchanged after rollback")
}

func TestGetTransactionByRef_Success(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()

	metaData := map[string]interface{}{"key": "value"}
	metaDataJSON, _ := json.Marshal(metaData)

	query := `
		SELECT transaction_id, source, reference, amount, precise_amount, currency, destination, description, status, created_at, meta_data, parent_transaction, effective_date, scheduled_for
		FROM blnk.transactions
		WHERE reference = $1
	`

	threeDaysAgo := time.Now().Add(-72 * time.Hour)

	mock.ExpectQuery(regexp.QuoteMeta(query)).
		WithArgs("ref_123").
		WillReturnRows(sqlmock.NewRows([]string{
			"transaction_id", "source", "reference", "amount", "precise_amount", "currency",
			"destination", "description", "status", "created_at", "meta_data", "parent_transaction", "effective_date", "scheduled_for",
		}).AddRow(
			"txn_123", "bln_source", "ref_123", 1000.0, "100000", "USD",
			"bln_dest", "Test transaction", "APPLIED", time.Now(), metaDataJSON, "", threeDaysAgo, threeDaysAgo,
		))

	txn, err := ds.GetTransactionByRef(ctx, "ref_123")
	assert.NoError(t, err)
	assert.Equal(t, "txn_123", txn.TransactionID)
	assert.True(t, txn.ScheduledFor.Equal(threeDaysAgo))
	if assert.NotNil(t, txn.EffectiveDate, "GetTransactionByRef dropped effective_date") {
		assert.True(t, txn.EffectiveDate.Equal(threeDaysAgo), "expected effective_date %v, got %v", threeDaysAgo, txn.EffectiveDate)
	}
	assert.Equal(t, "ref_123", txn.Reference)
	assert.Equal(t, "bln_source", txn.Source)
	assert.Equal(t, "bln_dest", txn.Destination)
	assert.Equal(t, "APPLIED", txn.Status)
	assert.Equal(t, "100000", txn.PreciseAmount.String())

	err = mock.ExpectationsWereMet()
	assert.NoError(t, err)
}

// TestGetTransactionByRef_NullParentDoesNotFailScan catches GET
// /transactions/reference/:ref 500ing on a root transaction whose
// parent_transaction is NULL.
func TestGetTransactionByRef_NullParentDoesNotFailScan(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()

	metaDataJSON, err := json.Marshal(map[string]interface{}{"key": "value"})
	assert.NoError(t, err)

	query := `
		SELECT transaction_id, source, reference, amount, precise_amount, currency, destination, description, status, created_at, meta_data, parent_transaction, effective_date, scheduled_for
		FROM blnk.transactions
		WHERE reference = $1
	`

	mock.ExpectQuery(regexp.QuoteMeta(query)).
		WithArgs("ref_root").
		WillReturnRows(sqlmock.NewRows([]string{
			"transaction_id", "source", "reference", "amount", "precise_amount", "currency",
			"destination", "description", "status", "created_at", "meta_data", "parent_transaction", "effective_date", "scheduled_for",
		}).AddRow(
			"txn_root", "bln_source", "ref_root", 1000.0, "100000", "USD",
			"bln_dest", "root transaction", "APPLIED", time.Now(), metaDataJSON, nil, nil, nil,
		))

	txn, err := ds.GetTransactionByRef(ctx, "ref_root")
	assert.NoError(t, err)
	assert.Equal(t, "txn_root", txn.TransactionID)
	assert.Equal(t, "", txn.ParentTransaction)

	assert.NoError(t, mock.ExpectationsWereMet())
}

func TestGetTransactionByRef_NotFound(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()

	query := `
		SELECT transaction_id, source, reference, amount, precise_amount, currency, destination, description, status, created_at, meta_data, parent_transaction, effective_date, scheduled_for
		FROM blnk.transactions
		WHERE reference = $1
	`

	mock.ExpectQuery(regexp.QuoteMeta(query)).
		WithArgs("nonexistent_ref").
		WillReturnError(sql.ErrNoRows)

	txn, err := ds.GetTransactionByRef(ctx, "nonexistent_ref")
	assert.Error(t, err)
	assert.Equal(t, "", txn.TransactionID)
	apiErr, ok := err.(apierror.APIError)
	assert.True(t, ok)
	assert.Equal(t, apierror.ErrNotFound, apiErr.Code)

	err = mock.ExpectationsWereMet()
	assert.NoError(t, err)
}

func TestGetTransactionByRef_QueryError(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()

	query := `
		SELECT transaction_id, source, reference, amount, precise_amount, currency, destination, description, status, created_at, meta_data, parent_transaction, effective_date, scheduled_for
		FROM blnk.transactions
		WHERE reference = $1
	`

	mock.ExpectQuery(regexp.QuoteMeta(query)).
		WithArgs("ref_123").
		WillReturnError(errors.New("database connection error"))

	txn, err := ds.GetTransactionByRef(ctx, "ref_123")
	assert.Error(t, err)
	assert.Equal(t, "", txn.TransactionID)
	apiErr, ok := err.(apierror.APIError)
	assert.True(t, ok)
	assert.Equal(t, apierror.ErrInternalServer, apiErr.Code)

	err = mock.ExpectationsWereMet()
	assert.NoError(t, err)
}

func TestGetAllTransactions_Success(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()

	metaData := map[string]interface{}{"key": "value"}
	metaDataJSON, _ := json.Marshal(metaData)
	// Backdated business date — must survive the scan (this is the reindex
	// field-loss the query fix restores). txn_2 leaves it NULL to cover the
	// sql.NullTime-invalid path (EffectiveDate stays nil).
	twoDaysAgo := time.Now().Add(-48 * time.Hour)

	query := `
		SELECT transaction_id, source, reference, amount, precise_amount, precision, currency, destination, description, status, hash, created_at, effective_date, meta_data, parent_transaction
		FROM blnk.transactions
		ORDER BY created_at DESC
		LIMIT $1 OFFSET $2
	`

	mock.ExpectQuery(regexp.QuoteMeta(query)).
		WithArgs(10, 0).
		WillReturnRows(sqlmock.NewRows([]string{
			"transaction_id", "source", "reference", "amount", "precise_amount", "precision", "currency",
			"destination", "description", "status", "hash", "created_at", "effective_date", "meta_data", "parent_transaction",
		}).
			AddRow("txn_1", "bln_src1", "ref_1", 1000.0, "1000", 100.0, "USD", "bln_dest1", "Txn 1", "APPLIED", "hash1", time.Now(), twoDaysAgo, metaDataJSON, "txn_parent_1").
			AddRow("txn_2", "bln_src2", "ref_2", 2000.0, "2000", 100.0, "EUR", "bln_dest2", "Txn 2", "PENDING", "hash2", time.Now(), nil, metaDataJSON, ""))

	transactions, err := ds.GetAllTransactions(ctx, 10, 0)
	assert.NoError(t, err)
	assert.Len(t, transactions, 2)
	assert.Equal(t, "txn_1", transactions[0].TransactionID)
	assert.Equal(t, "txn_2", transactions[1].TransactionID)
	// Regression guard for the reindex field-loss bug (blnk#326): the query
	// previously omitted these, so reindexed docs lost them in Typesense.
	assert.Equal(t, "txn_parent_1", transactions[0].ParentTransaction)
	assert.Equal(t, "1000", transactions[0].PreciseAmount.String())
	assert.Equal(t, 100.0, transactions[0].Precision)
	assert.Equal(t, "2000", transactions[1].PreciseAmount.String())
	// effective_date must survive the scan (reindex field-loss guard): set for
	// txn_1, NULL for txn_2.
	assert.NotNil(t, transactions[0].EffectiveDate)
	assert.Nil(t, transactions[1].EffectiveDate)

	err = mock.ExpectationsWereMet()
	assert.NoError(t, err)
}

// TestGetAllTransactions_NullParentDoesNotFailScan is the regression for
// GET /transactions returning 500 when any listed row has parent_transaction
// IS NULL. Root transactions often have no parent; the unfiltered list must
// treat that as "" instead of failing the whole page.
func TestGetAllTransactions_NullParentDoesNotFailScan(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()

	metaDataJSON, err := json.Marshal(map[string]interface{}{"key": "value"})
	assert.NoError(t, err)

	query := `
		SELECT transaction_id, source, reference, amount, precise_amount, precision, currency, destination, description, status, hash, created_at, effective_date, meta_data, parent_transaction
		FROM blnk.transactions
		ORDER BY created_at DESC
		LIMIT $1 OFFSET $2
	`

	mock.ExpectQuery(regexp.QuoteMeta(query)).
		WithArgs(20, 0).
		WillReturnRows(sqlmock.NewRows([]string{
			"transaction_id", "source", "reference", "amount", "precise_amount", "precision", "currency",
			"destination", "description", "status", "hash", "created_at", "effective_date", "meta_data", "parent_transaction",
		}).AddRow(
			"txn_root", "bln_src", "ref_root", 1000.0, "1000", 100.0, "USD",
			"bln_dst", "root txn", "APPLIED", "hash_root", time.Now(), nil, metaDataJSON, nil,
		))

	transactions, err := ds.GetAllTransactions(ctx, 20, 0)
	assert.NoError(t, err)
	if assert.Len(t, transactions, 1) {
		assert.Equal(t, "txn_root", transactions[0].TransactionID)
		assert.Equal(t, "", transactions[0].ParentTransaction)
	}

	assert.NoError(t, mock.ExpectationsWereMet())
}

func TestGetAllTransactions_Empty(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()

	query := `
		SELECT transaction_id, source, reference, amount, precise_amount, precision, currency, destination, description, status, hash, created_at, effective_date, meta_data, parent_transaction
		FROM blnk.transactions
		ORDER BY created_at DESC
		LIMIT $1 OFFSET $2
	`

	mock.ExpectQuery(regexp.QuoteMeta(query)).
		WithArgs(10, 0).
		WillReturnRows(sqlmock.NewRows([]string{
			"transaction_id", "source", "reference", "amount", "precise_amount", "precision", "currency",
			"destination", "description", "status", "hash", "created_at", "effective_date", "meta_data", "parent_transaction",
		}))

	transactions, err := ds.GetAllTransactions(ctx, 10, 0)
	assert.NoError(t, err)
	assert.Len(t, transactions, 0)

	err = mock.ExpectationsWereMet()
	assert.NoError(t, err)
}

func TestGetAllTransactions_QueryError(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()

	query := `
		SELECT transaction_id, source, reference, amount, precise_amount, precision, currency, destination, description, status, hash, created_at, effective_date, meta_data, parent_transaction
		FROM blnk.transactions
		ORDER BY created_at DESC
		LIMIT $1 OFFSET $2
	`

	mock.ExpectQuery(regexp.QuoteMeta(query)).
		WithArgs(10, 0).
		WillReturnError(errors.New("database error"))

	transactions, err := ds.GetAllTransactions(ctx, 10, 0)
	assert.Error(t, err)
	assert.Nil(t, transactions)
	apiErr, ok := err.(apierror.APIError)
	assert.True(t, ok)
	assert.Equal(t, apierror.ErrInternalServer, apiErr.Code)

	err = mock.ExpectationsWereMet()
	assert.NoError(t, err)
}

func TestIsParentTransactionVoid_True(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()

	query := `
		SELECT EXISTS (
			SELECT 1
			FROM blnk.transactions
			WHERE parent_transaction = $1
			AND status = 'VOID'
		)
	`

	mock.ExpectQuery(regexp.QuoteMeta(query)).
		WithArgs("parent_txn_123").
		WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(true))

	isVoid, err := ds.IsParentTransactionVoid(ctx, "parent_txn_123")
	assert.NoError(t, err)
	assert.True(t, isVoid)

	err = mock.ExpectationsWereMet()
	assert.NoError(t, err)
}

func TestIsParentTransactionVoid_False(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()

	query := `
		SELECT EXISTS (
			SELECT 1
			FROM blnk.transactions
			WHERE parent_transaction = $1
			AND status = 'VOID'
		)
	`

	mock.ExpectQuery(regexp.QuoteMeta(query)).
		WithArgs("parent_txn_456").
		WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))

	isVoid, err := ds.IsParentTransactionVoid(ctx, "parent_txn_456")
	assert.NoError(t, err)
	assert.False(t, isVoid)

	err = mock.ExpectationsWereMet()
	assert.NoError(t, err)
}

func TestIsParentTransactionVoid_QueryError(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()

	query := `
		SELECT EXISTS (
			SELECT 1
			FROM blnk.transactions
			WHERE parent_transaction = $1
			AND status = 'VOID'
		)
	`

	mock.ExpectQuery(regexp.QuoteMeta(query)).
		WithArgs("parent_txn_123").
		WillReturnError(errors.New("database error"))

	isVoid, err := ds.IsParentTransactionVoid(ctx, "parent_txn_123")
	assert.Error(t, err)
	assert.False(t, isVoid)
	apiErr, ok := err.(apierror.APIError)
	assert.True(t, ok)
	assert.Equal(t, apierror.ErrInternalServer, apiErr.Code)

	err = mock.ExpectationsWereMet()
	assert.NoError(t, err)
}

func TestGetRefundableTransactionsByParentID_Success(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()

	metaData := map[string]interface{}{"key": "value"}
	metaDataJSON, _ := json.Marshal(metaData)

	query := refundableTransactionsByParentIDSQL()

	mock.ExpectQuery(regexp.QuoteMeta(query)).
		WithArgs("parent_txn_123", 100, int64(0)).
		WillReturnRows(sqlmock.NewRows([]string{
			"transaction_id", "parent_transaction", "source", "reference", "amount", "precise_amount",
			"precision", "currency", "destination", "description", "status", "created_at",
			"meta_data", "scheduled_for", "hash",
		}).
			AddRow("parent_txn_123", nil, "bln_src", "ref_1", 1000.0, "100000", 100, "USD", "bln_dest", "Desc 1", "APPLIED", time.Now(), metaDataJSON, nil, "hash1").
			AddRow("txn_2", "parent_txn_123", "bln_src", "ref_2", 500.0, "50000", 100, "USD", "bln_dest", "Desc 2", "VOID", time.Now(), metaDataJSON, time.Now(), "hash2"))

	transactions, err := ds.GetRefundableTransactionsByParentID(ctx, "parent_txn_123", 100, 0)
	require.NoError(t, err)
	require.Len(t, transactions, 2)
	assert.Equal(t, "parent_txn_123", transactions[0].TransactionID)
	assert.Empty(t, transactions[0].ParentTransaction)
	assert.True(t, transactions[0].ScheduledFor.IsZero())
	assert.Equal(t, "APPLIED", transactions[0].Status)
	assert.Equal(t, "txn_2", transactions[1].TransactionID)
	assert.Equal(t, "VOID", transactions[1].Status)

	err = mock.ExpectationsWereMet()
	assert.NoError(t, err)
}

func TestGetRefundableTransactionsByParentID_Empty(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()

	query := refundableTransactionsByParentIDSQL()

	mock.ExpectQuery(regexp.QuoteMeta(query)).
		WithArgs("nonexistent_parent", 100, int64(0)).
		WillReturnRows(sqlmock.NewRows([]string{
			"transaction_id", "parent_transaction", "source", "reference", "amount", "precise_amount",
			"precision", "currency", "destination", "description", "status", "created_at",
			"meta_data", "scheduled_for", "hash",
		}))

	transactions, err := ds.GetRefundableTransactionsByParentID(ctx, "nonexistent_parent", 100, 0)
	assert.NoError(t, err)
	assert.Len(t, transactions, 0)

	err = mock.ExpectationsWereMet()
	assert.NoError(t, err)
}

func TestGetRefundableTransactionsByParentID_QueryError(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()

	query := refundableTransactionsByParentIDSQL()

	mock.ExpectQuery(regexp.QuoteMeta(query)).
		WithArgs("parent_txn_123", 100, int64(0)).
		WillReturnError(errors.New("database error"))

	transactions, err := ds.GetRefundableTransactionsByParentID(ctx, "parent_txn_123", 100, 0)
	assert.Error(t, err)
	assert.Nil(t, transactions)
	apiErr, ok := err.(apierror.APIError)
	assert.True(t, ok)
	assert.Equal(t, apierror.ErrInternalServer, apiErr.Code)

	err = mock.ExpectationsWereMet()
	assert.NoError(t, err)
}

func TestTransactionExistsByIDOrParentID_True(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()

	mock.ExpectQuery("SELECT EXISTS").
		WithArgs("txn_123").
		WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(true))

	exists, err := ds.TransactionExistsByIDOrParentID(ctx, "txn_123")
	assert.NoError(t, err)
	assert.True(t, exists)

	err = mock.ExpectationsWereMet()
	assert.NoError(t, err)
}

func TestTransactionExistsByIDOrParentID_False(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()

	mock.ExpectQuery("SELECT EXISTS").
		WithArgs("txn_notfound").
		WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))

	exists, err := ds.TransactionExistsByIDOrParentID(ctx, "txn_notfound")
	assert.NoError(t, err)
	assert.False(t, exists)

	err = mock.ExpectationsWereMet()
	assert.NoError(t, err)
}

func TestTransactionExistsByIDOrParentID_Error(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()

	mock.ExpectQuery("SELECT EXISTS").
		WithArgs("txn_123").
		WillReturnError(errors.New("database error"))

	exists, err := ds.TransactionExistsByIDOrParentID(ctx, "txn_123")
	assert.Error(t, err)
	assert.False(t, exists)
	apiErr, ok := err.(apierror.APIError)
	assert.True(t, ok)
	assert.Equal(t, apierror.ErrInternalServer, apiErr.Code)

	err = mock.ExpectationsWereMet()
	assert.NoError(t, err)
}

func TestIsTransactionRefunded_True(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()

	txn := &model.Transaction{
		TransactionID: "txn_123",
		Source:        "bln_source",
		Destination:   "bln_dest",
	}

	mock.ExpectQuery("SELECT EXISTS").
		WithArgs(txn.TransactionID, txn.Destination, txn.Source).
		WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(true))

	isRefunded, err := ds.IsTransactionRefunded(ctx, txn)
	assert.NoError(t, err)
	assert.True(t, isRefunded)

	err = mock.ExpectationsWereMet()
	assert.NoError(t, err)
}

func TestIsTransactionRefunded_False(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()

	txn := &model.Transaction{
		TransactionID: "txn_123",
		Source:        "bln_source",
		Destination:   "bln_dest",
	}

	mock.ExpectQuery("SELECT EXISTS").
		WithArgs(txn.TransactionID, txn.Destination, txn.Source).
		WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))

	isRefunded, err := ds.IsTransactionRefunded(ctx, txn)
	assert.NoError(t, err)
	assert.False(t, isRefunded)

	err = mock.ExpectationsWereMet()
	assert.NoError(t, err)
}

func TestIsTransactionRefunded_Error(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()

	txn := &model.Transaction{
		TransactionID: "txn_123",
		Source:        "bln_source",
		Destination:   "bln_dest",
	}

	mock.ExpectQuery("SELECT EXISTS").
		WithArgs(txn.TransactionID, txn.Destination, txn.Source).
		WillReturnError(errors.New("database error"))

	isRefunded, err := ds.IsTransactionRefunded(ctx, txn)
	assert.Error(t, err)
	assert.False(t, isRefunded)
	apiErr, ok := err.(apierror.APIError)
	assert.True(t, ok)
	assert.Equal(t, apierror.ErrInternalServer, apiErr.Code)

	err = mock.ExpectationsWereMet()
	assert.NoError(t, err)
}

func TestGroupTransactions_InvalidCriteria(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db, Cache: newMockCache()}
	ctx := context.Background()

	result, err := ds.GroupTransactions(ctx, "invalid_column", 10, 0)
	assert.Error(t, err)
	assert.Nil(t, result)
	apiErr, ok := err.(apierror.APIError)
	assert.True(t, ok)
	assert.Equal(t, apierror.ErrBadRequest, apiErr.Code)

	err = mock.ExpectationsWereMet()
	assert.NoError(t, err)
}

func TestGroupTransactions_Success(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db, Cache: newMockCache()}
	ctx := context.Background()

	metaDataJSON, err := json.Marshal(map[string]interface{}{"key": "value"})
	assert.NoError(t, err)
	now := time.Now()
	threeDaysAgo := now.Add(-72 * time.Hour)

	mock.ExpectQuery(`(?s)SELECT parent_transaction::text AS group_key.*WHERE parent_transaction::text IS NOT NULL AND parent_transaction::text != ''.*ORDER BY parent_transaction::text.*LIMIT \$1 OFFSET \$2`).
		WithArgs(10, int64(0)).
		WillReturnRows(sqlmock.NewRows([]string{
			"group_key", "transaction_id", "parent_transaction", "source", "reference",
			"amount", "precise_amount", "precision", "currency", "destination",
			"description", "status", "created_at", "meta_data", "scheduled_for", "hash", "effective_date",
		}).
			AddRow("parent-1", "txn_1", "parent-1", "bln_src", "ref_1", 1000.0, "100000", 100, "USD", "bln_dest", "Desc 1", "APPLIED", now, metaDataJSON, now, "hash1", threeDaysAgo).
			AddRow("parent-1", "txn_2", "parent-1", "bln_src", "ref_2", 500.0, "50000", 100, "USD", "bln_dest", "Desc 2", "APPLIED", now, metaDataJSON, now, "hash2", nil))

	txns, err := ds.GroupTransactions(ctx, "parent_transaction", 10, 0)
	assert.NoError(t, err)
	assert.Len(t, txns, 1)
	assert.Contains(t, txns, "parent-1")
	assert.Len(t, txns["parent-1"], 2)
	if assert.NotNil(t, txns["parent-1"][0].EffectiveDate, "grouped transactions dropped effective_date") {
		assert.True(t, txns["parent-1"][0].EffectiveDate.Equal(threeDaysAgo), "expected effective_date %v, got %v", threeDaysAgo, txns["parent-1"][0].EffectiveDate)
	}
	assert.Nil(t, txns["parent-1"][1].EffectiveDate, "NULL effective_date must stay nil")

	err = mock.ExpectationsWereMet()
	assert.NoError(t, err)
}

func TestGetTransactionsByCriteria_Success(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()

	metaData := map[string]interface{}{"key": "value"}
	metaDataJSON, _ := json.Marshal(metaData)

	minAmount := 100.0
	maxAmount := 5000.0
	currency := "USD"
	threeDaysAgo := time.Now().Add(-72 * time.Hour)

	mock.ExpectQuery("SELECT transaction_id, parent_transaction, source, reference, amount, precise_amount, precision, currency, destination, description, status, created_at, meta_data, scheduled_for, hash, effective_date FROM blnk.transactions").
		WithArgs(minAmount, maxAmount, currency, 10, int64(0)).
		WillReturnRows(sqlmock.NewRows([]string{
			"transaction_id", "parent_transaction", "source", "reference", "amount", "precise_amount",
			"precision", "currency", "destination", "description", "status", "created_at",
			"meta_data", "scheduled_for", "hash", "effective_date",
		}).
			AddRow("txn_1", "", "bln_src", "ref_1", 1000.0, "100000", 100, "USD", "bln_dest", "Desc", "APPLIED", time.Now(), metaDataJSON, time.Now(), "hash1", threeDaysAgo).
			AddRow("txn_2", "", "bln_src", "ref_2", 2000.0, "200000", 100, "USD", "bln_dest", "Desc", "APPLIED", time.Now(), metaDataJSON, time.Now(), "hash2", nil))

	txns, err := ds.GetTransactionsByCriteria(ctx, &minAmount, &maxAmount, &currency, nil, nil, 10, 0)
	assert.NoError(t, err)
	assert.Len(t, txns, 2)
	if assert.NotNil(t, txns[0].EffectiveDate, "criteria search dropped effective_date") {
		assert.True(t, txns[0].EffectiveDate.Equal(threeDaysAgo), "expected effective_date %v, got %v", threeDaysAgo, txns[0].EffectiveDate)
	}
	assert.Nil(t, txns[1].EffectiveDate)
}

func TestGetTransactionsByCriteria_Error(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()

	mock.ExpectQuery("SELECT transaction_id").
		WillReturnError(errors.New("database error"))

	txns, err := ds.GetTransactionsByCriteria(ctx, nil, nil, nil, nil, nil, 10, 0)
	assert.Error(t, err)
	assert.Nil(t, txns)
	apiErr, ok := err.(apierror.APIError)
	assert.True(t, ok)
	assert.Equal(t, apierror.ErrInternalServer, apiErr.Code)
}

func TestGetAllTransactionsWithFilterAndOptions_ReturnsPrecision(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()

	now := time.Now().UTC()
	metaDataJSON, err := json.Marshal(map[string]interface{}{"key": "value"})
	assert.NoError(t, err)

	mock.ExpectQuery(`(?s)SELECT transaction_id, source, reference, amount, precise_amount, precision, currency, destination, description, status, hash, created_at, effective_date, meta_data, COALESCE\(parent_transaction, ''\) AS parent_transaction\s+FROM blnk\.transactions\s+ORDER BY created_at DESC\s+LIMIT \$1 OFFSET \$2`).
		WithArgs(10, 0).
		WillReturnRows(sqlmock.NewRows([]string{
			"transaction_id", "source", "reference", "amount", "precise_amount", "precision",
			"currency", "destination", "description", "status", "hash", "created_at", "effective_date", "meta_data", "parent_transaction",
		}).AddRow(
			"txn_1", "bln_src", "ref_1", 1000.0, "100000", 100,
			"USD", "bln_dest", "Desc", "APPLIED", "hash_1", now, now, metaDataJSON, "txn_parent_1",
		))

	txns, count, err := ds.GetAllTransactionsWithFilterAndOptions(ctx, nil, nil, 10, 0)
	assert.NoError(t, err)
	assert.Nil(t, count)
	assert.Len(t, txns, 1)
	assert.Equal(t, float64(100), txns[0].Precision)
	assert.Equal(t, "txn_parent_1", txns[0].ParentTransaction)

	err = mock.ExpectationsWereMet()
	assert.NoError(t, err)
}

func TestGetAllTransactionsWithFilterAndOptions_IncludeCountReturnsPrecision(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()
	opts := &filter.QueryOptions{IncludeCount: true}

	now := time.Now().UTC()
	metaDataJSON, err := json.Marshal(map[string]interface{}{"key": "value"})
	assert.NoError(t, err)

	mock.ExpectQuery(`(?s)SELECT transaction_id, source, reference, amount, precise_amount, precision, currency, destination, description, status, hash, created_at, effective_date, meta_data, COALESCE\(parent_transaction, ''\) AS parent_transaction, COUNT\(\*\) OVER\(\) AS total_count\s+FROM blnk\.transactions\s+ORDER BY created_at DESC\s+LIMIT \$1 OFFSET \$2`).
		WithArgs(10, 0).
		WillReturnRows(sqlmock.NewRows([]string{
			"transaction_id", "source", "reference", "amount", "precise_amount", "precision",
			"currency", "destination", "description", "status", "hash", "created_at", "effective_date", "meta_data", "parent_transaction", "total_count",
		}).AddRow(
			"txn_1", "bln_src", "ref_1", 1000.0, "100000", 100,
			"USD", "bln_dest", "Desc", "APPLIED", "hash_1", now, now, metaDataJSON, "txn_parent_1", int64(1),
		))

	txns, count, err := ds.GetAllTransactionsWithFilterAndOptions(ctx, nil, opts, 10, 0)
	assert.NoError(t, err)
	assert.NotNil(t, count)
	assert.EqualValues(t, 1, *count)
	assert.Len(t, txns, 1)
	assert.Equal(t, float64(100), txns[0].Precision)
	assert.Equal(t, "txn_parent_1", txns[0].ParentTransaction)

	err = mock.ExpectationsWereMet()
	assert.NoError(t, err)
}

func TestGetAllTransactionsWithFilterAndOptions_ReturnsParentTransaction(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()
	parentID := "txn_inflight_1"

	now := time.Now().UTC()
	metaDataJSON, err := json.Marshal(map[string]interface{}{})
	assert.NoError(t, err)

	filters := &filter.QueryFilterSet{
		Filters: []filter.QueryFilter{
			{Field: "parent_transaction", Operator: filter.OpEqual, Value: parentID},
		},
	}

	mock.ExpectQuery(`(?s)SELECT transaction_id, source, reference, amount, precise_amount, precision, currency, destination, description, status, hash, created_at, effective_date, meta_data, COALESCE\(parent_transaction, ''\) AS parent_transaction\s+FROM blnk\.transactions\s+WHERE parent_transaction = \$1\s+ORDER BY created_at DESC\s+LIMIT \$2 OFFSET \$3`).
		WithArgs(parentID, 10, 0).
		WillReturnRows(sqlmock.NewRows([]string{
			"transaction_id", "source", "reference", "amount", "precise_amount", "precision",
			"currency", "destination", "description", "status", "hash", "created_at", "effective_date", "meta_data", "parent_transaction",
		}).AddRow(
			"txn_child_1", "bln_src", "ref_child", 100.0, "10000", 100,
			"USD", "bln_dest", "committed", "APPLIED", "hash_child", now, now, metaDataJSON, parentID,
		))

	txns, count, err := ds.GetAllTransactionsWithFilterAndOptions(ctx, filters, nil, 10, 0)
	assert.NoError(t, err)
	assert.Nil(t, count)
	assert.Len(t, txns, 1)
	assert.Equal(t, parentID, txns[0].ParentTransaction)
	assert.Equal(t, "txn_child_1", txns[0].TransactionID)

	err = mock.ExpectationsWereMet()
	assert.NoError(t, err)
}

func TestGetQueuedAmounts_Success(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()
	balanceID := "bln_test123"

	mock.ExpectQuery(regexp.QuoteMeta(`::text AS queued_credit`)).
		WithArgs(balanceID).
		WillReturnRows(sqlmock.NewRows([]string{"queued_debit", "queued_credit"}).
			AddRow("1000", "500"))

	debit, credit, err := ds.GetQueuedAmounts(ctx, balanceID)
	assert.NoError(t, err)
	assert.NotNil(t, debit)
	assert.NotNil(t, credit)
	assert.Equal(t, int64(1000), debit.Int64())
	assert.Equal(t, int64(500), credit.Int64())
}

func TestGetQueuedAmounts_NoTransactions(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()
	balanceID := "bln_test123"

	mock.ExpectQuery(regexp.QuoteMeta(`::text AS queued_credit`)).
		WithArgs(balanceID).
		WillReturnRows(sqlmock.NewRows([]string{"queued_debit", "queued_credit"}).
			AddRow("0", "0"))

	debit, credit, err := ds.GetQueuedAmounts(ctx, balanceID)
	assert.NoError(t, err)
	assert.NotNil(t, debit)
	assert.NotNil(t, credit)
	assert.Equal(t, int64(0), debit.Int64())
	assert.Equal(t, int64(0), credit.Int64())
}

func TestGetQueuedAmounts_QueryError(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()
	balanceID := "bln_test123"

	mock.ExpectQuery(regexp.QuoteMeta(`::text AS queued_credit`)).
		WithArgs(balanceID).
		WillReturnError(sql.ErrConnDone)

	debit, credit, err := ds.GetQueuedAmounts(ctx, balanceID)
	assert.Error(t, err)
	assert.Nil(t, debit)
	assert.Nil(t, credit)
}

func TestGetQueuedAmounts_InvalidAmount(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()
	balanceID := "bln_test123"

	mock.ExpectQuery(regexp.QuoteMeta(`::text AS queued_credit`)).
		WithArgs(balanceID).
		WillReturnRows(sqlmock.NewRows([]string{"queued_debit", "queued_credit"}).
			AddRow("invalid_amount", "0"))

	debit, credit, err := ds.GetQueuedAmounts(ctx, balanceID)
	assert.Error(t, err)
	assert.Nil(t, debit)
	assert.Nil(t, credit)
}

func TestGetTransactionsPaginated_Success(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	mc := newMockCache()
	ds := Datasource{Conn: db, Cache: mc}
	ctx := context.Background()

	createdAt := time.Now()
	scheduledFor := time.Now().Add(24 * time.Hour)
	threeDaysAgo := createdAt.Add(-72 * time.Hour)
	metaData := map[string]interface{}{"key": "value"}
	metaDataJSON, _ := json.Marshal(metaData)

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT transaction_id, parent_transaction, source, reference, amount, precise_amount, precision, currency, destination, description, status, created_at, meta_data, scheduled_for, hash, effective_date
        FROM blnk.transactions
        ORDER BY created_at ASC
        LIMIT $1 OFFSET $2`)).
		WithArgs(10, int64(0)).
		WillReturnRows(sqlmock.NewRows([]string{"transaction_id", "parent_transaction", "source", "reference", "amount", "precise_amount", "precision", "currency", "destination", "description", "status", "created_at", "meta_data", "scheduled_for", "hash", "effective_date"}).
			AddRow("txn_123", "", "bln_source", "ref_123", 100.0, "10000", 100, "USD", "bln_dest", "test desc", "APPLIED", createdAt, metaDataJSON, scheduledFor, "hash123", threeDaysAgo).
			AddRow("txn_456", "", "bln_source", "ref_456", 200.0, "20000", 100, "USD", "bln_dest", "test desc", "APPLIED", createdAt, metaDataJSON, scheduledFor, "hash456", nil))

	txns, err := ds.GetTransactionsPaginated(ctx, "", 10, 0)
	assert.NoError(t, err)
	assert.Len(t, txns, 2)
	assert.Equal(t, "txn_123", txns[0].TransactionID)
	if assert.NotNil(t, txns[0].EffectiveDate, "paginated list dropped effective_date") {
		assert.True(t, txns[0].EffectiveDate.Equal(threeDaysAgo), "expected effective_date %v, got %v", threeDaysAgo, txns[0].EffectiveDate)
	}
	assert.Nil(t, txns[1].EffectiveDate, "NULL effective_date must stay nil")
}

func TestGetTransactionsPaginated_QueryError(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	mc := newMockCache()
	ds := Datasource{Conn: db, Cache: mc}
	ctx := context.Background()

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT transaction_id, parent_transaction, source, reference, amount, precise_amount, precision, currency, destination, description, status, created_at, meta_data, scheduled_for, hash, effective_date
        FROM blnk.transactions
        ORDER BY created_at ASC
        LIMIT $1 OFFSET $2`)).
		WithArgs(10, int64(0)).
		WillReturnError(sql.ErrConnDone)

	txns, err := ds.GetTransactionsPaginated(ctx, "", 10, 0)
	assert.Error(t, err)
	assert.Nil(t, txns)
	apiErr, ok := err.(apierror.APIError)
	assert.True(t, ok)
	assert.Equal(t, apierror.ErrInternalServer, apiErr.Code)
}

func TestGetTransactionsByParent_DatabaseSuccess(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	mc := newMockCache()
	ds := Datasource{Conn: db, Cache: mc}
	ctx := context.Background()

	createdAt := time.Now()
	scheduledFor := time.Now().Add(24 * time.Hour)
	metaData := map[string]interface{}{"key": "value"}
	metaDataJSON, _ := json.Marshal(metaData)
	parentID := "txn_parent_123"
	effectiveDate := time.Now().Add(-72 * time.Hour)

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT transaction_id, parent_transaction, source, reference, amount, precise_amount, precision, 
			   currency, destination, description, status, created_at, meta_data, scheduled_for, hash, effective_date
		FROM blnk.transactions
		WHERE parent_transaction = $1
		ORDER BY created_at DESC
		LIMIT $2 OFFSET $3`)).
		WithArgs(parentID, 10, int64(0)).
		WillReturnRows(sqlmock.NewRows([]string{"transaction_id", "parent_transaction", "source", "reference", "amount", "precise_amount", "precision", "currency", "destination", "description", "status", "created_at", "meta_data", "scheduled_for", "hash", "effective_date"}).
			AddRow("txn_child_123", parentID, "bln_source", "ref_123", 100.0, "10000", 100, "USD", "bln_dest", "test desc", "APPLIED", createdAt, metaDataJSON, scheduledFor, "hash123", effectiveDate))

	txns, err := ds.GetTransactionsByParent(ctx, parentID, 10, 0)
	assert.NoError(t, err)
	assert.Len(t, txns, 1)
	assert.Equal(t, "txn_child_123", txns[0].TransactionID)
	assert.Equal(t, parentID, txns[0].ParentTransaction)
	if assert.NotNil(t, txns[0].EffectiveDate, "parent lookup dropped effective_date") {
		assert.True(t, txns[0].EffectiveDate.Equal(effectiveDate), "expected effective_date %v, got %v", effectiveDate, txns[0].EffectiveDate)
	}
}

func TestGetTransactionsByParent_DatabaseError(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	mc := newMockCache()
	ds := Datasource{Conn: db, Cache: mc}
	ctx := context.Background()
	parentID := "txn_parent_123"

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT transaction_id, parent_transaction, source, reference, amount, precise_amount, precision, 
			   currency, destination, description, status, created_at, meta_data, scheduled_for, hash, effective_date
		FROM blnk.transactions
		WHERE parent_transaction = $1
		ORDER BY created_at DESC
		LIMIT $2 OFFSET $3`)).
		WithArgs(parentID, 10, int64(0)).
		WillReturnError(sql.ErrConnDone)

	txns, err := ds.GetTransactionsByParent(ctx, parentID, 10, 0)
	assert.Error(t, err)
	assert.Nil(t, txns)
	apiErr, ok := err.(apierror.APIError)
	assert.True(t, ok)
	assert.Equal(t, apierror.ErrInternalServer, apiErr.Code)
}

func TestGetTransactionsByParent_EmptyResults(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	mc := newMockCache()
	ds := Datasource{Conn: db, Cache: mc}
	ctx := context.Background()
	parentID := "txn_parent_123"

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT transaction_id, parent_transaction, source, reference, amount, precise_amount, precision, 
			   currency, destination, description, status, created_at, meta_data, scheduled_for, hash, effective_date
		FROM blnk.transactions
		WHERE parent_transaction = $1
		ORDER BY created_at DESC
		LIMIT $2 OFFSET $3`)).
		WithArgs(parentID, 10, int64(0)).
		WillReturnRows(sqlmock.NewRows([]string{"transaction_id", "parent_transaction", "source", "reference", "amount", "precise_amount", "precision", "currency", "destination", "description", "status", "created_at", "meta_data", "scheduled_for", "hash", "effective_date"}))

	txns, err := ds.GetTransactionsByParent(ctx, parentID, 10, 0)
	assert.NoError(t, err)
	assert.Len(t, txns, 0)
}

func TestRecordTransactionWithBalances_Success(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()

	txn := &model.Transaction{
		TransactionID:     "txn_123",
		ParentTransaction: "",
		Source:            "bln_source",
		Reference:         "ref_123",
		AmountString:      "100.00",
		PreciseAmount:     big.NewInt(10000),
		Precision:         100,
		Currency:          "USD",
		Destination:       "bln_dest",
		Description:       "test transaction",
		Status:            "APPLIED",
		CreatedAt:         time.Now(),
		MetaData:          map[string]interface{}{"key": "value"},
		Hash:              "hash123",
	}

	sourceBalance := &model.Balance{
		BalanceID:             "bln_source",
		Balance:               big.NewInt(1000),
		CreditBalance:         big.NewInt(500),
		DebitBalance:          big.NewInt(500),
		InflightBalance:       big.NewInt(0),
		InflightCreditBalance: big.NewInt(0),
		InflightDebitBalance:  big.NewInt(0),
		Currency:              "USD",
		Version:               1,
	}

	destBalance := &model.Balance{
		BalanceID:             "bln_dest",
		Balance:               big.NewInt(2000),
		CreditBalance:         big.NewInt(1000),
		DebitBalance:          big.NewInt(1000),
		InflightBalance:       big.NewInt(0),
		InflightCreditBalance: big.NewInt(0),
		InflightDebitBalance:  big.NewInt(0),
		Currency:              "USD",
		Version:               1,
	}

	mock.ExpectBegin()
	mock.ExpectQuery("UPDATE blnk.balances AS b").
		WillReturnRows(sqlmock.NewRows([]string{"balance_id"}).AddRow("bln_source").AddRow("bln_dest"))
	mock.ExpectExec("INSERT INTO blnk.transactions").
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()

	result, err := ds.RecordTransactionWithBalances(ctx, txn, sourceBalance, destBalance)
	assert.NoError(t, err)
	assert.NotNil(t, result)
	assert.Equal(t, txn.TransactionID, result.TransactionID)

	err = mock.ExpectationsWereMet()
	assert.NoError(t, err)
}

func TestRecordTransactionWithBalances_BeginError(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()

	txn := &model.Transaction{
		TransactionID: "txn_123",
	}

	sourceBalance := &model.Balance{BalanceID: "bln_source"}
	destBalance := &model.Balance{BalanceID: "bln_dest"}

	mock.ExpectBegin().WillReturnError(sql.ErrConnDone)

	result, err := ds.RecordTransactionWithBalances(ctx, txn, sourceBalance, destBalance)
	assert.Error(t, err)
	assert.Nil(t, result)
	apiErr, ok := err.(apierror.APIError)
	assert.True(t, ok)
	assert.Equal(t, apierror.ErrInternalServer, apiErr.Code)
}

func TestRecordTransactionWithBalances_SourceUpdateError(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()

	txn := &model.Transaction{
		TransactionID: "txn_123",
	}

	sourceBalance := &model.Balance{
		BalanceID:             "bln_source",
		Balance:               big.NewInt(1000),
		CreditBalance:         big.NewInt(500),
		DebitBalance:          big.NewInt(500),
		InflightBalance:       big.NewInt(0),
		InflightCreditBalance: big.NewInt(0),
		InflightDebitBalance:  big.NewInt(0),
		Version:               1,
	}
	destBalance := &model.Balance{BalanceID: "bln_dest"}

	mock.ExpectBegin()
	mock.ExpectExec("UPDATE blnk.balances SET").
		WillReturnError(sql.ErrConnDone)
	mock.ExpectRollback()

	result, err := ds.RecordTransactionWithBalances(ctx, txn, sourceBalance, destBalance)
	assert.Error(t, err)
	assert.Nil(t, result)
}

func TestRecordTransactionWithBalances_CommitError(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()

	txn := &model.Transaction{
		TransactionID:     "txn_123",
		ParentTransaction: "",
		Source:            "bln_source",
		Reference:         "ref_123",
		AmountString:      "100.00",
		PreciseAmount:     big.NewInt(10000),
		Precision:         100,
		Currency:          "USD",
		Destination:       "bln_dest",
		Description:       "test transaction",
		Status:            "APPLIED",
		CreatedAt:         time.Now(),
		MetaData:          map[string]interface{}{"key": "value"},
		Hash:              "hash123",
	}

	sourceBalance := &model.Balance{
		BalanceID:             "bln_source",
		Balance:               big.NewInt(1000),
		CreditBalance:         big.NewInt(500),
		DebitBalance:          big.NewInt(500),
		InflightBalance:       big.NewInt(0),
		InflightCreditBalance: big.NewInt(0),
		InflightDebitBalance:  big.NewInt(0),
		Version:               1,
	}

	destBalance := &model.Balance{
		BalanceID:             "bln_dest",
		Balance:               big.NewInt(2000),
		CreditBalance:         big.NewInt(1000),
		DebitBalance:          big.NewInt(1000),
		InflightBalance:       big.NewInt(0),
		InflightCreditBalance: big.NewInt(0),
		InflightDebitBalance:  big.NewInt(0),
		Version:               1,
	}

	mock.ExpectBegin()
	mock.ExpectQuery("UPDATE blnk.balances AS b").
		WillReturnRows(sqlmock.NewRows([]string{"balance_id"}).AddRow("bln_source").AddRow("bln_dest"))
	mock.ExpectExec("INSERT INTO blnk.transactions").
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit().WillReturnError(sql.ErrConnDone)
	mock.ExpectRollback()

	result, err := ds.RecordTransactionWithBalances(ctx, txn, sourceBalance, destBalance)
	assert.Error(t, err)
	assert.Nil(t, result)
	apiErr, ok := err.(apierror.APIError)
	assert.True(t, ok)
	assert.Equal(t, apierror.ErrInternalServer, apiErr.Code)
}

func TestRecordTransactionsWithBalancesAndOutboxes_UsesCopyIn(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()
	now := time.Now().UTC()

	txns := []*model.Transaction{
		{
			TransactionID: "txn_1",
			Source:        "bln_source",
			Reference:     "ref_1_q",
			AmountString:  "10.00",
			PreciseAmount: big.NewInt(1000),
			Precision:     100,
			Currency:      "USD",
			Destination:   "bln_dest",
			Description:   "first",
			Status:        "APPLIED",
			CreatedAt:     now,
			MetaData:      map[string]interface{}{"batch": true},
			Hash:          "hash_1",
			EffectiveDate: &now,
		},
		{
			TransactionID:     "txn_2",
			ParentTransaction: "txn_parent",
			Source:            "bln_source",
			Reference:         "ref_2_q",
			AmountString:      "20.00",
			PreciseAmount:     big.NewInt(2000),
			Precision:         100,
			Currency:          "USD",
			Destination:       "bln_dest",
			Description:       "second",
			Status:            "APPLIED",
			CreatedAt:         now.Add(time.Second),
			MetaData:          map[string]interface{}{"batch": true},
			Hash:              "hash_2",
			EffectiveDate:     &now,
		},
	}

	sourceBalance := &model.Balance{
		BalanceID:             "bln_source",
		Balance:               big.NewInt(1000),
		CreditBalance:         big.NewInt(500),
		DebitBalance:          big.NewInt(500),
		InflightBalance:       big.NewInt(0),
		InflightCreditBalance: big.NewInt(0),
		InflightDebitBalance:  big.NewInt(0),
		Currency:              "USD",
		Version:               1,
	}

	destBalance := &model.Balance{
		BalanceID:             "bln_dest",
		Balance:               big.NewInt(2000),
		CreditBalance:         big.NewInt(1000),
		DebitBalance:          big.NewInt(1000),
		InflightBalance:       big.NewInt(0),
		InflightCreditBalance: big.NewInt(0),
		InflightDebitBalance:  big.NewInt(0),
		Currency:              "USD",
		Version:               1,
	}

	copySQL := pq.CopyInSchema(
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
	)

	mock.ExpectBegin()
	mock.ExpectQuery("UPDATE blnk.balances AS b").
		WillReturnRows(sqlmock.NewRows([]string{"balance_id"}).AddRow("bln_source").AddRow("bln_dest"))
	copyPrepare := mock.ExpectPrepare(regexp.QuoteMeta(copySQL))
	copyPrepare.ExpectExec().
		WithArgs(
			"txn_1", "", "bln_source", "ref_1_q", "10.00", "1000", float64(100), "USD", "bln_dest", "first", "APPLIED", now, sqlmock.AnyArg(), time.Time{}, "hash_1", &now, nil, nil,
		).
		WillReturnResult(sqlmock.NewResult(0, 1))
	copyPrepare.ExpectExec().
		WithArgs(
			"txn_2", "txn_parent", "bln_source", "ref_2_q", "20.00", "2000", float64(100), "USD", "bln_dest", "second", "APPLIED", now.Add(time.Second), sqlmock.AnyArg(), time.Time{}, "hash_2", &now, nil, nil,
		).
		WillReturnResult(sqlmock.NewResult(0, 1))
	copyPrepare.ExpectExec().
		WithArgs().
		WillReturnResult(sqlmock.NewResult(0, 2))
	copyPrepare.WillBeClosed()
	mock.ExpectCommit()

	result, err := ds.RecordTransactionsWithBalancesAndOutboxes(ctx, txns, sourceBalance, destBalance, nil)
	assert.NoError(t, err)
	assert.Len(t, result, 2)
	assert.Equal(t, "txn_1", result[0].TransactionID)
	assert.Equal(t, "txn_2", result[1].TransactionID)
	assert.NoError(t, mock.ExpectationsWereMet())
}

func TestRecordTransactionsWithBalancesAndOutboxes_BatchesLineageOutboxes(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	ctx := context.Background()
	now := time.Now().UTC()

	txn := &model.Transaction{
		TransactionID: "txn_1",
		Source:        "bln_source",
		Reference:     "ref_1_q",
		AmountString:  "10.00",
		PreciseAmount: big.NewInt(1000),
		Precision:     100,
		Currency:      "USD",
		Destination:   "bln_dest",
		Description:   "first",
		Status:        "APPLIED",
		CreatedAt:     now,
		MetaData:      map[string]interface{}{"batch": true},
		Hash:          "hash_1",
		EffectiveDate: &now,
	}

	sourceBalance := &model.Balance{
		BalanceID:             "bln_source",
		Balance:               big.NewInt(1000),
		CreditBalance:         big.NewInt(500),
		DebitBalance:          big.NewInt(500),
		InflightBalance:       big.NewInt(0),
		InflightCreditBalance: big.NewInt(0),
		InflightDebitBalance:  big.NewInt(0),
		Currency:              "USD",
		Version:               1,
	}

	destBalance := &model.Balance{
		BalanceID:             "bln_dest",
		Balance:               big.NewInt(2000),
		CreditBalance:         big.NewInt(1000),
		DebitBalance:          big.NewInt(1000),
		InflightBalance:       big.NewInt(0),
		InflightCreditBalance: big.NewInt(0),
		InflightDebitBalance:  big.NewInt(0),
		Currency:              "USD",
		Version:               1,
	}

	outbox := &model.LineageOutbox{
		TransactionID:        txn.TransactionID,
		SourceBalanceID:      sourceBalance.BalanceID,
		DestinationBalanceID: destBalance.BalanceID,
		Provider:             "provider",
		LineageType:          "both",
		Payload:              []byte(`{"test":true}`),
		MaxAttempts:          5,
	}

	copySQL := pq.CopyInSchema(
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
	)

	mock.ExpectBegin()
	mock.ExpectQuery("UPDATE blnk.balances AS b").
		WillReturnRows(sqlmock.NewRows([]string{"balance_id"}).AddRow("bln_source").AddRow("bln_dest"))
	copyPrepare := mock.ExpectPrepare(regexp.QuoteMeta(copySQL))
	copyPrepare.ExpectExec().
		WithArgs(
			"txn_1", "", "bln_source", "ref_1_q", "10.00", "1000", float64(100), "USD", "bln_dest", "first", "APPLIED", now, sqlmock.AnyArg(), time.Time{}, "hash_1", &now, nil, nil,
		).
		WillReturnResult(sqlmock.NewResult(0, 1))
	copyPrepare.ExpectExec().
		WithArgs().
		WillReturnResult(sqlmock.NewResult(0, 1))
	copyPrepare.WillBeClosed()
	mock.ExpectQuery("INSERT INTO blnk.lineage_outbox").
		WillReturnRows(sqlmock.NewRows([]string{"id", "transaction_id"}).AddRow(int64(1), "txn_1"))
	mock.ExpectCommit()

	result, err := ds.RecordTransactionsWithBalanceSetAndOutboxes(ctx, []*model.Transaction{txn}, []*model.Balance{sourceBalance, destBalance}, []*model.LineageOutbox{outbox})
	assert.NoError(t, err)
	assert.Len(t, result, 1)
	assert.Equal(t, int64(1), outbox.ID)
	assert.NoError(t, mock.ExpectationsWereMet())
}

func TestUpdateBalanceSet_ChunksLargeBalanceSets(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ctx := context.Background()
	mock.ExpectBegin()
	tx, err := db.BeginTx(ctx, nil)
	assert.NoError(t, err)
	defer func() { _ = tx.Rollback() }()

	balances := make([]*model.Balance, 0, maxBalancesPerUpdateChunk+1)
	firstChunkRows := sqlmock.NewRows([]string{"balance_id"})
	secondChunkRows := sqlmock.NewRows([]string{"balance_id"})

	for i := 0; i < maxBalancesPerUpdateChunk+1; i++ {
		balanceID := fmt.Sprintf("bln_%d", i)
		balances = append(balances, &model.Balance{
			BalanceID:             balanceID,
			Balance:               big.NewInt(1000),
			CreditBalance:         big.NewInt(500),
			DebitBalance:          big.NewInt(500),
			InflightBalance:       big.NewInt(0),
			InflightCreditBalance: big.NewInt(0),
			InflightDebitBalance:  big.NewInt(0),
			Currency:              "USD",
			LedgerID:              "ldg_1",
			CreatedAt:             time.Unix(1700000000, 0).UTC(),
			Version:               1,
		})

		if i < maxBalancesPerUpdateChunk {
			firstChunkRows.AddRow(balanceID)
		} else {
			secondChunkRows.AddRow(balanceID)
		}
	}

	mock.ExpectQuery("UPDATE blnk.balances AS b").
		WillReturnRows(firstChunkRows)
	mock.ExpectQuery("UPDATE blnk.balances AS b").
		WillReturnRows(secondChunkRows)
	mock.ExpectCommit()

	err = updateBalanceSet(ctx, tx, balances)
	assert.NoError(t, err)
	for _, balance := range balances {
		assert.Equal(t, int64(2), balance.Version)
	}
	assert.NoError(t, tx.Commit())
	assert.NoError(t, mock.ExpectationsWereMet())
}

func TestUpdateBalanceSet_ReturnsConflictWhenAChunkMissesABalance(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.NoError(t, err)
	defer func() { _ = db.Close() }()

	ctx := context.Background()
	mock.ExpectBegin()
	tx, err := db.BeginTx(ctx, nil)
	assert.NoError(t, err)
	defer func() { _ = tx.Rollback() }()

	balances := make([]*model.Balance, 0, maxBalancesPerUpdateChunk+1)
	firstChunkRows := sqlmock.NewRows([]string{"balance_id"})
	secondChunkRows := sqlmock.NewRows([]string{"balance_id"})

	for i := 0; i < maxBalancesPerUpdateChunk+1; i++ {
		balanceID := fmt.Sprintf("bln_%d", i)
		balances = append(balances, &model.Balance{
			BalanceID:             balanceID,
			Balance:               big.NewInt(1000),
			CreditBalance:         big.NewInt(500),
			DebitBalance:          big.NewInt(500),
			InflightBalance:       big.NewInt(0),
			InflightCreditBalance: big.NewInt(0),
			InflightDebitBalance:  big.NewInt(0),
			Currency:              "USD",
			LedgerID:              "ldg_1",
			CreatedAt:             time.Unix(1700000000, 0).UTC(),
			Version:               1,
		})

		if i < maxBalancesPerUpdateChunk {
			firstChunkRows.AddRow(balanceID)
		}
	}

	mock.ExpectQuery("UPDATE blnk.balances AS b").
		WillReturnRows(firstChunkRows)
	mock.ExpectQuery("UPDATE blnk.balances AS b").
		WillReturnRows(secondChunkRows)
	mock.ExpectRollback()

	err = updateBalanceSet(ctx, tx, balances)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "Optimistic locking failure")

	for _, balance := range balances {
		assert.Equal(t, int64(1), balance.Version)
	}

	assert.NoError(t, tx.Rollback())
	assert.NoError(t, mock.ExpectationsWereMet())
}

func TestGetQueuedTransactionsForCoalescing_PreservesEffectiveDate(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	now := time.Now().UTC()
	threeDaysAgo := now.Add(-72 * time.Hour)
	oneHourAgo := now.Add(-time.Hour)

	rows := sqlmock.NewRows([]string{"transaction_id", "parent_transaction", "source", "reference", "amount", "precise_amount", "precision", "currency", "destination", "description", "status", "created_at", "meta_data", "scheduled_for", "hash", "effective_date", "inflight_expiry_date", "inflight_commit_date"}).
		AddRow("txn_backdated", "txn_parent_1", "bln_src", "ref_backdated", 10.0, "1000", 100.0, "USD", "bln_dest", "", "QUEUED", now, []byte(`{}`), time.Time{}, "hash_1", threeDaysAgo, time.Time{}, time.Time{}).
		AddRow("txn_default", "txn_parent_2", "bln_src", "ref_default", 20.0, "2000", 100.0, "USD", "bln_dest", "", "QUEUED", now, []byte(`{}`), time.Time{}, "hash_2", nil, time.Time{}, time.Time{})

	mock.ExpectQuery(regexp.QuoteMeta("SELECT transaction_id, parent_transaction, source, reference, amount, precise_amount, precision, currency, destination, description, status, created_at, meta_data, scheduled_for, hash, effective_date")).
		WithArgs("bln_src", "bln_dest", "USD", "txn_leader", oneHourAgo, 9).
		WillReturnRows(rows)

	transactions, err := ds.GetQueuedTransactionsForCoalescing(context.Background(), "bln_src", "bln_dest", "USD", "txn_leader", oneHourAgo, 9)
	assert.NoError(t, err)
	assert.Len(t, transactions, 2)
	if assert.NotNil(t, transactions[0].EffectiveDate, "queued lookup dropped effective_date") {
		assert.True(t, transactions[0].EffectiveDate.Equal(threeDaysAgo), "expected effective_date %v, got %v", threeDaysAgo, transactions[0].EffectiveDate)
	}
	assert.Nil(t, transactions[1].EffectiveDate, "NULL effective_date must stay nil")

	assert.NoError(t, mock.ExpectationsWereMet())
}

func TestGetQueuedTransactionsForSourceCoalescing_PreservesEffectiveDate(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	now := time.Now().UTC()
	threeDaysAgo := now.Add(-72 * time.Hour)
	theLastHour := now.Add(-time.Hour)

	rows := sqlmock.NewRows([]string{"transaction_id", "parent_transaction", "source", "reference", "amount", "precise_amount", "precision", "currency", "destination", "description", "status", "created_at", "meta_data", "scheduled_for", "hash", "effective_date", "inflight_expiry_date", "inflight_commit_date"}).
		AddRow("txn_backdated", "txn_parent_1", "bln_src", "ref_backdated", 10.0, "1000", 100.0, "USD", "bln_dest", "", "QUEUED", now, []byte(`{}`), time.Time{}, "hash_1", threeDaysAgo, time.Time{}, time.Time{}).
		AddRow("txn_default", "txn_parent_2", "bln_src", "ref_default", 20.0, "2000", 100.0, "USD", "bln_dest", "", "QUEUED", now, []byte(`{}`), time.Time{}, "hash_2", nil, time.Time{}, time.Time{})

	mock.ExpectQuery(regexp.QuoteMeta("SELECT transaction_id, parent_transaction, source, reference, amount, precise_amount, precision, currency, destination, description, status, created_at, meta_data, scheduled_for, hash, effective_date")).
		WithArgs("bln_src", "USD", "txn_leader", theLastHour, 9).
		WillReturnRows(rows)

	transactions, err := ds.GetQueuedTransactionsForSourceCoalescing(context.Background(), "bln_src", "USD", "txn_leader", theLastHour, 9)
	assert.NoError(t, err)
	assert.Len(t, transactions, 2)
	if assert.NotNil(t, transactions[0].EffectiveDate, "queued lookup dropped effective_date") {
		assert.True(t, transactions[0].EffectiveDate.Equal(threeDaysAgo), "expected effective_date %v, got %v", threeDaysAgo, transactions[0].EffectiveDate)
	}
	assert.Nil(t, transactions[1].EffectiveDate, "NULL effective_date must stay nil")

	assert.NoError(t, mock.ExpectationsWereMet())
}

func TestGetQueuedTransactionsForDestinationCoalescing_PreservesEffectiveDate(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	now := time.Now().UTC()
	threeDaysAgo := now.Add(-72 * time.Hour)
	theLastHour := now.Add(-time.Hour)

	rows := sqlmock.NewRows([]string{"transaction_id", "parent_transaction", "source", "reference", "amount", "precise_amount", "precision", "currency", "destination", "description", "status", "created_at", "meta_data", "scheduled_for", "hash", "effective_date", "inflight_expiry_date", "inflight_commit_date"}).
		AddRow("txn_backdated", "txn_parent_1", "bln_src", "ref_backdated", 10.0, "1000", 100.0, "USD", "bln_dest", "", "QUEUED", now, []byte(`{}`), time.Time{}, "hash_1", threeDaysAgo, time.Time{}, time.Time{}).
		AddRow("txn_default", "txn_parent_2", "bln_src", "ref_default", 20.0, "2000", 100.0, "USD", "bln_dest", "", "QUEUED", now, []byte(`{}`), time.Time{}, "hash_2", nil, time.Time{}, time.Time{})

	mock.ExpectQuery(regexp.QuoteMeta("SELECT transaction_id, parent_transaction, source, reference, amount, precise_amount, precision, currency, destination, description, status, created_at, meta_data, scheduled_for, hash, effective_date")).
		WithArgs("bln_dest", "USD", "txn_leader", theLastHour, 9).
		WillReturnRows(rows)

	transactions, err := ds.GetQueuedTransactionsForDestinationCoalescing(context.Background(), "bln_dest", "USD", "txn_leader", theLastHour, 9)
	assert.NoError(t, err)
	assert.Len(t, transactions, 2)
	if assert.NotNil(t, transactions[0].EffectiveDate, "queued lookup dropped effective_date") {
		assert.True(t, transactions[0].EffectiveDate.Equal(threeDaysAgo), "expected effective_date %v, got %v", threeDaysAgo, transactions[0].EffectiveDate)
	}
	assert.Nil(t, transactions[1].EffectiveDate, "NULL effective_date must stay nil")

	assert.NoError(t, mock.ExpectationsWereMet())
}

func TestQueuedTransactionHasChild(t *testing.T) {
	for _, exists := range []bool{true, false} {
		t.Run(fmt.Sprintf("exists=%t", exists), func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer func() { _ = db.Close() }()

			ds := Datasource{Conn: db}
			mock.ExpectQuery(regexp.QuoteMeta("WHERE child.parent_transaction = $1")).
				WithArgs("txn_queued").
				WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(exists))

			got, err := ds.QueuedTransactionHasChild(context.Background(), "txn_queued")
			assert.NoError(t, err)
			assert.Equal(t, exists, got)
			assert.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestQueuedTransactionHasChild_QueryError(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	mock.ExpectQuery(regexp.QuoteMeta("WHERE child.parent_transaction = $1")).
		WithArgs("txn_queued").
		WillReturnError(errors.New("connection reset"))

	got, err := ds.QueuedTransactionHasChild(context.Background(), "txn_queued")
	assert.Error(t, err)
	assert.False(t, got)
	assert.NoError(t, mock.ExpectationsWereMet())
}

func TestGetStuckQueuedTransactions_PreservesEffectiveDate(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	now := time.Now().UTC()
	threeDaysAgo := now.Add(-72 * time.Hour)

	rows := sqlmock.NewRows([]string{"transaction_id", "parent_transaction", "source", "reference", "amount", "precise_amount", "precision", "currency", "destination", "description", "status", "created_at", "meta_data", "scheduled_for", "hash", "effective_date", "inflight_expiry_date", "inflight_commit_date", "stuck_since"}).
		AddRow("txn_backdated", "txn_parent_1", "bln_src", "ref_backdated", 10.0, "1000", 100.0, "USD", "bln_dest", "", "QUEUED", now, []byte(`{}`), time.Time{}, "hash_1", threeDaysAgo, time.Time{}, time.Time{}, now).
		AddRow("txn_default", "txn_parent_2", "bln_src", "ref_default", 20.0, "2000", 100.0, "USD", "bln_dest", "", "QUEUED", now, []byte(`{}`), time.Time{}, "hash_2", nil, time.Time{}, time.Time{}, now)

	mock.ExpectQuery(regexp.QuoteMeta(stuckTransactionColumns)).
		WillReturnRows(rows)

	transactions, err := ds.GetStuckQueuedTransactions(context.Background(), 2*time.Hour, nil, 100)
	assert.NoError(t, err)
	assert.Len(t, transactions, 2)
	if assert.NotNil(t, transactions[0].EffectiveDate, "queued lookup dropped effective_date") {
		assert.True(t, transactions[0].EffectiveDate.Equal(threeDaysAgo), "expected effective_date %v, got %v", threeDaysAgo, transactions[0].EffectiveDate)
	}
	assert.Nil(t, transactions[1].EffectiveDate, "NULL effective_date must stay nil")

	assert.NoError(t, mock.ExpectationsWereMet())
}

func TestGetTransactionsByShadowFor_PreservesEffectiveDate(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	ds := Datasource{Conn: db}
	now := time.Now().UTC()
	threeDaysAgo := now.Add(-72 * time.Hour)
	metaDataJSON := []byte(`{"_shadow_for":"txn_parent"}`)

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT transaction_id, source, reference, amount, precise_amount, "precision", currency, destination, description, status, created_at, meta_data, scheduled_for, hash, effective_date
		FROM blnk.transactions
		WHERE meta_data->>'_shadow_for' = $1
		ORDER BY created_at ASC`)).
		WithArgs("txn_parent").
		WillReturnRows(sqlmock.NewRows([]string{"transaction_id", "source", "reference", "amount", "precise_amount", "precision", "currency", "destination", "description", "status", "created_at", "meta_data", "scheduled_for", "hash", "effective_date"}).
			AddRow("txn_shadow_1", "bln_src", "ref_shadow_1", 10.0, "1000", 100.0, "USD", "bln_shadow", "", "INFLIGHT", now, metaDataJSON, time.Time{}, "hash_1", threeDaysAgo).
			AddRow("txn_shadow_2", "bln_src", "ref_shadow_2", 20.0, "2000", 100.0, "USD", "bln_shadow", "", "INFLIGHT", now, metaDataJSON, time.Time{}, "hash_2", nil))

	transactions, err := ds.GetTransactionsByShadowFor(context.Background(), "txn_parent")
	require.NoError(t, err)
	require.Len(t, transactions, 2)
	if assert.NotNil(t, transactions[0].EffectiveDate, "shadow lookup dropped effective_date") {
		assert.True(t, transactions[0].EffectiveDate.Equal(threeDaysAgo), "expected effective_date %v, got %v", threeDaysAgo, transactions[0].EffectiveDate)
	}
	assert.Nil(t, transactions[1].EffectiveDate, "NULL effective_date must stay nil")

	assert.NoError(t, mock.ExpectationsWereMet())
}

func TestDirectSplitLookupUsesLiteralPrefix(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()
	ds := Datasource{Conn: db}
	for _, found := range []bool{true, false} {
		mock.ExpectQuery(`SELECT EXISTS .*starts_with\(leg.reference, \$1\)`).WithArgs("a%_b-").
			WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(found))
		got, err := ds.HasDirectSplit(t.Context(), "a%_b")
		require.NoError(t, err)
		require.Equal(t, found, got)
	}
	mock.ExpectQuery("SELECT EXISTS").WillReturnError(sql.ErrConnDone)
	_, err = ds.HasDirectSplit(t.Context(), "a%_b")
	require.ErrorIs(t, err, sql.ErrConnDone)
	require.NoError(t, mock.ExpectationsWereMet())
}
