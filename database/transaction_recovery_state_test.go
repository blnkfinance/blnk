package database

import (
	"context"
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestBatchHasRejectedTransactionPropagatesAuthoritativeState(t *testing.T) {
	for _, rejected := range []bool{false, true} {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		mock.ExpectQuery("SELECT EXISTS").WithArgs("bulk_test").
			WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(rejected))
		got, err := (Datasource{Conn: db}).BatchHasRejectedTransaction(context.Background(), "bulk_test")
		require.NoError(t, err)
		require.Equal(t, rejected, got)
		require.NoError(t, mock.ExpectationsWereMet())
	}
}

func TestBatchHasRejectedTransactionReadFailureIsNotHealthyState(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	failure := errors.New("database unavailable")
	mock.ExpectQuery("SELECT EXISTS").WithArgs("bulk_test").WillReturnError(failure)
	got, err := (Datasource{Conn: db}).BatchHasRejectedTransaction(context.Background(), "bulk_test")
	require.ErrorIs(t, err, failure)
	require.False(t, got)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPendingAtomicBatchLookupDistinguishesNoWorkFromFailure(t *testing.T) {
	failure := errors.New("database unavailable")
	for _, lookupErr := range []error{nil, failure} {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		lookup := mock.ExpectQuery("SELECT t.transaction_id").WithArgs("bulk_test")
		if lookupErr != nil {
			lookup.WillReturnError(lookupErr)
		} else {
			lookup.WillReturnRows(sqlmock.NewRows([]string{"transaction_id"}))
		}
		pending, err := (Datasource{Conn: db}).GetPendingAtomicBatchTransactions(context.Background(), "bulk_test")
		require.Empty(t, pending)
		require.ErrorIs(t, err, lookupErr, "an unreadable batch must not be mistaken for completed work")
		require.NoError(t, mock.ExpectationsWereMet())
	}
}
