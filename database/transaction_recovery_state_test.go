package database

import (
	"context"
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/blnkfinance/blnk/internal/apierror"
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
	for _, stage := range []string{"empty", "lookup failure", "original read failure"} {
		t.Run(stage, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			failure := errors.New("database unavailable")
			lookup := mock.ExpectQuery("SELECT t.transaction_id FROM blnk.transactions t").WithArgs("bulk_test")
			switch stage {
			case "empty":
				lookup.WillReturnRows(sqlmock.NewRows([]string{"transaction_id"}))
			case "lookup failure":
				lookup.WillReturnError(failure)
			case "original read failure":
				lookup.WillReturnRows(sqlmock.NewRows([]string{"transaction_id"}).AddRow("queued"))
				mock.ExpectQuery("SELECT transaction_id, source").WithArgs("queued").WillReturnError(failure)
			}
			original, err := (Datasource{Conn: db}).GetPendingAtomicBatchTransaction(context.Background(), "bulk_test")
			require.Nil(t, original)
			if stage == "empty" {
				require.NoError(t, err)
			} else if stage == "original read failure" {
				var apiErr apierror.APIError
				require.ErrorAs(t, err, &apiErr)
				require.Equal(t, failure, apiErr.Details)
			} else {
				require.ErrorIs(t, err, failure, "an unreadable batch must not be mistaken for completed work")
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
