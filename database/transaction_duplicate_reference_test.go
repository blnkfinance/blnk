package database

import (
	"context"
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/blnkfinance/blnk/internal/apierror"
	"github.com/blnkfinance/blnk/model"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

// A single-leg posting whose reference is already used reports the duplicate
// reference, as the batched COPY path does, so the race recovery can recognise
// it.
func TestRecordPostingReportsDuplicateReference(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	txn, balances, outbox := atomicFailureFixture()
	duplicate := &pq.Error{
		Severity:   "ERROR",
		Code:       "23505",
		Message:    "duplicate key value violates unique constraint",
		Constraint: "transactions_reference_key",
	}

	mock.ExpectBegin()
	mock.ExpectQuery("UPDATE blnk.balances AS b").
		WillReturnRows(sqlmock.NewRows([]string{"balance_id"}).AddRow(balances[0].BalanceID).AddRow(balances[1].BalanceID))
	mock.ExpectExec("INSERT INTO blnk.transactions").WillReturnError(duplicate)
	mock.ExpectRollback()

	err = (Datasource{Conn: db}).RecordPosting(context.Background(),
		[]*model.Transaction{txn}, nil, balances, []*model.LineageOutbox{outbox})
	require.Error(t, err)

	var apiErr apierror.APIError
	require.True(t, errors.As(err, &apiErr))
	require.Equal(t, apierror.ErrTxnDuplicateReference, apiErr.Code)
	require.NoError(t, mock.ExpectationsWereMet())
}
