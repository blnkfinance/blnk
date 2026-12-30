package model

import (
	"database/sql"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestPrecisionLookupCachesOnlyKnownScales(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()
	id := GenerateUUIDWithSuffix("txn")
	const query = `SELECT precision .* ORDER BY \(transaction_id = \$1\) DESC LIMIT 1`
	for _, result := range []*sqlmock.Rows{sqlmock.NewRows([]string{"precision"}), sqlmock.NewRows([]string{"precision"}).AddRow(0)} {
		mock.ExpectQuery(query).WithArgs(id).WillReturnRows(result)
		_, found, err := LookupTransactionPrecision(t.Context(), db, id)
		require.NoError(t, err)
		require.False(t, found)
	}
	mock.ExpectQuery(query).WithArgs(id).WillReturnError(sql.ErrConnDone)
	_, found, err := LookupTransactionPrecision(t.Context(), db, id)
	require.ErrorIs(t, err, sql.ErrConnDone)
	require.False(t, found)
	mock.ExpectQuery(query).WithArgs(id).WillReturnRows(sqlmock.NewRows([]string{"precision"}).AddRow(100))
	for range 2 {
		scale, found, err := LookupTransactionPrecision(t.Context(), db, id)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, 100.0, scale)
	}
	require.NoError(t, mock.ExpectationsWereMet())
}
