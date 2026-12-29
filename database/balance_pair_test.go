package database

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/blnkfinance/blnk/internal/apierror"
	"github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var balancePairCols = []string{"balance_id", "indicator", "currency", "ledger_id", "balance", "credit_balance", "debit_balance", "inflight_balance", "inflight_credit_balance", "inflight_debit_balance", "created_at", "version", "track_fund_lineage", "allocation_strategy", "identity_id", "meta_data", "precision", "has_monitors"}

func TestGetBalancePairLite_OneQueryBothBalances(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()
	ds := Datasource{Conn: db}
	now := time.Now()
	mock.ExpectQuery("WHERE b.balance_id = ANY").WithArgs(pq.Array([]string{"bln_src", "bln_dst"})).
		WillReturnRows(sqlmock.NewRows(balancePairCols).
			AddRow("bln_dst", nil, "USD", "ldg", "5", "5", "0", "0", "0", "0", now, 3, false, "FIFO", "", nil, 100, false).
			AddRow("bln_src", "@world", "USD", "ldg", "-5", "0", "5", "0", "0", "0", now, 7, true, "LIFO", "idt", []byte(`{"k":"v"}`), 100, false))
	src, dst, err := ds.GetBalancePairLite(context.Background(), "bln_src", "bln_dst")
	require.NoError(t, err)
	assert.Equal(t, "bln_src", src.BalanceID)
	assert.Equal(t, "@world", src.Indicator)
	assert.Equal(t, "-5", src.Balance.String())
	assert.Equal(t, int64(7), src.Version)
	assert.Equal(t, "LIFO", src.AllocationStrategy)
	assert.Equal(t, "v", src.MetaData["k"])
	assert.Equal(t, "bln_dst", dst.BalanceID)
	assert.Equal(t, "5", dst.CreditBalance.String())
	assert.Equal(t, int64(3), dst.Version)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestGetBalancePairLite_SameBalanceGivesTwoObjects(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()
	ds := Datasource{Conn: db}
	mock.ExpectQuery("WHERE b.balance_id = ANY").
		WillReturnRows(sqlmock.NewRows(balancePairCols).
			AddRow("bln_a", nil, "USD", "ldg", "1", "1", "0", "0", "0", "0", time.Now(), 1, false, "FIFO", "", []byte(`{"x":1}`), 100, false))
	src, dst, err := ds.GetBalancePairLite(context.Background(), "bln_a", "bln_a")
	require.NoError(t, err)
	require.NotSame(t, src, dst)
	src.MetaData["x"] = 2
	assert.Equal(t, float64(1), dst.MetaData["x"])
}

func TestGetBalancePairLite_MissingReportsSourceFirst(t *testing.T) {
	for _, tc := range []struct {
		name string
		rows *sqlmock.Rows
		want string
	}{
		{"both missing", sqlmock.NewRows(balancePairCols), "bln_src"},
		{"destination missing", sqlmock.NewRows(balancePairCols).AddRow("bln_src", nil, "USD", "ldg", "0", "0", "0", "0", "0", "0", time.Now(), 1, false, "FIFO", "", nil, 0, false), "bln_dst"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer func() { _ = db.Close() }()
			mock.ExpectQuery("WHERE b.balance_id = ANY").WillReturnRows(tc.rows)
			_, _, err = Datasource{Conn: db}.GetBalancePairLite(context.Background(), "bln_src", "bln_dst")
			var apiErr apierror.APIError
			require.True(t, errors.As(err, &apiErr), "%v", err)
			assert.Equal(t, apierror.ErrBalNotFound, apiErr.Code)
			assert.Contains(t, apiErr.Message, tc.want)
		})
	}
}
