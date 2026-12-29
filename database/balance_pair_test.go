package database

import (
	"context"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var balancePairCols = []string{"balance_id", "indicator", "currency", "ledger_id", "balance", "credit_balance", "debit_balance", "inflight_balance", "inflight_credit_balance", "inflight_debit_balance", "created_at", "version", "track_fund_lineage", "allocation_strategy", "identity_id", "meta_data", "precision", "has_monitors"}

func TestGetBalancesByIDsLite_ReadsEveryColumn(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()
	ds := Datasource{Conn: db}
	now := time.Now()
	mock.ExpectQuery("WHERE b.balance_id = ANY").WithArgs(pq.Array([]string{"bln_src", "bln_dst"})).
		WillReturnRows(sqlmock.NewRows(balancePairCols).
			AddRow("bln_dst", nil, "USD", "ldg", "5", "5", "0", "0", "0", "0", now, 3, false, "FIFO", "", nil, 100, false).
			AddRow("bln_src", "@world", "USD", "ldg", "-5", "0", "5", "0", "0", "0", now, 7, true, "LIFO", "idt", []byte(`{"k":"v"}`), 100, false))
	balances, err := ds.GetBalancesByIDsLite(context.Background(), []string{"bln_src", "bln_dst"})
	require.NoError(t, err)
	src, dst := balances["bln_src"], balances["bln_dst"]
	assert.True(t, src.MonitorsLoaded && !src.HasMonitors)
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
