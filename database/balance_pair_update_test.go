package database

import (
	"context"
	"database/sql"
	"errors"
	"math/big"
	"regexp"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/blnkfinance/blnk/internal/apierror"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func pairBalance(id string, version int64) *model.Balance {
	return &model.Balance{BalanceID: id, Balance: big.NewInt(1), CreditBalance: big.NewInt(1), DebitBalance: big.NewInt(0),
		InflightBalance: big.NewInt(0), InflightCreditBalance: big.NewInt(0), InflightDebitBalance: big.NewInt(0), Version: version}
}

func beginPairTx(t *testing.T) (*sql.Tx, sqlmock.Sqlmock, func()) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	mock.ExpectBegin()
	tx, err := db.Begin()
	require.NoError(t, err)
	return tx, mock, func() { _ = db.Close() }
}

func TestUpdateBalancePair_OneStatementInBalanceIDOrder(t *testing.T) {
	tx, mock, done := beginPairTx(t)
	defer done()
	src, dst := pairBalance("bln_b", 4), pairBalance("bln_a", 9)
	mock.ExpectQuery(regexp.QuoteMeta("UPDATE blnk.balances AS b")).
		WithArgs("bln_a", "1", "1", "0", "0", "0", "0", "", sqlmock.AnyArg(), int64(9), int64(0),
			"bln_b", "1", "1", "0", "0", "0", "0", "", sqlmock.AnyArg(), int64(4), int64(0)).
		WillReturnRows(sqlmock.NewRows([]string{"balance_id"}).AddRow("bln_a").AddRow("bln_b"))

	require.NoError(t, updateBalancePair(context.Background(), tx, src, dst))
	assert.Equal(t, int64(5), src.Version)
	assert.Equal(t, int64(10), dst.Version)
	assert.NoError(t, mock.ExpectationsWereMet())
}

func TestUpdateBalancePair_StaleVersionIsAConflict(t *testing.T) {
	tx, mock, done := beginPairTx(t)
	defer done()
	src, dst := pairBalance("bln_a", 1), pairBalance("bln_b", 1)
	mock.ExpectQuery(regexp.QuoteMeta("UPDATE blnk.balances AS b")).
		WillReturnRows(sqlmock.NewRows([]string{"balance_id"}).AddRow("bln_a"))

	err := updateBalancePair(context.Background(), tx, src, dst)
	var apiErr apierror.APIError
	require.True(t, errors.As(err, &apiErr))
	assert.Equal(t, apierror.ErrConflict, apiErr.Code)
	assert.Equal(t, int64(1), src.Version, "versions only move after both rows are written")
	assert.Equal(t, int64(1), dst.Version)
}

func TestUpdateBalancePair_SameBalanceKeepsSequentialUpdates(t *testing.T) {
	tx, mock, done := beginPairTx(t)
	defer done()
	src, dst := pairBalance("bln_a", 1), pairBalance("bln_a", 2)
	mock.ExpectExec("UPDATE blnk.balances").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec("UPDATE blnk.balances").WillReturnResult(sqlmock.NewResult(0, 1))

	require.NoError(t, updateBalancePair(context.Background(), tx, src, dst))
	assert.Equal(t, int64(2), src.Version)
	assert.Equal(t, int64(3), dst.Version)
	assert.NoError(t, mock.ExpectationsWereMet())
}
