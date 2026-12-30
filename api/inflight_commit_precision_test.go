package api

import (
	"database/sql"
	"encoding/json"
	"math/big"
	"net/http"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	apimodel "github.com/blnkfinance/blnk/api/model"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestInflightAmountPreservesFullCommitSentinel(t *testing.T) {
	for _, tc := range []struct {
		name          string
		amount        float64
		precise       *big.Int
		want          int64
		roundedToZero bool
	}{
		{"literal zero", 0, nil, 0, false},
		{"precise wins", 0.001, big.NewInt(7), 7, false},
		{"partial cent", 0.001, nil, 0, true},
		{"negative partial cent", -0.001, nil, 0, true},
		{"half cent inexact", 0.005, nil, 0, true},
		{"one cent", 0.01, nil, 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer func() { _ = db.Close() }()
			id := model.GenerateUUIDWithSuffix("txn")
			if tc.precise == nil && tc.amount != 0 {
				mock.ExpectQuery("SELECT precision").WithArgs(id).
					WillReturnRows(sqlmock.NewRows([]string{"precision"}).AddRow(100))
			}
			units, err := (Api{}).inflightAmount(t.Context(), db, id, "commit", tc.amount, tc.precise)
			if tc.roundedToZero {
				require.Error(t, err)
				require.Nil(t, units)
			} else {
				require.NoError(t, err)
				require.Equal(t, big.NewInt(tc.want), units)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

// An explicit nonzero amount that rounds to zero must never select the
// full-remaining settlement requested by an omitted amount or literal zero.
func TestInflightCommitBelowMinorUnit(t *testing.T) {
	for _, tc := range []struct {
		name            string
		amount          float64
		direct, preview bool
	}{
		{"direct", 0.001, true, false},
		{"negative", -0.001, true, false},
		{"queued", 0.001, false, false},
		{"preview", 0.001, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newInflightReferenceFixture(t)
			rec := f.update(map[string]interface{}{
				"status": "commit", "amount": tc.amount, "skip_queue": tc.direct, "dry_run": tc.preview,
			})
			assert.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
			assert.Equal(t, "TXN_INVALID_AMOUNT", errorCode(decodeResponse(t, rec)))
			f.assertBalances(t, "0", "0", "after rejected partial commit")

			// A rejected request must not reserve the queued action slot.
			if tc.name == "queued" {
				assertQueuedInflightCommitAccepted(t, f.router, f.holdID)
			}
		})
	}
}

func TestBulkInflightCommitBelowMinorUnit(t *testing.T) {
	for _, mode := range []string{"direct", "queued", "preview"} {
		t.Run(mode, func(t *testing.T) {
			f := newInflightReferenceFixture(t)
			other := createInflightForBulk(t, f.router, f.src, f.dst, "USD", 10)
			rec := doJSON(f.router, http.MethodPost, "/transactions/inflight/bulk/commit", apimodel.BulkInflightCommitRequest{
				DryRun: mode == "preview", SkipQueue: mode == "direct",
				Transactions: []apimodel.BulkInflightCommitItem{
					{TransactionID: f.holdID, Amount: 0.001},
					{TransactionID: other, Amount: 0.01},
				},
			})
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			if mode == "preview" {
				var preview model.BulkTransactionPreview
				require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &preview))
				require.Len(t, preview.Results, 2)
				assert.False(t, preview.WouldApply)
				assert.False(t, preview.Results[0].WouldApply)
				require.NotNil(t, preview.Results[0].Rejection)
				assert.Equal(t, "TXN_INVALID_AMOUNT", preview.Results[0].Rejection.Code)
				assert.Equal(t, "1", preview.Results[1].PreciseAmount)
				f.assertBalances(t, "0", "0", "after preview")
				return
			}
			var resp apimodel.BulkInflightResponse
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
			require.Len(t, resp.Results, 2)
			assert.Equal(t, 1, resp.Failed)
			assert.Equal(t, 1, resp.Succeeded)
			assert.Equal(t, f.holdID, resp.Results[0].TransactionID)
			assert.Equal(t, "INVALID_AMOUNT", resp.Results[0].Code)
			assert.Equal(t, other, resp.Results[1].TransactionID)
			if mode == "direct" {
				f.assertBalances(t, "-1", "1", "only valid partial commit moved funds")
			} else {
				assert.Equal(t, "QUEUED", resp.Results[1].Code)
				assertQueuedInflightCommitAccepted(t, f.router, f.holdID)
			}
		})
	}
}

func TestInflightParentPartialCommitRequiresCommonPrecision(t *testing.T) {
	f1 := newInflightReferenceFixture(t)
	ledger, err := f1.b.CreateLedger(model.Ledger{Name: model.GenerateUUIDWithSuffix("ledger")})
	require.NoError(t, err)
	src2, err := f1.b.CreateBalance(t.Context(), model.Balance{LedgerID: ledger.LedgerID, Currency: "USD"})
	require.NoError(t, err)
	dst2, err := f1.b.CreateBalance(t.Context(), model.Balance{LedgerID: ledger.LedgerID, Currency: "USD"})
	require.NoError(t, err)
	parent := model.GenerateUUIDWithSuffix("bulk")
	for _, pair := range []struct {
		src, dst string
		scale    float64
	}{
		{f1.src, f1.dst, 100},
		{src2.BalanceID, dst2.BalanceID, 1000},
	} {
		_, err := f1.b.QueueTransaction(t.Context(), &model.Transaction{
			ParentTransaction: parent, Reference: model.GenerateUUIDWithSuffix("ref"),
			Source: pair.src, Destination: pair.dst, Currency: "USD", Amount: 100, Precision: pair.scale,
			Inflight: true, SkipQueue: true, AllowOverdraft: true,
		})
		require.NoError(t, err)
	}
	for _, mode := range []string{"direct", "queued", "preview"} {
		rec := doJSON(f1.router, http.MethodPut, "/transactions/inflight/"+parent, map[string]interface{}{
			"status": "commit", "amount": 1, "skip_queue": mode == "direct", "dry_run": mode == "preview",
		})
		assert.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
		assert.Equal(t, "TXN_INVALID_AMOUNT", errorCode(decodeResponse(t, rec)))
	}
	f1.assertBalances(t, "0", "0", "after ambiguous decimal settlement on 100-scale pair")
	bSrc2, err := f1.b.GetBalanceByID(t.Context(), src2.BalanceID, nil, false)
	require.NoError(t, err)
	bDst2, err := f1.b.GetBalanceByID(t.Context(), dst2.BalanceID, nil, false)
	require.NoError(t, err)
	assert.Equal(t, "0", bSrc2.Balance.String())
	assert.Equal(t, "0", bDst2.Balance.String())
	// An explicit number of minor units is unambiguous for every leg.
	rec := doJSON(f1.router, http.MethodPut, "/transactions/inflight/"+parent, map[string]interface{}{
		"status": "commit", "precise_amount": 1, "skip_queue": true,
	})
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	f1.assertBalances(t, "-1", "1", "after one minor unit on 100-scale pair")
	bSrc2, err = f1.b.GetBalanceByID(t.Context(), src2.BalanceID, nil, false)
	require.NoError(t, err)
	bDst2, err = f1.b.GetBalanceByID(t.Context(), dst2.BalanceID, nil, false)
	require.NoError(t, err)
	assert.Equal(t, "-1", bSrc2.Balance.String())
	assert.Equal(t, "1", bDst2.Balance.String())
}

func TestPartialCommitNeedsKnownPrecision(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()
	id := model.GenerateUUIDWithSuffix("txn")
	mock.ExpectQuery("SELECT precision").WithArgs(id).WillReturnError(sql.ErrConnDone)
	units, err := (Api{}).inflightAmount(t.Context(), db, id, "commit", 1, nil)
	assert.ErrorIs(t, err, sql.ErrConnDone)
	assert.Nil(t, units, "a failed lookup must not convert one major unit into one minor unit")
	require.NoError(t, mock.ExpectationsWereMet())
}
