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

package api

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	model2 "github.com/blnkfinance/blnk/api/model"
	"github.com/blnkfinance/blnk/internal/request"
	"github.com/blnkfinance/blnk/model"
)

func TestTransactionPrecisionCheck(t *testing.T) {
	router, b, err := setupRouter()
	require.NoError(t, err)
	f := newCurrencyFixture(t, b) // usdSource is held at precision 100

	for _, skipQueue := range []bool{false, true} {
		mismatch := currencyTxn(f.usdSource, f.usdDest, "USD", skipQueue)
		mismatch.Precision = 1000
		var out apiErrorBody
		assert.Equal(t, http.StatusBadRequest, postJSON(t, router, "/transactions", mismatch, &out))
		assert.Equal(t, "TXN_PRECISION_MISMATCH", out.ErrorDetail.Code)
		assert.Contains(t, out.ErrorDetail.Message, "transaction is 1000 but source balance "+f.usdSource+" is 100")
		requireNoTransaction(t, b, mismatch.Reference)

		inexact := currencyTxn(f.usdSource, f.usdDest, "USD", skipQueue)
		inexact.Amount, inexact.Precision = 10.50, 0
		out = apiErrorBody{}
		assert.Equal(t, http.StatusBadRequest, postJSON(t, router, "/transactions", inexact, &out))
		assert.Contains(t, out.ErrorDetail.Message, "10.5 is not a whole number of minor units at precision 1")
		requireNoTransaction(t, b, inexact.Reference)
	}

	dryRun := currencyTxn(f.usdSource, f.usdDest, "USD", true)
	dryRun.Precision, dryRun.DryRun = 1000, true
	var preview model.TransactionPreview
	assert.Equal(t, http.StatusOK, postJSON(t, router, "/transactions", dryRun, &preview))
	assert.False(t, preview.WouldApply)
	require.NotNil(t, preview.Rejection)
	assert.Equal(t, "TXN_PRECISION_MISMATCH", preview.Rejection.Code)
}

func TestPartialCommitRefusesInexactAmount(t *testing.T) {
	router, b, err := setupRouter()
	require.NoError(t, err)
	f := newCurrencyFixture(t, b)
	hold := currencyTxn(f.usdSource, f.usdDest, "USD", true)
	hold.Inflight = true
	held, err := b.QueueTransaction(t.Context(), hold.ToTransaction())
	require.NoError(t, err)

	commit := func(amount float64, out interface{}) int {
		body, err := request.ToJsonReq(model2.InflightUpdate{Status: "commit", Amount: amount, SkipQueue: true})
		require.NoError(t, err)
		resp, err := SetUpTestRequest(TestRequest{Payload: body, Response: out, Method: http.MethodPut,
			Route: "/transactions/inflight/" + held.TransactionID, Router: router})
		require.NoError(t, err)
		return resp.Code
	}
	var refused apiErrorBody
	assert.Equal(t, http.StatusBadRequest, commit(5.125, &refused))
	assert.Equal(t, "TXN_INVALID_AMOUNT", refused.ErrorDetail.Code)

	var bulk apiErrorBody
	assert.Equal(t, http.StatusBadRequest, postJSON(t, router, "/transactions/inflight/bulk/commit",
		map[string]interface{}{"transactions": []map[string]interface{}{{"transaction_id": held.TransactionID, "amount": 5.125}}}, &bulk))
	assert.Equal(t, "TXN_INVALID_AMOUNT", bulk.ErrorDetail.Code)

	var committed map[string]interface{}
	assert.Equal(t, http.StatusOK, commit(5.25, &committed))
	balance, err := b.GetBalanceByID(t.Context(), f.usdDest, nil, false)
	require.NoError(t, err)
	assert.Equal(t, "525", balance.Balance.String())
	assert.Equal(t, 100.0, balance.Precision)
}
