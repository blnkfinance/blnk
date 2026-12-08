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

	blnk "github.com/blnkfinance/blnk"
	model2 "github.com/blnkfinance/blnk/api/model"
	"github.com/blnkfinance/blnk/internal/request"
	"github.com/blnkfinance/blnk/model"
	"github.com/brianvoe/gofakeit/v6"
	"github.com/gin-gonic/gin"
)

const currencyMismatchCode = "TXN_CURRENCY_MISMATCH"

type currencyFixture struct {
	usdSource string // funded
	usdDest   string
	ngnDest   string // empty NGN balance
}

func newCurrencyFixture(t *testing.T, b *blnk.Blnk) currencyFixture {
	t.Helper()

	ledger, err := b.CreateLedger(model.Ledger{Name: gofakeit.Name()})
	require.NoError(t, err)

	create := func(currency string) string {
		balance, err := b.CreateBalance(t.Context(), model.Balance{LedgerID: ledger.LedgerID, Currency: currency})
		require.NoError(t, err)
		return balance.BalanceID
	}
	f := currencyFixture{usdSource: create("USD"), usdDest: create("USD"), ngnDest: create("NGN")}

	_, err = b.QueueTransaction(t.Context(), &model.Transaction{
		Reference:      "fund_" + model.GenerateUUIDWithSuffix("ref"),
		Source:         "@World",
		Destination:    f.usdSource,
		Amount:         500,
		Precision:      100,
		Currency:       "USD",
		AllowOverdraft: true,
		SkipQueue:      true,
	})
	require.NoError(t, err)
	return f
}

func currencyTxn(source, destination, currency string, skipQueue bool) model2.RecordTransaction {
	return model2.RecordTransaction{
		Amount:      10,
		Precision:   100,
		Currency:    currency,
		Source:      source,
		Destination: destination,
		Reference:   "cur_" + model.GenerateUUIDWithSuffix("ref"),
		Description: "currency check",
		SkipQueue:   skipQueue,
	}
}

type apiErrorBody struct {
	ErrorDetail struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error_detail"`
}

func postJSON(t *testing.T, router *gin.Engine, route string, payload interface{}, out interface{}) int {
	t.Helper()
	body, err := request.ToJsonReq(payload)
	require.NoError(t, err)
	resp, err := SetUpTestRequest(TestRequest{
		Payload: body, Response: out, Method: http.MethodPost, Route: route, Router: router,
	})
	require.NoError(t, err)
	return resp.Code
}

func requireNoTransaction(t *testing.T, b *blnk.Blnk, reference string) {
	t.Helper()
	_, err := b.GetTransactionByRef(t.Context(), reference)
	assert.Error(t, err, "no transaction should be saved for reference %s", reference)
}

func TestCreateTransactionCurrencyCheck(t *testing.T) {
	router, b, err := setupRouter()
	require.NoError(t, err)
	f := newCurrencyFixture(t, b)

	for _, skipQueue := range []bool{false, true} {
		name := "queued"
		if skipQueue {
			name = "skip_queue"
		}
		t.Run(name+"/match is accepted", func(t *testing.T) {
			var out map[string]interface{}
			payload := currencyTxn(f.usdSource, f.usdDest, "USD", skipQueue)
			assert.Equal(t, http.StatusCreated, postJSON(t, router, "/transactions", payload, &out))
		})

		t.Run(name+"/destination mismatch is rejected", func(t *testing.T) {
			var out apiErrorBody
			payload := currencyTxn(f.usdSource, f.ngnDest, "USD", skipQueue)
			assert.Equal(t, http.StatusBadRequest, postJSON(t, router, "/transactions", payload, &out))
			assert.Equal(t, currencyMismatchCode, out.ErrorDetail.Code)
			assert.Contains(t, out.ErrorDetail.Message, f.ngnDest)
			requireNoTransaction(t, b, payload.Reference)
		})

		t.Run(name+"/source mismatch is rejected", func(t *testing.T) {
			var out apiErrorBody
			payload := currencyTxn(f.ngnDest, f.usdDest, "USD", skipQueue)
			payload.AllowOverDraft = true
			assert.Equal(t, http.StatusBadRequest, postJSON(t, router, "/transactions", payload, &out))
			assert.Equal(t, currencyMismatchCode, out.ErrorDetail.Code)
			assert.Contains(t, out.ErrorDetail.Message, "source balance "+f.ngnDest)
			requireNoTransaction(t, b, payload.Reference)
		})
	}

	ngn, err := b.GetBalanceByID(t.Context(), f.ngnDest, nil, false)
	require.NoError(t, err)
	assert.Equal(t, "0", ngn.Balance.String(), "the NGN balance must not have moved")
}

func TestCreateTransactionCurrencyCheckIndicators(t *testing.T) {
	router, b, err := setupRouter()
	require.NoError(t, err)
	f := newCurrencyFixture(t, b) // also creates the USD @World

	t.Run("an indicator takes the transaction currency", func(t *testing.T) {
		// A USD @World already exists. The NGN transaction resolves its own NGN
		// @World, so it matches the NGN destination.
		var out map[string]interface{}
		payload := currencyTxn("@World", f.ngnDest, "NGN", true)
		payload.AllowOverDraft = true
		assert.Equal(t, http.StatusCreated, postJSON(t, router, "/transactions", payload, &out))
	})

	t.Run("an indicator does not hide a balance in another currency", func(t *testing.T) {
		var out apiErrorBody
		payload := currencyTxn("@World", f.ngnDest, "USD", true)
		payload.AllowOverDraft = true
		assert.Equal(t, http.StatusBadRequest, postJSON(t, router, "/transactions", payload, &out))
		assert.Equal(t, currencyMismatchCode, out.ErrorDetail.Code)
		requireNoTransaction(t, b, payload.Reference)
	})
}

func TestDryRunCurrencyCheckMatchesRealPost(t *testing.T) {
	router, b, err := setupRouter()
	require.NoError(t, err)
	f := newCurrencyFixture(t, b)

	dry := currencyTxn(f.usdSource, f.ngnDest, "USD", false)
	dry.DryRun = true
	var preview model.TransactionPreview
	require.Equal(t, http.StatusOK, postJSON(t, router, "/transactions", dry, &preview))
	assert.False(t, preview.WouldApply)
	require.NotNil(t, preview.Rejection)
	assert.Equal(t, currencyMismatchCode, preview.Rejection.Code)

	real := dry
	real.DryRun = false
	var out apiErrorBody
	assert.Equal(t, http.StatusBadRequest, postJSON(t, router, "/transactions", real, &out))
	assert.Equal(t, preview.Rejection.Code, out.ErrorDetail.Code, "the dry run and the real post must agree")

	ok := currencyTxn(f.usdSource, f.usdDest, "USD", false)
	ok.DryRun = true
	var okPreview model.TransactionPreview
	require.Equal(t, http.StatusOK, postJSON(t, router, "/transactions", ok, &okPreview))
	assert.True(t, okPreview.WouldApply, "a matching currency still projects as applied")
}

func TestSplitTransactionCurrencyCheck(t *testing.T) {
	router, b, err := setupRouter()
	require.NoError(t, err)
	f := newCurrencyFixture(t, b)

	for _, skipQueue := range []bool{false, true} {
		name := "queued"
		if skipQueue {
			name = "skip_queue"
		}
		t.Run(name+"/one bad destination rejects the whole split", func(t *testing.T) {
			payload := currencyTxn(f.usdSource, "", "USD", skipQueue)
			payload.Destination = ""
			payload.Amount = 20
			payload.Destinations = []model.Distribution{
				{Identifier: f.usdDest, Distribution: "50%"},
				{Identifier: f.ngnDest, Distribution: "50%"},
			}
			var out apiErrorBody
			assert.Equal(t, http.StatusBadRequest, postJSON(t, router, "/transactions", payload, &out))
			assert.Equal(t, currencyMismatchCode, out.ErrorDetail.Code)
			// The first leg is for a matching balance. It must not have been saved either.
			requireNoTransaction(t, b, payload.Reference+"_1")
			requireNoTransaction(t, b, payload.Reference+"_2")
		})
	}
}

func TestAtomicBulkCurrencyCheckRejectsWholeBatch(t *testing.T) {
	router, b, err := setupRouter()
	require.NoError(t, err)
	f := newCurrencyFixture(t, b)

	for _, skipQueue := range []bool{false, true} {
		for _, runAsync := range []bool{false, true} {
			name := "queued"
			if skipQueue {
				name = "skip_queue"
			}
			if runAsync {
				name += "/async"
			}
			t.Run(name, func(t *testing.T) {
				good1 := currencyTxn(f.usdSource, f.usdDest, "USD", skipQueue)
				bad := currencyTxn(f.usdSource, f.ngnDest, "USD", skipQueue)
				good2 := currencyTxn(f.usdSource, f.usdDest, "USD", skipQueue)

				before, err := b.GetBalanceByID(t.Context(), f.usdSource, nil, false)
				require.NoError(t, err)

				req := model2.BulkTransactionRequest{
					Transactions: []*model2.RecordTransaction{&good1, &bad, &good2},
					Atomic:       true,
					SkipQueue:    skipQueue,
					RunAsync:     runAsync,
				}
				var out apiErrorBody
				assert.Equal(t, http.StatusBadRequest, postJSON(t, router, "/transactions/bulk", req, &out))
				assert.Equal(t, currencyMismatchCode, out.ErrorDetail.Code)
				assert.Contains(t, out.ErrorDetail.Message, "transactions[1]")

				for _, txn := range []model2.RecordTransaction{good1, bad, good2} {
					requireNoTransaction(t, b, txn.Reference)
				}
				after, err := b.GetBalanceByID(t.Context(), f.usdSource, nil, false)
				require.NoError(t, err)
				assert.Equal(t, before.Balance.String(), after.Balance.String(), "no item of the batch may have been applied")
			})
		}
	}
}
