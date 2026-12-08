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
	"context"
	"encoding/json"
	"net/http"
	"testing"

	model2 "github.com/blnkfinance/blnk/api/model"
	"github.com/blnkfinance/blnk/internal/apierror"
	"github.com/blnkfinance/blnk/model"
	"github.com/brianvoe/gofakeit/v6"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A synchronous commit or void on a hold whose queued transaction has not been
// booked yet is retryable, so it must not surface as a terminal 400.
func TestInflightAction_PendingHoldIsRetryableConflict(t *testing.T) {
	router, b, err := setupRouter()
	require.NoError(t, err)

	ctx := context.Background()
	ledger, err := b.CreateLedger(model.Ledger{Name: gofakeit.Name()})
	require.NoError(t, err)
	src, err := b.CreateBalance(ctx, model.Balance{LedgerID: ledger.LedgerID, Currency: "USD"})
	require.NoError(t, err)
	dst, err := b.CreateBalance(ctx, model.Balance{LedgerID: ledger.LedgerID, Currency: "USD"})
	require.NoError(t, err)

	// No worker runs in this test, so the hold stays QUEUED.
	createRec := doJSON(router, "POST", "/transactions", model2.RecordTransaction{
		Amount:         10,
		Precision:      100,
		Reference:      "pending_hold_" + gofakeit.UUID(),
		Description:    "queued hold not yet booked",
		Currency:       "USD",
		Source:         src.BalanceID,
		Destination:    dst.BalanceID,
		AllowOverDraft: true,
		Inflight:       true,
	})
	require.Equal(t, http.StatusCreated, createRec.Code, "create body: %s", createRec.Body.String())
	var created model.Transaction
	require.NoError(t, json.Unmarshal(createRec.Body.Bytes(), &created))
	require.Equal(t, "QUEUED", created.Status)

	for _, status := range []string{"commit", "void"} {
		rec := doJSON(router, "PUT", "/transactions/inflight/"+created.TransactionID, model2.InflightUpdate{Status: status, SkipQueue: true})
		require.Equal(t, http.StatusConflict, rec.Code, "%s body: %s", status, rec.Body.String())

		var body map[string]interface{}
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
		detail, ok := body["error_detail"].(map[string]interface{})
		require.True(t, ok, "%s must carry error_detail: %s", status, rec.Body.String())
		assert.Equal(t, string(apierror.ErrTxnInflightPending), detail["code"], status)
	}
}
