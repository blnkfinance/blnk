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
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	blnk "github.com/blnkfinance/blnk"
	model2 "github.com/blnkfinance/blnk/api/model"
	"github.com/blnkfinance/blnk/internal/apierror"
	"github.com/blnkfinance/blnk/model"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCreateTransactionRetryReplaysOriginal(t *testing.T) {
	for _, skipQueue := range []bool{false, true} {
		name := "queued"
		wantStatus := "QUEUED"
		if skipQueue {
			name = "skip_queue"
			wantStatus = "APPLIED"
		}
		t.Run(name, func(t *testing.T) {
			router, b, err := setupRouter()
			require.NoError(t, err)
			src, dst := newDryRunFixture(t, b)

			reference := model.GenerateUUIDWithSuffix("idem_api")
			body := queuedTransferBody(reference, src, dst)
			body["skip_queue"] = skipQueue

			first := doJSON(router, http.MethodPost, "/transactions", body)
			require.Equal(t, http.StatusCreated, first.Code, first.Body.String())
			assert.Empty(t, first.Header().Get(IdempotentReplayHeader))

			body["description"] = "a retry with a new description"
			second := doJSON(router, http.MethodPost, "/transactions", body)
			require.Equal(t, http.StatusCreated, second.Code, second.Body.String())
			assert.Equal(t, "true", second.Header().Get(IdempotentReplayHeader))

			var a, r model.Transaction
			require.NoError(t, json.Unmarshal(first.Body.Bytes(), &a))
			require.NoError(t, json.Unmarshal(second.Body.Bytes(), &r))
			assert.Equal(t, a.TransactionID, r.TransactionID)
			assert.Equal(t, wantStatus, r.Status)
			assert.Equal(t, a.Reference, r.Reference)
			assert.Equal(t, a.Currency, r.Currency)
			assert.Equal(t, a.Amount, r.Amount)
			assert.Equal(t, 0, a.PreciseAmount.Cmp(r.PreciseAmount))
			assert.Equal(t, "queued durability", r.Description, "the replay is the recorded transaction")
		})
	}
}

func TestCreateTransactionRetryWithDifferentPayloadConflicts(t *testing.T) {
	router, b, err := setupRouter()
	require.NoError(t, err)
	src, dst := newDryRunFixture(t, b)

	reference := model.GenerateUUIDWithSuffix("idem_api_conflict")
	first := doJSON(router, http.MethodPost, "/transactions", queuedTransferBody(reference, src, dst))
	require.Equal(t, http.StatusCreated, first.Code, first.Body.String())

	changed := queuedTransferBody(reference, src, dst)
	changed["amount"] = 2
	second := doJSON(router, http.MethodPost, "/transactions", changed)
	assertErrorCode(t, second, http.StatusConflict, apierror.ErrTxnIdempotencyConflict)
	assert.Empty(t, second.Header().Get(IdempotentReplayHeader))
	assert.Contains(t, second.Body.String(), "precise_amount")
}

func TestDryRunIsNotAffectedByIdempotentReplay(t *testing.T) {
	router, b, err := setupRouter()
	require.NoError(t, err)
	src, dst := newDryRunFixture(t, b)

	// A dry run of a used reference still projects the duplicate rejection.
	used := model.GenerateUUIDWithSuffix("idem_dry_used")
	require.Equal(t, http.StatusCreated, doJSON(router, http.MethodPost, "/transactions", queuedTransferBody(used, src, dst)).Code)
	dry := queuedTransferBody(used, src, dst)
	dry["dry_run"] = true
	w := doJSON(router, http.MethodPost, "/transactions", dry)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	assert.Empty(t, w.Header().Get(IdempotentReplayHeader))
	var preview model.TransactionPreview
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &preview))
	assert.False(t, preview.WouldApply)
	require.NotNil(t, preview.Rejection)
	assert.Equal(t, string(apierror.ErrTxnDuplicateReference), preview.Rejection.Code)

	// A dry run does not use its reference, so the real post is a first post.
	fresh := model.GenerateUUIDWithSuffix("idem_dry_fresh")
	dry = queuedTransferBody(fresh, src, dst)
	dry["dry_run"] = true
	require.Equal(t, http.StatusOK, doJSON(router, http.MethodPost, "/transactions", dry).Code)
	post := doJSON(router, http.MethodPost, "/transactions", queuedTransferBody(fresh, src, dst))
	require.Equal(t, http.StatusCreated, post.Code, post.Body.String())
	assert.Empty(t, post.Header().Get(IdempotentReplayHeader))
}

func TestBulkRetryReplaysBatch(t *testing.T) {
	router, b, err := setupRouter()
	require.NoError(t, err)
	src, dst := newDryRunFixture(t, b)

	prefix := model.GenerateUUIDWithSuffix("idem_api_bulk")
	body := map[string]interface{}{
		"skip_queue": true,
		"atomic":     true,
		"transactions": []map[string]interface{}{
			queuedTransferBody(prefix+"_1", src, dst),
			queuedTransferBody(prefix+"_2", src, dst),
		},
	}
	first := doJSON(router, http.MethodPost, "/transactions/bulk", body)
	require.Equal(t, http.StatusCreated, first.Code, first.Body.String())
	assert.Empty(t, first.Header().Get(IdempotentReplayHeader))

	second := doJSON(router, http.MethodPost, "/transactions/bulk", body)
	require.Equal(t, http.StatusCreated, second.Code, second.Body.String())
	assert.Equal(t, "true", second.Header().Get(IdempotentReplayHeader))
	assert.JSONEq(t, first.Body.String(), second.Body.String())

	body["transactions"].([]map[string]interface{})[1]["amount"] = 3
	third := doJSON(router, http.MethodPost, "/transactions/bulk", body)
	require.Equal(t, http.StatusConflict, third.Code, third.Body.String())
	assert.Contains(t, third.Body.String(), string(apierror.ErrTxnIdempotencyConflict))
}

func TestInflightRetryThenCommitRetry(t *testing.T) {
	router, b, err := setupRouter()
	require.NoError(t, err)
	src, dst := newDryRunFixture(t, b)

	reference := model.GenerateUUIDWithSuffix("idem_api_hold")
	body := queuedTransferBody(reference, src, dst)
	body["inflight"] = true
	body["skip_queue"] = true
	first := doJSON(router, http.MethodPost, "/transactions", body)
	require.Equal(t, http.StatusCreated, first.Code, first.Body.String())
	second := doJSON(router, http.MethodPost, "/transactions", body)
	require.Equal(t, http.StatusCreated, second.Code, second.Body.String())
	assert.Equal(t, "true", second.Header().Get(IdempotentReplayHeader))

	var hold model.Transaction
	require.NoError(t, json.Unmarshal(second.Body.Bytes(), &hold))
	assert.True(t, hold.Inflight)
	assert.Equal(t, "INFLIGHT", hold.Status)

	commit := model2.InflightUpdate{Status: "commit", SkipQueue: true, Reference: "commit_" + reference}
	c1 := doJSON(router, http.MethodPut, "/transactions/inflight/"+hold.TransactionID, commit)
	require.Equal(t, http.StatusOK, c1.Code, c1.Body.String())
	c2 := doJSON(router, http.MethodPut, "/transactions/inflight/"+hold.TransactionID, commit)
	require.Equal(t, http.StatusOK, c2.Code, c2.Body.String())

	var a, r model.Transaction
	require.NoError(t, json.Unmarshal(c1.Body.Bytes(), &a))
	require.NoError(t, json.Unmarshal(c2.Body.Bytes(), &r))
	assert.Equal(t, a.TransactionID, r.TransactionID, "a retried commit returns the original commit")
}

func TestIdempotencyAccessFromCaller(t *testing.T) {
	gin.SetMode(gin.TestMode)
	newCtx := func() *gin.Context {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		return c
	}

	noAuth := newCtx()
	assert.Equal(t, blnk.FullIdempotencyAccess, idempotencyAccess(noAuth))

	master := newCtx()
	master.Set("isMasterKey", true)
	assert.Equal(t, blnk.FullIdempotencyAccess, idempotencyAccess(master))

	writeOnly := newCtx()
	writeOnly.Set("apiKey", &model.APIKey{APIKeyID: "api_key_w", Scopes: []string{"transactions:write"}})
	assert.Equal(t, blnk.IdempotencyAccess{Owner: "api_key_w"}, idempotencyAccess(writeOnly))

	reader := newCtx()
	reader.Set("apiKey", &model.APIKey{APIKeyID: "api_key_r", Scopes: []string{"transactions:write", "transactions:read"}})
	assert.Equal(t, blnk.IdempotencyAccess{Owner: "api_key_r", ReadAll: true}, idempotencyAccess(reader))

	broken := newCtx()
	broken.Set("apiKey", "not a key")
	assert.Equal(t, blnk.IdempotencyAccess{}, idempotencyAccess(broken))
}
