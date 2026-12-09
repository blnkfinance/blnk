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
	"fmt"
	"net/http"
	"sync"
	"testing"

	"github.com/blnkfinance/blnk/internal/apierror"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Concurrent queued creates are saved in shared INSERTs. Every 201 must still
// have its own committed QUEUED row by the time it is answered.
func TestConcurrentQueuedCreatesAreEachSavedBeforeAnswer(t *testing.T) {
	router, b, err := setupRouter()
	require.NoError(t, err)
	src, dst := newDryRunFixture(t, b)

	const n = 60
	refs := make([]string, n)
	codes := make([]int, n)
	ids := make([]string, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		refs[i] = model.GenerateUUIDWithSuffix("accept")
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			w := doJSON(router, http.MethodPost, "/transactions", queuedTransferBody(refs[i], src, dst))
			codes[i] = w.Code
			var answered model.Transaction
			if json.Unmarshal(w.Body.Bytes(), &answered) == nil {
				ids[i] = answered.TransactionID
			}
			if w.Code == http.StatusCreated {
				saved, err := b.GetDataSource().GetTransactionByRef(context.Background(), refs[i])
				if assert.NoError(t, err, "answered 201 but not saved: %s", refs[i]) {
					assert.Equal(t, answered.TransactionID, saved.TransactionID)
					assert.Equal(t, "QUEUED", saved.Status)
				}
			}
		}(i)
	}
	wg.Wait()
	for i, code := range codes {
		assert.Equal(t, http.StatusCreated, code, refs[i])
	}
}

// Retries of one reference sent at the same time book one transaction; every
// answer names it.
func TestConcurrentRetriesOfOneReferenceBookOnce(t *testing.T) {
	router, b, err := setupRouter()
	require.NoError(t, err)
	src, dst := newDryRunFixture(t, b)

	// Warm the accept path so the balances are cached and creates skip the
	// reference lookup.
	warm := doJSON(router, http.MethodPost, "/transactions", queuedTransferBody(model.GenerateUUIDWithSuffix("warm"), src, dst))
	require.Equal(t, http.StatusCreated, warm.Code, warm.Body.String())

	reference := model.GenerateUUIDWithSuffix("retry")
	const n = 12
	ids := make([]string, n)
	codes := make([]int, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			w := doJSON(router, http.MethodPost, "/transactions", queuedTransferBody(reference, src, dst))
			codes[i] = w.Code
			var answered model.Transaction
			_ = json.Unmarshal(w.Body.Bytes(), &answered)
			ids[i] = answered.TransactionID
		}(i)
	}
	wg.Wait()

	saved, err := b.GetDataSource().GetTransactionByRef(t.Context(), reference)
	require.NoError(t, err)
	for i := range ids {
		assert.Equal(t, http.StatusCreated, codes[i])
		assert.Equal(t, saved.TransactionID, ids[i], "every retry is answered with the booked transaction")
	}
}

// With both balances cached, a create tries the insert first. A repeated
// reference must still replay, conflict, or be refused exactly as before.
func TestCachedBalanceCreateKeepsReferenceAnswers(t *testing.T) {
	router, b, err := setupRouter()
	require.NoError(t, err)
	src, dst := newDryRunFixture(t, b)

	warm := doJSON(router, http.MethodPost, "/transactions", queuedTransferBody(model.GenerateUUIDWithSuffix("warm"), src, dst))
	require.Equal(t, http.StatusCreated, warm.Code, warm.Body.String())

	reference := model.GenerateUUIDWithSuffix("cached")
	first := doJSON(router, http.MethodPost, "/transactions", queuedTransferBody(reference, src, dst))
	require.Equal(t, http.StatusCreated, first.Code, first.Body.String())
	var original model.Transaction
	require.NoError(t, json.Unmarshal(first.Body.Bytes(), &original))

	same := doJSON(router, http.MethodPost, "/transactions", queuedTransferBody(reference, src, dst))
	require.Equal(t, http.StatusCreated, same.Code, same.Body.String())
	assert.Equal(t, "true", same.Header().Get(IdempotentReplayHeader))
	var replayed model.Transaction
	require.NoError(t, json.Unmarshal(same.Body.Bytes(), &replayed))
	assert.Equal(t, original.TransactionID, replayed.TransactionID)

	changed := queuedTransferBody(reference, src, dst)
	changed["amount"] = 7
	conflict := doJSON(router, http.MethodPost, "/transactions", changed)
	assertErrorCode(t, conflict, http.StatusConflict, apierror.ErrTxnIdempotencyConflict)
}

// An unknown balance id is refused before the @indicator on the other side is
// created.
func TestUnknownBalanceRefusedBeforeIndicatorIsCreated(t *testing.T) {
	router, b, err := setupRouter()
	require.NoError(t, err)

	indicator := fmt.Sprintf("@accept-%s", model.GenerateUUIDWithSuffix("ind"))
	w := doJSON(router, http.MethodPost, "/transactions", queuedTransferBody(model.GenerateUUIDWithSuffix("unk"), indicator, "bln_does_not_exist"))
	assert.NotEqual(t, http.StatusCreated, w.Code, w.Body.String())

	_, err = b.GetDataSource().GetBalanceByIndicator(indicator, "USD")
	assert.Error(t, err, "the source indicator must not be created")
}

// New @indicator balances are created on the accept path, once each, even
// when many requests name the same new indicator at the same time.
func TestConcurrentCreatesShareOneNewIndicatorBalance(t *testing.T) {
	router, b, err := setupRouter()
	require.NoError(t, err)

	indicator := fmt.Sprintf("@accept-shared-%s", model.GenerateUUIDWithSuffix("ind"))
	const n = 10
	var wg sync.WaitGroup
	codes := make([]int, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			body := queuedTransferBody(model.GenerateUUIDWithSuffix("shared"), indicator, fmt.Sprintf("%s-dst-%d", indicator, i))
			body["allow_overdraft"] = true
			codes[i] = doJSON(router, http.MethodPost, "/transactions", body).Code
		}(i)
	}
	wg.Wait()
	for _, code := range codes {
		assert.Equal(t, http.StatusCreated, code)
	}
	balance, err := b.GetDataSource().GetBalanceByIndicator(indicator, "USD")
	require.NoError(t, err)
	assert.NotEmpty(t, balance.BalanceID)
}
