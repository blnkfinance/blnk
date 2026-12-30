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
	"fmt"
	"net/http"
	"testing"

	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestBulkCommitBatchIDMixedPrecision applies the same rule on the bulk commit
// endpoint when an item names a batch id whose legs use different precisions.
func TestBulkCommitBatchIDMixedPrecision(t *testing.T) {
	for _, skipQueue := range []bool{true, false} {
		t.Run(fmt.Sprintf("skip_queue=%v", skipQueue), func(t *testing.T) {
			e := newPCPBatch(t)
			usdSrc, usdDst := e.balance(t, "USD", 1000, 100), e.balance(t, "USD", 0, 0)
			btcSrc, btcDst := e.balance(t, "BTC", 1000, 100000000), e.balance(t, "BTC", 0, 0)
			batchID, legs := e.inflightBulkHold(t,
				&model.Transaction{Source: usdSrc, Destination: usdDst, Amount: 50, Precision: 100, Currency: "USD"},
				&model.Transaction{Source: btcSrc, Destination: btcDst, Amount: 1, Precision: 100000000, Currency: "BTC"},
			)
			rec := doJSON(e.router, http.MethodPost, "/transactions/inflight/bulk/commit", map[string]interface{}{
				"transactions": []map[string]interface{}{{"transaction_id": batchID, "amount": 0.5}}, "skip_queue": skipQueue,
			})
			// Bulk reports per-item failures in a 200 response.
			assert.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			assert.Contains(t, rec.Body.String(), `"status":"failed"`)
			assert.Contains(t, rec.Body.String(), "INVALID_AMOUNT")
			assert.Contains(t, rec.Body.String(), "partial commit spans different precisions")
			for _, leg := range legs {
				assert.Empty(t, e.committed(t, leg))
			}

			// Committing each leg by its own id converts with that leg's precision.
			rec = doJSON(e.router, http.MethodPost, "/transactions/inflight/bulk/commit", map[string]interface{}{
				"transactions": []map[string]interface{}{{"transaction_id": legs[0], "amount": 0.5}, {"transaction_id": legs[1], "amount": 0.5}}, "skip_queue": true,
			})
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			assert.Equal(t, []string{"50"}, e.committed(t, legs[0]))
			assert.Equal(t, []string{"50000000"}, e.committed(t, legs[1]))
			assert.Equal(t, "50", pcpBalance(t, e.db, usdDst).balance)
			assert.Equal(t, "50000000", pcpBalance(t, e.db, btcDst).balance)
		})
	}
}

// TestVoidBatchIDMixedPrecision still releases every leg of a mixed-precision
// batch by its batch id: a void ignores the amount, so precision plays no part.
func TestVoidBatchIDMixedPrecision(t *testing.T) {
	e := newPCPBatch(t)
	usdSrc, usdDst := e.balance(t, "USD", 1000, 100), e.balance(t, "USD", 0, 0)
	btcSrc, btcDst := e.balance(t, "BTC", 1000, 100000000), e.balance(t, "BTC", 0, 0)
	batchID, legs := e.inflightBulkHold(t,
		&model.Transaction{Source: usdSrc, Destination: usdDst, Amount: 50, Precision: 100, Currency: "USD"},
		&model.Transaction{Source: btcSrc, Destination: btcDst, Amount: 1, Precision: 100000000, Currency: "BTC"},
	)
	code, _, raw := pcpPut(t, e.router, batchID, map[string]interface{}{"status": "void", "amount": 0.5, "skip_queue": true})
	require.Equal(t, http.StatusOK, code, raw)
	assert.Equal(t, []string{"5000"}, pcpChildren(t, e.db, legs[0], "VOID"))
	assert.Equal(t, []string{"100000000"}, pcpChildren(t, e.db, legs[1], "VOID"))
	assert.Equal(t, "0", pcpBalance(t, e.db, usdDst).inflightCredit)
	assert.Equal(t, "0", pcpBalance(t, e.db, btcDst).inflightCredit)
}
