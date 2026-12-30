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
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"

	blnk "github.com/blnkfinance/blnk"
	"github.com/blnkfinance/blnk/model"
	"github.com/brianvoe/gofakeit/v6"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type pcpBatch struct {
	router *gin.Engine
	b      *blnk.Blnk
	db     *sql.DB
	ledger string
}

func newPCPBatch(t *testing.T) *pcpBatch {
	t.Helper()
	router, b, err := setupRouter()
	require.NoError(t, err)
	ledger, err := b.CreateLedger(model.Ledger{Name: gofakeit.Name()})
	require.NoError(t, err)
	return &pcpBatch{router: router, b: b, db: pcpDB(t), ledger: ledger.LedgerID}
}

func (e *pcpBatch) balance(t *testing.T, currency string, fund, precision float64) string {
	t.Helper()
	bal, err := e.b.CreateBalance(context.Background(), model.Balance{LedgerID: e.ledger, Currency: currency})
	require.NoError(t, err)
	if fund > 0 {
		_, err := e.b.QueueTransaction(context.Background(), &model.Transaction{
			Reference: "fund_" + model.GenerateUUIDWithSuffix("ref"), Source: "@World_" + gofakeit.UUID(), Destination: bal.BalanceID,
			Amount: fund, Precision: precision, Currency: currency, AllowOverdraft: true, SkipQueue: true,
		})
		require.NoError(t, err)
	}
	return bal.BalanceID
}

// inflightBulkHold creates one inflight bulk batch of skip-queue items and
// returns its batch id and the leg ids in the order sent.
func (e *pcpBatch) inflightBulkHold(t *testing.T, items ...*model.Transaction) (string, []string) {
	t.Helper()
	for _, it := range items {
		it.Reference = "bi_" + gofakeit.UUID()
	}
	res, err := e.b.CreateBulkTransactions(context.Background(), &model.BulkTransactionRequest{Inflight: true, SkipQueue: true, Transactions: items})
	require.NoError(t, err)
	rows, err := e.db.Query(`SELECT transaction_id FROM blnk.transactions WHERE parent_transaction = $1 AND status = 'INFLIGHT' ORDER BY (meta_data->>'sequence')::int`, res.BatchID)
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()
	var ids []string
	for rows.Next() {
		var id string
		require.NoError(t, rows.Scan(&id))
		ids = append(ids, id)
	}
	require.Len(t, ids, len(items))
	return res.BatchID, ids
}

func (e *pcpBatch) committed(t *testing.T, legID string) []string {
	t.Helper()
	return pcpChildren(t, e.db, legID, "APPLIED")
}

// TestPartialCommitBatchIDMixedPrecision refuses a decimal partial commit
// addressed to a bulk batch id whose inflight legs are held at different
// precisions. Converting the amount once, with whichever leg's precision the
// lookup returned, committed the wrong minor units on the other legs: 0.5
// committed 50 units on a precision-100 USD leg (0.50 USD) and on a
// precision-1e8 BTC leg (0.0000005 BTC).
func TestPartialCommitBatchIDMixedPrecision(t *testing.T) {
	for _, skipQueue := range []bool{true, false} {
		for _, dryRun := range []bool{false, true} {
			t.Run(fmt.Sprintf("skip_queue=%v/dry_run=%v", skipQueue, dryRun), func(t *testing.T) {
				e := newPCPBatch(t)
				usdSrc, usdDst := e.balance(t, "USD", 1000, 100), e.balance(t, "USD", 0, 0)
				btcSrc, btcDst := e.balance(t, "BTC", 1000, 100000000), e.balance(t, "BTC", 0, 0)
				batchID, legs := e.inflightBulkHold(t,
					&model.Transaction{Source: usdSrc, Destination: usdDst, Amount: 50, Precision: 100, Currency: "USD"},
					&model.Transaction{Source: btcSrc, Destination: btcDst, Amount: 1, Precision: 100000000, Currency: "BTC"},
				)
				usdBefore, btcBefore := pcpBalance(t, e.db, usdDst), pcpBalance(t, e.db, btcDst)

				code, _, raw := pcpPut(t, e.router, batchID, map[string]interface{}{"status": "commit", "amount": 0.5, "skip_queue": skipQueue, "dry_run": dryRun})
				assert.Equal(t, http.StatusBadRequest, code, raw)
				assert.Contains(t, raw, "TXN_INVALID_AMOUNT")
				assert.Contains(t, raw, "partial commit spans different precisions")
				for _, leg := range legs {
					assert.Empty(t, e.committed(t, leg))
				}
				assert.Equal(t, usdBefore, pcpBalance(t, e.db, usdDst))
				assert.Equal(t, btcBefore, pcpBalance(t, e.db, btcDst))

				if dryRun {
					return
				}
				// A full commit (no amount) still settles every leg's remainder.
				code, _, raw = pcpPut(t, e.router, batchID, map[string]interface{}{"status": "commit", "skip_queue": skipQueue})
				require.Equal(t, http.StatusOK, code, raw)
				if !skipQueue {
					pcpRunQueuedAction(t, e.b, batchID)
				}
				assert.Equal(t, []string{"5000"}, e.committed(t, legs[0]))
				assert.Equal(t, []string{"100000000"}, e.committed(t, legs[1]))
				assert.Equal(t, "5000", pcpBalance(t, e.db, usdDst).balance)
				assert.Equal(t, "100000000", pcpBalance(t, e.db, btcDst).balance)
			})
		}
	}
}

// TestPartialCommitBatchIDSamePrecision commits a decimal partial amount by
// bulk batch id when every leg is held at the same precision.
func TestPartialCommitBatchIDSamePrecision(t *testing.T) {
	for _, skipQueue := range []bool{true, false} {
		t.Run(fmt.Sprintf("skip_queue=%v", skipQueue), func(t *testing.T) {
			e := newPCPBatch(t)
			src := e.balance(t, "USD", 1000, 1000)
			d1, d2 := e.balance(t, "USD", 0, 0), e.balance(t, "USD", 0, 0)
			batchID, legs := e.inflightBulkHold(t,
				&model.Transaction{Source: src, Destination: d1, Amount: 50, Precision: 1000, Currency: "USD"},
				&model.Transaction{Source: src, Destination: d2, Amount: 50, Precision: 1000, Currency: "USD"},
			)
			code, _, raw := pcpPut(t, e.router, batchID, map[string]interface{}{"status": "commit", "amount": 12.3456, "skip_queue": skipQueue})
			assert.Equal(t, http.StatusBadRequest, code, "inexact at precision 1000: %s", raw)

			code, _, raw = pcpPut(t, e.router, batchID, map[string]interface{}{"status": "commit", "amount": 12.345, "skip_queue": skipQueue})
			require.Equal(t, http.StatusOK, code, raw)
			if !skipQueue {
				pcpRunQueuedAction(t, e.b, batchID)
			}
			for _, leg := range legs {
				assert.Equal(t, []string{"12345"}, e.committed(t, leg))
			}
			for _, d := range []string{d1, d2} {
				dst := pcpBalance(t, e.db, d)
				assert.Equal(t, "12345", dst.balance)
				assert.Equal(t, "37655", dst.inflightCredit)
			}
		})
	}
}

// TestPartialCommitSplitParentPrecision commits a decimal partial amount by
// the parent id of a multi-destination split hold.
func TestPartialCommitSplitParentPrecision(t *testing.T) {
	for _, skipQueue := range []bool{true, false} {
		t.Run(fmt.Sprintf("skip_queue=%v", skipQueue), func(t *testing.T) {
			e := newPCPBatch(t)
			src := e.balance(t, "USD", 1000, 1000)
			d1, d2 := e.balance(t, "USD", 0, 0), e.balance(t, "USD", 0, 0)
			rec := doJSON(e.router, http.MethodPost, "/transactions", map[string]interface{}{
				"reference": "sp_" + gofakeit.UUID(), "source": src, "currency": "USD", "amount": 50, "precision": 1000,
				"inflight": true, "skip_queue": true, "description": "split hold",
				"destinations": []map[string]interface{}{{"identifier": d1, "distribution": "50%"}, {"identifier": d2, "distribution": "50%"}},
			})
			require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
			var created model.Transaction
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &created))

			code, _, raw := pcpPut(t, e.router, created.TransactionID, map[string]interface{}{"status": "commit", "amount": 12.3456, "skip_queue": skipQueue})
			assert.Equal(t, http.StatusBadRequest, code, "inexact at precision 1000: %s", raw)

			code, _, raw = pcpPut(t, e.router, created.TransactionID, map[string]interface{}{"status": "commit", "amount": 12.345, "skip_queue": skipQueue})
			require.Equal(t, http.StatusOK, code, raw)
			if !skipQueue {
				pcpRunQueuedAction(t, e.b, created.TransactionID)
			}
			for _, d := range []string{d1, d2} {
				dst := pcpBalance(t, e.db, d)
				assert.Equal(t, "12345", dst.balance)
				assert.Equal(t, "12655", dst.inflightCredit)
			}
		})
	}
}
