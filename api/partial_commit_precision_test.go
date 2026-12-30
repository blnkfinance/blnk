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
	"math/big"
	"net/http"
	"os"
	"strings"
	"testing"

	blnk "github.com/blnkfinance/blnk"
	"github.com/blnkfinance/blnk/model"
	"github.com/brianvoe/gofakeit/v6"
	"github.com/gin-gonic/gin"
	"github.com/hibiken/asynq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func pcpDB(t *testing.T) *sql.DB {
	t.Helper()
	dsn := os.Getenv("BLNK_DATA_SOURCE_DNS")
	if dsn == "" {
		dsn = "postgres://postgres:@localhost:5432/blnk?sslmode=disable"
	}
	db, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// pcpRow reads a persisted row's precise_amount, precision and status exactly.
func pcpRow(t *testing.T, db *sql.DB, txnID string) (precise, precision, status string) {
	t.Helper()
	err := db.QueryRow(`SELECT precise_amount::text, precision::text, status FROM blnk.transactions WHERE transaction_id = $1`, txnID).Scan(&precise, &precision, &status)
	require.NoError(t, err)
	return precise, precision, status
}

func pcpChildren(t *testing.T, db *sql.DB, parentID, status string) []string {
	t.Helper()
	rows, err := db.Query(`SELECT precise_amount::text FROM blnk.transactions WHERE parent_transaction = $1 AND status = $2 ORDER BY created_at, transaction_id`, parentID, status)
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var p string
		require.NoError(t, rows.Scan(&p))
		out = append(out, p)
	}
	require.NoError(t, rows.Err())
	return out
}

type pcpBalances struct {
	balance, debit, credit, inflight, inflightDebit, inflightCredit string
}

func (b pcpBalances) String() string {
	return fmt.Sprintf("balance=%s debit=%s credit=%s inflight=%s inflight_debit=%s inflight_credit=%s",
		b.balance, b.debit, b.credit, b.inflight, b.inflightDebit, b.inflightCredit)
}

func pcpBalance(t *testing.T, db *sql.DB, id string) pcpBalances {
	t.Helper()
	var b pcpBalances
	err := db.QueryRow(`SELECT balance::text, debit_balance::text, credit_balance::text, inflight_balance::text, inflight_debit_balance::text, inflight_credit_balance::text FROM blnk.balances WHERE balance_id = $1`, id).
		Scan(&b.balance, &b.debit, &b.credit, &b.inflight, &b.inflightDebit, &b.inflightCredit)
	require.NoError(t, err)
	return b
}

func pcpPut(t *testing.T, router *gin.Engine, id string, body map[string]interface{}) (int, map[string]interface{}, string) {
	t.Helper()
	rec := doJSON(router, http.MethodPut, "/transactions/inflight/"+id, body)
	var out map[string]interface{}
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	return rec.Code, out, rec.Body.String()
}

// pcpBookQueuedHold books a QUEUED inflight row the way the queue worker does.
func pcpBookQueuedHold(t *testing.T, b *blnk.Blnk, queuedID string) string {
	t.Helper()
	ctx := context.Background()
	stored, err := b.GetTransaction(ctx, queuedID)
	require.NoError(t, err)
	require.Equal(t, "QUEUED", stored.Status)
	queueCopy := *stored
	queueCopy.TransactionID = model.GenerateUUIDWithSuffix("txn")
	queueCopy.ParentTransaction = stored.TransactionID
	queueCopy.Reference = stored.Reference + "_q"
	if stored.MetaData != nil {
		md := make(map[string]interface{}, len(stored.MetaData))
		for k, v := range stored.MetaData {
			md[k] = v
		}
		queueCopy.MetaData = md
		if v, ok := md["inflight"].(bool); ok {
			queueCopy.Inflight = v
		}
		if v, ok := md["allow_overdraft"].(bool); ok {
			queueCopy.AllowOverdraft = v
		}
	}
	booked, err := b.ProcessQueuedTransaction(ctx, &queueCopy, false)
	require.NoError(t, err)
	require.Equal(t, "INFLIGHT", booked.Status)
	return booked.TransactionID
}

// pcpRunQueuedAction applies the queued inflight action for id exactly as the
// worker does, using the precise amount the API stored in the task payload,
// then removes the task so the next action can be queued.
func pcpRunQueuedAction(t *testing.T, b *blnk.Blnk, id string) string {
	t.Helper()
	insp := asynq.NewInspector(asynq.RedisClientOpt{Addr: "localhost:6379"})
	defer func() { _ = insp.Close() }()
	info, err := insp.GetTaskInfo("new:inflight-commit", "inflight-action:"+id)
	require.NoError(t, err, "queued inflight action task for %s", id)
	var p blnk.InflightActionPayload
	require.NoError(t, json.Unmarshal(info.Payload, &p))
	amount := big.NewInt(0)
	if p.PreciseAmount != "" {
		parsed, ok := new(big.Int).SetString(p.PreciseAmount, 10)
		require.True(t, ok)
		amount = parsed
	}
	action := p.Action
	if action == "" {
		action = blnk.InflightActionCommit
	}
	_, err = b.RunInflightActionByParentWithOptions(context.Background(), p.TransactionID, action, amount, p.ActionID, blnk.InflightActionOptions{MetaData: p.MetaData})
	require.NoError(t, err)
	require.NoError(t, insp.DeleteTask("new:inflight-commit", "inflight-action:"+id))
	return p.PreciseAmount
}

type pcpFixture struct {
	src, dst string
}

func pcpNewFixture(t *testing.T, b *blnk.Blnk, precision float64) pcpFixture {
	t.Helper()
	ctx := context.Background()
	ledger, err := b.CreateLedger(model.Ledger{Name: gofakeit.Name()})
	require.NoError(t, err)
	src, err := b.CreateBalance(ctx, model.Balance{LedgerID: ledger.LedgerID, Currency: "USD"})
	require.NoError(t, err)
	dst, err := b.CreateBalance(ctx, model.Balance{LedgerID: ledger.LedgerID, Currency: "USD"})
	require.NoError(t, err)
	_, err = b.QueueTransaction(ctx, &model.Transaction{
		Reference: "fund_" + model.GenerateUUIDWithSuffix("ref"), Source: "@World_" + gofakeit.UUID(), Destination: src.BalanceID,
		Amount: 1000, Precision: precision, Currency: "USD", AllowOverdraft: true, SkipQueue: true,
	})
	require.NoError(t, err)
	return pcpFixture{src: src.BalanceID, dst: dst.BalanceID}
}

// pcpHold creates an inflight hold of amount at precision. queuedHold books it
// through the queue path, so the id clients hold is the QUEUED placeholder.
func pcpHold(t *testing.T, b *blnk.Blnk, f pcpFixture, amount, precision float64, queuedHold bool) (clientID, holdID string) {
	t.Helper()
	txn, err := b.QueueTransaction(context.Background(), &model.Transaction{
		Reference: "hold_" + model.GenerateUUIDWithSuffix("ref"), Source: f.src, Destination: f.dst,
		Amount: amount, Precision: precision, Currency: "USD", Inflight: true, SkipQueue: !queuedHold,
	})
	require.NoError(t, err)
	if !queuedHold {
		require.Equal(t, "INFLIGHT", txn.Status)
		return txn.TransactionID, txn.TransactionID
	}
	require.Equal(t, "QUEUED", txn.Status)
	return txn.TransactionID, pcpBookQueuedHold(t, b, txn.TransactionID)
}

type pcpMode struct {
	name       string
	queuedHold bool
	skipQueue  bool
	bulk       bool
}

func (m pcpMode) commit(t *testing.T, router *gin.Engine, b *blnk.Blnk, id string, body map[string]interface{}) (int, string, string) {
	t.Helper()
	body["status"] = "commit"
	if m.bulk {
		item := map[string]interface{}{"transaction_id": id}
		for k, v := range body {
			if k == "amount" || k == "precise_amount" {
				item[k] = v
			}
		}
		rec := doJSON(router, http.MethodPost, "/transactions/inflight/bulk/commit", map[string]interface{}{
			"transactions": []map[string]interface{}{item}, "skip_queue": m.skipQueue,
		})
		// Bulk answers 200 even when an item is refused; only a queued item has a task.
		if m.skipQueue || rec.Code >= 300 || !strings.Contains(rec.Body.String(), "queued") {
			return rec.Code, "", rec.Body.String()
		}
		return rec.Code, pcpRunQueuedAction(t, b, id), rec.Body.String()
	}
	body["skip_queue"] = m.skipQueue
	code, out, raw := pcpPut(t, router, id, body)
	if m.skipQueue || code >= 300 {
		return code, "", raw
	}
	_ = out
	return code, pcpRunQueuedAction(t, b, id), raw
}

var pcpModes = []pcpMode{
	{name: "direct_hold/skip_queue", skipQueue: true},
	{name: "direct_hold/queued_action", skipQueue: false},
	{name: "queued_hold/skip_queue", queuedHold: true, skipQueue: true},
	{name: "queued_hold/queued_action", queuedHold: true, skipQueue: false},
	{name: "bulk/direct_hold/skip_queue", bulk: true, skipQueue: true},
	{name: "bulk/queued_hold/queued_action", bulk: true, queuedHold: true, skipQueue: false},
}

func mul(amount string, precision int64) string {
	a, _ := new(big.Rat).SetString(amount)
	a.Mul(a, new(big.Rat).SetInt64(precision))
	return a.FloatString(0)
}

func TestPartialCommitPrecision(t *testing.T) {
	router, b, err := setupRouter()
	require.NoError(t, err)
	db := pcpDB(t)

	type pcase struct {
		precision float64
		hold      float64
		parts     []float64
		inexact   float64
	}
	cases := []pcase{
		{precision: 100, hold: 50, parts: []float64{12.34, 12, 25.66}, inexact: 12.345},
		{precision: 1000, hold: 50, parts: []float64{12.345, 12, 25.655}, inexact: 12.3456},
		{precision: 100000000, hold: 50, parts: []float64{12.34567891, 12, 25.65432109}, inexact: 12.345678912},
		{precision: 1, hold: 50, parts: []float64{12, 13, 25}, inexact: 12.5},
	}

	for _, mode := range pcpModes {
		for _, c := range cases {
			t.Run(fmt.Sprintf("%s/precision_%s", mode.name, fmt.Sprint(c.precision)), func(t *testing.T) {
				f := pcpNewFixture(t, b, c.precision)
				clientID, holdID := pcpHold(t, b, f, c.hold, c.precision, mode.queuedHold)
				hp, hprec, _ := pcpRow(t, db, holdID)
				require.Equal(t, fmt.Sprint(int64(c.precision)), hprec)
				holdUnits := mul(fmt.Sprint(c.hold), int64(c.precision))
				require.Equal(t, holdUnits, hp)

				// Inexact decimal must be rejected and change nothing.
				before := pcpBalance(t, db, f.dst)
				code, _, raw := mode.commit(t, router, b, clientID, map[string]interface{}{"amount": c.inexact})
				assert.Equal(t, http.StatusBadRequest, code, "inexact %v: %s", c.inexact, raw)
				assert.Empty(t, pcpChildren(t, db, holdID, "APPLIED"))
				assert.Equal(t, before, pcpBalance(t, db, f.dst))

				committed := big.NewInt(0)
				for i, part := range c.parts {
					want := mul(fmt.Sprint(part), int64(c.precision))
					code, payloadPrecise, raw := mode.commit(t, router, b, clientID, map[string]interface{}{"amount": part})
					require.Equal(t, http.StatusOK, code, "part %d (%v): %s", i, part, raw)
					if !mode.skipQueue {
						assert.Equal(t, want, payloadPrecise, "queued payload precise amount for %v", part)
					}
					kids := pcpChildren(t, db, holdID, "APPLIED")
					require.Len(t, kids, i+1, "children after part %d", i)
					assert.Equal(t, want, kids[i], "persisted precise_amount of partial commit %v", part)
					w, _ := new(big.Int).SetString(want, 10)
					committed.Add(committed, w)

					hu, _ := new(big.Int).SetString(holdUnits, 10)
					left := new(big.Int).Sub(hu, committed)
					dst := pcpBalance(t, db, f.dst)
					assert.Equal(t, committed.String(), dst.balance, "dst balance after part %d", i)
					assert.Equal(t, committed.String(), dst.credit, "dst credit after part %d", i)
					assert.Equal(t, left.String(), dst.inflightCredit, "dst inflight credit after part %d", i)
					src := pcpBalance(t, db, f.src)
					funded, _ := new(big.Int).SetString(mul("1000", int64(c.precision)), 10)
					assert.Equal(t, new(big.Int).Sub(funded, committed).String(), src.balance, "src balance after part %d", i)
					assert.Equal(t, committed.String(), src.debit, "src debit after part %d", i)
					assert.Equal(t, left.String(), src.inflightDebit, "src inflight debit after part %d", i)
					t.Logf("part %v -> child precise %s; dst %s; src %s", part, kids[i], dst, src)
				}

				// Fully committed: another commit is refused.
				code, _, raw = mode.commit(t, router, b, clientID, map[string]interface{}{"amount": 1})
				if mode.bulk {
					// Bulk reports per-item failures in a 200 response.
					assert.Equal(t, http.StatusOK, code, "commit after full: %s", raw)
					assert.Contains(t, raw, "ALREADY_COMMITTED")
				} else {
					assert.Equal(t, http.StatusConflict, code, "commit after full: %s", raw)
				}
				assert.Len(t, pcpChildren(t, db, holdID, "APPLIED"), len(c.parts))
			})
		}
	}
}

func TestPartialCommitOverRemaining(t *testing.T) {
	router, b, err := setupRouter()
	require.NoError(t, err)
	db := pcpDB(t)
	for _, mode := range pcpModes {
		for _, precision := range []float64{100, 1000, 100000000} {
			t.Run(fmt.Sprintf("%s/precision_%s", mode.name, fmt.Sprint(precision)), func(t *testing.T) {
				f := pcpNewFixture(t, b, precision)
				clientID, holdID := pcpHold(t, b, f, 50, precision, mode.queuedHold)
				code, _, raw := mode.commit(t, router, b, clientID, map[string]interface{}{"amount": 20.5})
				require.Equal(t, http.StatusOK, code, raw)
				before := pcpBalance(t, db, f.dst)

				wantStatus := http.StatusBadRequest
				if mode.bulk {
					wantStatus = http.StatusOK // bulk reports per-item failures in a 200 response
				}
				// More than the original amount.
				code, _, raw = mode.commit(t, router, b, clientID, map[string]interface{}{"amount": 50.01})
				assert.Equal(t, wantStatus, code, "over original: %s", raw)
				assert.Contains(t, raw, "cannot commit more than the original transaction amount")
				// More than remaining (29.5) but less than original.
				code, _, raw = mode.commit(t, router, b, clientID, map[string]interface{}{"amount": 29.51})
				assert.Equal(t, wantStatus, code, "over remaining: %s", raw)
				assert.Contains(t, raw, "cannot commit more than the remaining amount")
				assert.Len(t, pcpChildren(t, db, holdID, "APPLIED"), 1)
				assert.Equal(t, before, pcpBalance(t, db, f.dst))

				// Exactly the remaining amount succeeds and closes the hold.
				code, _, raw = mode.commit(t, router, b, clientID, map[string]interface{}{"amount": 29.5})
				require.Equal(t, http.StatusOK, code, raw)
				kids := pcpChildren(t, db, holdID, "APPLIED")
				require.Len(t, kids, 2)
				assert.Equal(t, mul("20.5", int64(precision)), kids[0])
				assert.Equal(t, mul("29.5", int64(precision)), kids[1])
				dst := pcpBalance(t, db, f.dst)
				assert.Equal(t, mul("50", int64(precision)), dst.balance)
				assert.Equal(t, "0", dst.inflightCredit)
				t.Logf("children %v dst %s", kids, dst)
			})
		}
	}
}
