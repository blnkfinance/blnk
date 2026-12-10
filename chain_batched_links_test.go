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

package blnk

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/brianvoe/gofakeit/v6"
	"github.com/stretchr/testify/require"

	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/model"
)

// chainPendingPerRow is the chainer as it was before chain links were written in
// one statement per chunk: the same scan and hash computation, then one UPDATE per
// row. It is the reference the batched writer is compared against.
func chainPendingPerRow(t *testing.T, conn *sql.DB, cutoff time.Time, batchSize int) int {
	t.Helper()
	ctx := context.Background()
	tx, err := conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()

	var lastSeq int64
	var head string
	require.NoError(t, tx.QueryRowContext(ctx,
		`SELECT last_seq, head_hash FROM blnk.chain_state WHERE chain_key = 'global' FOR UPDATE`).Scan(&lastSeq, &head))
	rows, err := tx.QueryContext(ctx, `
		SELECT id, transaction_id, COALESCE(source, ''), COALESCE(destination, ''),
		       COALESCE(amount::text, ''), COALESCE(precise_amount::text, ''),
		       COALESCE(currency, ''), COALESCE(status, ''), COALESCE(reference, ''),
		       created_at
		FROM blnk.transactions
		WHERE chain_seq IS NULL AND created_at < $1
		ORDER BY id ASC
		LIMIT $2`, cutoff, batchSize)
	require.NoError(t, err)
	type link struct {
		id, seq        int64
		prevHash, hash string
	}
	var batch []link
	for rows.Next() {
		var id int64
		var r model.ChainRow
		require.NoError(t, rows.Scan(&id, &r.TransactionID, &r.Source, &r.Destination,
			&r.Amount, &r.PreciseAmount, &r.Currency, &r.Status, &r.Reference, &r.CreatedAt))
		prev := head
		head = model.ComputeChainHash(prev, r)
		lastSeq++
		batch = append(batch, link{id: id, seq: lastSeq, prevHash: prev, hash: head})
	}
	require.NoError(t, rows.Err())
	_ = rows.Close()
	for _, l := range batch {
		_, err := tx.ExecContext(ctx,
			`UPDATE blnk.transactions SET chain_seq = $1, chain_prev_hash = $2, chain_hash = $3 WHERE id = $4`,
			l.seq, l.prevHash, l.hash, l.id)
		require.NoError(t, err)
	}
	if len(batch) > 0 {
		_, err = tx.ExecContext(ctx,
			`UPDATE blnk.chain_state SET last_seq = $1, head_hash = $2, updated_at = timezone('UTC', now()) WHERE chain_key = 'global'`,
			lastSeq, head)
		require.NoError(t, err)
	}
	require.NoError(t, tx.Commit())
	return len(batch)
}

// chainSnapshot is everything sealing can change: every transaction row in full
// (as text, in id order), the chain state, and the audit journal.
type chainSnapshot struct {
	rows       []string
	lastSeq    int64
	headHash   string
	journalLen int64
}

func takeChainSnapshot(t *testing.T, ds *database.Datasource) chainSnapshot {
	t.Helper()
	ctx := context.Background()
	rows, err := ds.Conn.QueryContext(ctx, `SELECT row_to_json(t)::text FROM blnk.transactions t ORDER BY id`)
	require.NoError(t, err)
	var s chainSnapshot
	for rows.Next() {
		var row string
		require.NoError(t, rows.Scan(&row))
		s.rows = append(s.rows, row)
	}
	require.NoError(t, rows.Err())
	_ = rows.Close()
	require.NoError(t, ds.Conn.QueryRowContext(ctx,
		`SELECT last_seq, head_hash FROM blnk.chain_state WHERE chain_key = 'global'`).Scan(&s.lastSeq, &s.headHash))
	s.journalLen = countRows(t, ds, `SELECT count(*) FROM blnk.transaction_journal`)
	return s
}

// unseal puts the chain back to genesis so the same rows can be sealed again.
func unseal(t *testing.T, ds *database.Datasource) {
	t.Helper()
	ctx := context.Background()
	_, err := ds.Conn.ExecContext(ctx, `UPDATE blnk.transactions SET chain_seq = NULL, chain_prev_hash = NULL, chain_hash = NULL`)
	require.NoError(t, err)
	_, err = ds.Conn.ExecContext(ctx, `UPDATE blnk.chain_state SET last_seq = 0, head_hash = genesis_hash WHERE chain_key = 'global'`)
	require.NoError(t, err)
}

func TestChain_BatchedLinkWritesMatchPerRowWrites(t *testing.T) {
	b, ds := newScratchChainBlnk(t, config.HashChainConfig{Enabled: true})
	mixedWorkload(t, b, ds)
	src, dst := newBalancePair(t, ds)
	funder, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: "general_ledger_id"})
	require.NoError(t, err)
	recordAppliedTxn(t, b, funder.BalanceID, src.BalanceID, 10000)
	for i := 0; i < 230; i++ {
		recordAppliedTxn(t, b, src.BalanceID, dst.BalanceID, float64(1+i%7))
	}
	// Rows written by a coalesced batch, which go in through COPY.
	copies := queueOverlapTransactions(t, b, src.BalanceID, dst.BalanceID, 40)
	require.NoError(t, b.persistQueuedTransactionBatch(context.Background(), copies))

	cutoff := time.Now().Add(time.Hour)
	const batchSize = 97 // several batches, the last one partial
	unseal(t, ds)
	before := takeChainSnapshot(t, ds)
	require.Greater(t, len(before.rows), 300)

	for chainPendingPerRow(t, ds.Conn, cutoff, batchSize) == batchSize {
	}
	perRow := takeChainSnapshot(t, ds)
	require.Equal(t, int64(len(before.rows)), perRow.lastSeq, "the reference must seal every row")

	unseal(t, ds)
	for {
		n, err := ds.ChainPendingTransactions(context.Background(), cutoff, batchSize)
		require.NoError(t, err)
		if n < batchSize {
			break
		}
	}
	batched := takeChainSnapshot(t, ds)

	require.Equal(t, perRow.lastSeq, batched.lastSeq)
	require.Equal(t, perRow.headHash, batched.headHash)
	require.Equal(t, perRow.journalLen, batched.journalLen, "sealing must not write audit-journal rows either way")
	require.Equal(t, before.journalLen, batched.journalLen)
	require.Equal(t, len(perRow.rows), len(batched.rows))
	for i := range perRow.rows {
		require.Equal(t, perRow.rows[i], batched.rows[i], "row %d must be identical", i)
	}

	res, err := b.VerifyChain(context.Background(), nil)
	require.NoError(t, err)
	require.True(t, res.Verified, fmt.Sprintf("%+v", res))
}

func TestRecordTransactionsWithBalancesAndOutboxes_DuplicateReferenceFailsTheBatch(t *testing.T) {
	_, ds := newScratchChainBlnk(t, config.HashChainConfig{Enabled: true})
	ctx := context.Background()
	src, dst := newBalancePair(t, ds)
	newTxn := func(reference string) *model.Transaction {
		txn := &model.Transaction{
			TransactionID: model.GenerateUUIDWithSuffix("txn"),
			Reference:     reference,
			Source:        src.BalanceID,
			Destination:   dst.BalanceID,
			Amount:        1,
			Precision:     100,
			Currency:      "USD",
			Status:        StatusApplied,
			CreatedAt:     time.Now(),
		}
		model.ApplyPrecision(txn)
		return txn
	}
	record := func(txns ...*model.Transaction) error {
		// Fresh balances each time: a failed batch must not leave the next call with a
		// stale version.
		source, err := ds.GetBalanceByIDLite(src.BalanceID)
		require.NoError(t, err)
		destination, err := ds.GetBalanceByIDLite(dst.BalanceID)
		require.NoError(t, err)
		_, err = ds.RecordTransactionsWithBalancesAndOutboxes(ctx, txns, source, destination, nil)
		return err
	}
	count := func() int64 { return countRows(t, ds, `SELECT count(*) FROM blnk.transactions`) }
	before := count()

	shared := "ref_" + gofakeit.UUID()
	err := record(newTxn("ref_"+gofakeit.UUID()), newTxn(shared), newTxn(shared))
	require.Error(t, err, "two rows with one reference must fail the batch")
	require.Equal(t, before, count(), "a failed batch must write nothing")

	existing := newTxn("ref_" + gofakeit.UUID())
	require.NoError(t, record(existing))
	err = record(newTxn("ref_"+gofakeit.UUID()), newTxn(existing.Reference))
	require.Error(t, err, "a reference already in the table must fail the batch")
	require.Equal(t, before+1, count())
}
