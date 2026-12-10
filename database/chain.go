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

package database

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/blnkfinance/blnk/internal/apierror"
	"github.com/blnkfinance/blnk/model"
	"github.com/lib/pq"
	"go.opentelemetry.io/otel"
)

// chainKey is the partition key of the single global chain. The chain_state
// table is keyed so the chain can be partitioned later without a redesign.
const chainKey = "global"

// ChainBacklogCountCap bounds the backlog count. On an install that is still
// sealing a large history, an exact count would visit every unsealed row on each
// poll tick; past this many the count simply reads as the cap.
const ChainBacklogCountCap = 100000

// ChainPendingTransactions seals the next batch of unchained transactions into
// the global hash chain in a single DB transaction. It locks the one chain_state
// row FOR UPDATE (serializing every chainer instance — a second writer blocks,
// then re-reads the advanced head), scans unchained rows older than cutoff in id
// order, links each onto the head via model.ComputeChainHash, writes their
// chain_* columns, and advances chain_state — all atomically, so a crash mid
// batch loses nothing. Returns the number of rows sealed.
func (d Datasource) ChainPendingTransactions(ctx context.Context, cutoff time.Time, batchSize int) (int, error) {
	ctx, span := otel.Tracer("transaction.database").Start(ctx, "ChainPendingTransactions")
	defer span.End()

	tx, err := d.Conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelDefault})
	if err != nil {
		return 0, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to begin chain transaction", err)
	}
	defer func() { _ = tx.Rollback() }()

	var lastSeq int64
	var head string
	if err := tx.QueryRowContext(ctx,
		`SELECT last_seq, head_hash FROM blnk.chain_state WHERE chain_key = $1 FOR UPDATE`,
		chainKey,
	).Scan(&lastSeq, &head); err != nil {
		return 0, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to lock chain state", err)
	}

	rows, err := tx.QueryContext(ctx, `
		SELECT id, transaction_id, COALESCE(source, ''), COALESCE(destination, ''),
		       COALESCE(amount::text, ''), COALESCE(precise_amount::text, ''),
		       COALESCE(currency, ''), COALESCE(status, ''), COALESCE(reference, ''),
		       created_at
		FROM blnk.transactions
		WHERE chain_seq IS NULL AND created_at < $1
		ORDER BY id ASC
		LIMIT $2`, cutoff, batchSize)
	if err != nil {
		return 0, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to scan unchained transactions", err)
	}

	var batch []chainLink
	for rows.Next() {
		var id int64
		var r model.ChainRow
		if err := rows.Scan(&id, &r.TransactionID, &r.Source, &r.Destination,
			&r.Amount, &r.PreciseAmount, &r.Currency, &r.Status, &r.Reference,
			&r.CreatedAt); err != nil {
			_ = rows.Close()
			return 0, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to read unchained transaction", err)
		}
		prev := head
		head = model.ComputeChainHash(prev, r)
		lastSeq++
		batch = append(batch, chainLink{id: id, seq: lastSeq, prevHash: prev, hash: head})
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return 0, apierror.NewAPIError(apierror.ErrInternalServer, "Error iterating unchained transactions", err)
	}
	// The rows cursor must be closed before issuing further statements on this tx.
	_ = rows.Close()

	if len(batch) == 0 {
		// Commit to release the chain_state lock without advancing.
		if err := tx.Commit(); err != nil {
			return 0, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to commit empty chain batch", err)
		}
		return 0, nil
	}

	if err := writeChainLinksInTx(ctx, tx, batch); err != nil {
		return 0, err
	}

	if _, err := tx.ExecContext(ctx,
		`UPDATE blnk.chain_state SET last_seq = $1, head_hash = $2, updated_at = timezone('UTC', now()) WHERE chain_key = $3`,
		lastSeq, head, chainKey,
	); err != nil {
		return 0, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to advance chain state", err)
	}

	if err := tx.Commit(); err != nil {
		return 0, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to commit chain batch", err)
	}

	span.AddEvent("Chained transaction batch")
	return len(batch), nil
}

// chainLink is the chain position computed for one transaction row.
type chainLink struct {
	id       int64
	seq      int64
	prevHash string
	hash     string
}

// chainLinkUpdateChunkSize bounds how many rows one chain UPDATE carries, so a large
// batch does not build one very large statement.
var chainLinkUpdateChunkSize = 1000

const updateChainLinksQuery = `
		UPDATE blnk.transactions AS t
		SET chain_seq = v.seq, chain_prev_hash = v.prev_hash, chain_hash = v.hash
		FROM unnest($1::bigint[], $2::bigint[], $3::text[], $4::text[]) AS v(id, seq, prev_hash, hash)
		WHERE t.id = v.id`

// writeChainLinksInTx writes the chain columns of a sealed batch with one UPDATE per
// chunk instead of one per row. The sequence numbers and hashes are computed by the
// caller exactly as before, so the rows written are the same. Every row in the chunk
// must be updated; otherwise the batch is rolled back rather than leaving a gap.
func writeChainLinksInTx(ctx context.Context, tx *sql.Tx, links []chainLink) error {
	for start := 0; start < len(links); start += chainLinkUpdateChunkSize {
		end := start + chainLinkUpdateChunkSize
		if end > len(links) {
			end = len(links)
		}
		chunk := links[start:end]
		ids := make([]int64, len(chunk))
		seqs := make([]int64, len(chunk))
		prevHashes := make([]string, len(chunk))
		hashes := make([]string, len(chunk))
		for i, l := range chunk {
			ids[i], seqs[i], prevHashes[i], hashes[i] = l.id, l.seq, l.prevHash, l.hash
		}
		res, err := tx.ExecContext(ctx, updateChainLinksQuery,
			pq.Array(ids), pq.Array(seqs), pq.Array(prevHashes), pq.Array(hashes))
		if err != nil {
			return apierror.NewAPIError(apierror.ErrInternalServer, "Failed to write chain links", err)
		}
		if n, err := res.RowsAffected(); err == nil && n != int64(len(chunk)) {
			return apierror.NewAPIError(apierror.ErrInternalServer,
				fmt.Sprintf("Failed to write chain links: updated %d of %d rows", n, len(chunk)), nil)
		}
	}
	return nil
}

// GetChainState returns the global chain bookmark row.
func (d Datasource) GetChainState(ctx context.Context) (*model.ChainState, error) {
	var s model.ChainState
	err := d.Conn.QueryRowContext(ctx,
		`SELECT chain_key, last_seq, head_hash, genesis_hash, genesis_at, updated_at
		 FROM blnk.chain_state WHERE chain_key = $1`, chainKey,
	).Scan(&s.ChainKey, &s.LastSeq, &s.HeadHash, &s.GenesisHash, &s.GenesisAt, &s.UpdatedAt)
	if err != nil {
		return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to get chain state", err)
	}
	return &s, nil
}

// GetChainedTransactionsAfter returns chained transactions in chain order with
// chain_seq > afterSeq, for the verifier to page through from genesis.
func (d Datasource) GetChainedTransactionsAfter(ctx context.Context, afterSeq int64, limit int) ([]model.ChainedTransaction, error) {
	rows, err := d.Conn.QueryContext(ctx, `
		SELECT chain_seq, COALESCE(chain_prev_hash, ''), COALESCE(chain_hash, ''),
		       transaction_id, COALESCE(source, ''), COALESCE(destination, ''),
		       COALESCE(amount::text, ''), COALESCE(precise_amount::text, ''),
		       COALESCE(currency, ''), COALESCE(status, ''), COALESCE(reference, ''),
		       created_at
		FROM blnk.transactions
		WHERE chain_seq IS NOT NULL AND chain_seq > $1
		ORDER BY chain_seq ASC
		LIMIT $2`, afterSeq, limit)
	if err != nil {
		return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to query chained transactions", err)
	}
	defer func() { _ = rows.Close() }()

	var out []model.ChainedTransaction
	for rows.Next() {
		var ct model.ChainedTransaction
		if err := rows.Scan(&ct.ChainSeq, &ct.ChainPrevHash, &ct.ChainHash,
			&ct.Row.TransactionID, &ct.Row.Source, &ct.Row.Destination,
			&ct.Row.Amount, &ct.Row.PreciseAmount, &ct.Row.Currency, &ct.Row.Status,
			&ct.Row.Reference, &ct.Row.CreatedAt); err != nil {
			return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to scan chained transaction", err)
		}
		out = append(out, ct)
	}
	if err := rows.Err(); err != nil {
		return nil, apierror.NewAPIError(apierror.ErrInternalServer, "Error iterating chained transactions", err)
	}
	return out, nil
}

// CountUnchainedTransactions returns how many transactions older than cutoff are
// still unchained — the chainer's backlog, for the lag metric. The count stops
// at ChainBacklogCountCap so it stays cheap while a large history is sealed.
func (d Datasource) CountUnchainedTransactions(ctx context.Context, cutoff time.Time) (int64, error) {
	var n int64
	if err := d.Conn.QueryRowContext(ctx,
		`SELECT count(*) FROM (
			SELECT 1 FROM blnk.transactions WHERE chain_seq IS NULL AND created_at < $1 LIMIT $2
		) AS pending`, cutoff, ChainBacklogCountCap,
	).Scan(&n); err != nil {
		return 0, apierror.NewAPIError(apierror.ErrInternalServer, "Failed to count unchained transactions", err)
	}
	return n, nil
}
