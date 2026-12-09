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
	"math/big"
	"sync/atomic"
	"testing"
	"time"

	"github.com/brianvoe/gofakeit/v6"
	migrate "github.com/rubenv/sql-migrate"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/internal/cache"
	"github.com/blnkfinance/blnk/model"
)

var chainScratchSeq atomic.Int64

// newScratchChainBlnk returns a Blnk backed by its own freshly migrated
// database. The chain is one global sequence over the whole transactions table,
// so checks like "every row is sealed" and "verify-chain passes" need a database
// that holds only this test's rows. The shared test database does not.
func newScratchChainBlnk(t testing.TB, hashChain config.HashChainConfig) (*Blnk, *database.Datasource) {
	t.Helper()

	admin, err := sql.Open("postgres", "postgres://postgres:@localhost:5432/blnk?sslmode=disable")
	require.NoError(t, err)
	require.NoError(t, admin.Ping(), "Postgres must be running for the chain tests")

	name := fmt.Sprintf("blnk_chain_scratch_%d_%d", time.Now().UnixNano()%1_000_000_000, chainScratchSeq.Add(1))
	_, err = admin.Exec("CREATE DATABASE " + name)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = admin.Exec("DROP DATABASE IF EXISTS " + name + " WITH (FORCE)")
		_ = admin.Close()
	})

	dsn := "postgres://postgres:@localhost:5432/" + name + "?sslmode=disable"
	dsCfg := config.DataSourceConfig{Dns: dsn}
	migDB, err := database.ConnectDB(dsCfg)
	require.NoError(t, err)
	migrate.SetSchema("blnk")
	_, err = migrate.Exec(migDB, "postgres", migrate.EmbedFileSystemMigrationSource{FileSystem: SQLFiles, Root: "sql"}, migrate.Up)
	require.NoError(t, err)
	_ = migDB.Close()

	cnf := &config.Configuration{
		Redis:      config.RedisConfig{Dns: "localhost:6379"},
		DataSource: dsCfg,
		Queue: config.QueueConfig{
			WebhookQueue:     "webhook_queue_chain_default",
			IndexQueue:       "index_queue_chain_default",
			TransactionQueue: "transaction_queue_chain_default",
			NumberOfQueues:   1,
		},
		Transaction: config.TransactionConfig{
			BatchSize:    100,
			MaxQueueSize: 1000,
			MaxWorkers:   2,
			LockDuration: 30 * time.Second,
			HashChain:    hashChain,
		},
	}
	config.ConfigStore.Store(cnf)

	// database.NewDataSource returns one process-wide connection, which other
	// tests in this package already own, so build a private datasource instead.
	conn, err := database.ConnectDB(dsCfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	_, err = conn.Exec("SET search_path TO blnk")
	require.NoError(t, err)
	chainCache, err := cache.NewCache()
	require.NoError(t, err)
	ds := &database.Datasource{Conn: conn, Cache: chainCache}
	b, err := NewBlnk(ds)
	require.NoError(t, err)
	return b, ds
}

func recordInflightTxn(t *testing.T, b *Blnk, src, dst string, amount float64) *model.Transaction {
	t.Helper()
	draft := &model.Transaction{
		TransactionID:  model.GenerateUUIDWithSuffix("txn"),
		Reference:      "ref_" + gofakeit.UUID(),
		Source:         src,
		Destination:    dst,
		Amount:         amount,
		Precision:      100,
		Currency:       "USD",
		AllowOverdraft: true,
		SkipQueue:      true,
		Inflight:       true,
		Status:         StatusInflight,
	}
	model.ApplyPrecision(draft)
	txn, err := b.RecordTransaction(context.Background(), draft)
	require.NoError(t, err)
	require.Equal(t, StatusInflight, txn.Status)
	return txn
}

// mixedWorkload records every kind of transaction row the engine writes: plain
// applied payments, a refund, a held payment committed in two parts, a held
// payment that is voided, and one that is voided then refunded.
func mixedWorkload(t *testing.T, b *Blnk, ds database.IDataSource) {
	t.Helper()
	ctx := context.Background()
	src, dst := newBalancePair(t, ds)
	// Fund the source so the refund of a voided hold, which reopens the hold on
	// the source, has money to hold.
	funder, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: "general_ledger_id"})
	require.NoError(t, err)
	recordAppliedTxn(t, b, funder.BalanceID, src.BalanceID, 500)

	applied := recordAppliedTxn(t, b, src.BalanceID, dst.BalanceID, 40)
	recordAppliedTxn(t, b, dst.BalanceID, src.BalanceID, 15)

	_, err = b.RefundTransaction(ctx, applied.TransactionID, true)
	require.NoError(t, err)

	held := recordInflightTxn(t, b, src.BalanceID, dst.BalanceID, 100)
	_, err = b.CommitInflightTransaction(ctx, held.TransactionID, big.NewInt(4000))
	require.NoError(t, err)
	_, err = b.CommitInflightTransaction(ctx, held.TransactionID, big.NewInt(6000))
	require.NoError(t, err)

	voided := recordInflightTxn(t, b, src.BalanceID, dst.BalanceID, 25)
	_, err = b.VoidInflightTransaction(ctx, voided.TransactionID)
	require.NoError(t, err)

	voidedThenRefunded := recordInflightTxn(t, b, src.BalanceID, dst.BalanceID, 30)
	voidRow, err := b.VoidInflightTransaction(ctx, voidedThenRefunded.TransactionID)
	require.NoError(t, err)
	_, err = b.RefundTransaction(ctx, voidRow.TransactionID, true)
	require.NoError(t, err)

}

func countRows(t *testing.T, ds *database.Datasource, query string, args ...any) int64 {
	t.Helper()
	var n int64
	require.NoError(t, ds.Conn.QueryRowContext(context.Background(), query, args...).Scan(&n))
	return n
}

// waitUntilSealed waits until the processor has left nothing unsealed.
func waitUntilSealed(t *testing.T, ds *database.Datasource) {
	t.Helper()
	require.Eventually(t, func() bool {
		return countRows(t, ds, `SELECT count(*) FROM blnk.transactions WHERE chain_seq IS NULL`) == 0
	}, 30*time.Second, 50*time.Millisecond, "the chainer should seal every transaction")
}

// TestChain_StartsCleanlyOnDatabaseWithUnchainedHistory is the upgrade case: the
// database already holds transactions that were written while the chain was off
// (so every chain_seq is NULL). Turning the chain on must seal that history and
// the transactions that keep arriving, and verify-chain must never report the
// still-unsealed rows as a break.
func TestChain_StartsCleanlyOnDatabaseWithUnchainedHistory(t *testing.T) {
	b, ds := newScratchChainBlnk(t, config.HashChainConfig{Enabled: true})
	ctx := context.Background()

	// History written with the chain off.
	for i := 0; i < 3; i++ {
		mixedWorkload(t, b, ds)
	}
	history := countRows(t, ds, `SELECT count(*) FROM blnk.transactions`)
	require.Greater(t, history, int64(20))
	require.Equal(t, history, countRows(t, ds, `SELECT count(*) FROM blnk.transactions WHERE chain_seq IS NULL`),
		"nothing is sealed before the chainer has run")

	// verify-chain on an empty chain with unsealed history is not a break.
	res, err := b.VerifyChain(ctx, nil)
	require.NoError(t, err)
	assert.True(t, res.Verified, "unsealed rows are not part of the chain, so they cannot break it: %s", res.Reason)
	assert.Equal(t, int64(0), res.LastSeq)
	state, err := ds.GetChainState(ctx)
	require.NoError(t, err)
	assert.Equal(t, model.ChainGenesisHash, state.HeadHash, "the chain starts at genesis")

	// A first small pass seals only part of the history. The chain is still valid.
	n, err := ds.ChainPendingTransactions(ctx, time.Now().UTC().Add(time.Minute), 7)
	require.NoError(t, err)
	require.Equal(t, 7, n)
	res, err = b.VerifyChain(ctx, nil)
	require.NoError(t, err)
	assert.True(t, res.Verified, "a partly sealed history must verify: %s", res.Reason)
	assert.Equal(t, int64(7), res.LastSeq)

	// Now run the real processor, small batches, while new transactions arrive.
	p := NewChainProcessor(b)
	p.pollInterval = 20 * time.Millisecond
	p.trailingDelay = 0
	p.batchSize = 5
	p.Start(ctx)
	defer p.Stop()
	for i := 0; i < 2; i++ {
		mixedWorkload(t, b, ds)
	}
	waitUntilSealed(t, ds)
	p.Stop()

	total := countRows(t, ds, `SELECT count(*) FROM blnk.transactions`)
	require.Greater(t, total, history)

	res, err = b.VerifyChain(ctx, nil)
	require.NoError(t, err)
	require.True(t, res.Verified, "chain must verify after sealing history and live traffic: %s (seq %d, txn %s)", res.Reason, res.BrokenSeq, res.BrokenTxnID)
	assert.Equal(t, total, res.LastSeq, "every row sits in the chain exactly once")

	// Sequence numbers are 1..N with no gaps or repeats.
	assert.Equal(t, total, countRows(t, ds, `SELECT count(DISTINCT chain_seq) FROM blnk.transactions WHERE chain_seq BETWEEN 1 AND $1`, total))

	// The pre-existing history was sealed oldest-first: the first <history> chain
	// positions are the first <history> rows by id.
	assert.Equal(t, history, countRows(t, ds, `
		SELECT count(*) FROM (
			SELECT chain_seq, row_number() OVER (ORDER BY id) AS rn FROM blnk.transactions
		) r WHERE rn <= $1 AND chain_seq = rn`, history))

	backlog, err := b.ChainBacklog(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(0), backlog)
}

// TestChain_VerifyPassesAfterMixedWorkload runs applied, refunded, held,
// committed and voided transactions with the chainer running the
// whole time, and checks that verify-chain passes. It then confirms that
// tampering with a sealed row is caught.
func TestChain_VerifyPassesAfterMixedWorkload(t *testing.T) {
	b, ds := newScratchChainBlnk(t, config.HashChainConfig{Enabled: true})
	ctx := context.Background()

	p := NewChainProcessor(b)
	p.pollInterval = 20 * time.Millisecond
	p.trailingDelay = 0
	p.batchSize = 10
	p.Start(ctx)
	defer p.Stop()

	for i := 0; i < 4; i++ {
		mixedWorkload(t, b, ds)
	}
	waitUntilSealed(t, ds)
	p.Stop()

	statuses := map[string]bool{}
	rows, err := ds.Conn.QueryContext(ctx, `SELECT DISTINCT status FROM blnk.transactions`)
	require.NoError(t, err)
	for rows.Next() {
		var s string
		require.NoError(t, rows.Scan(&s))
		statuses[s] = true
	}
	require.NoError(t, rows.Close())
	for _, want := range []string{StatusApplied, StatusInflight, StatusVoid} {
		assert.True(t, statuses[want], "the workload should have produced %s rows (got %v)", want, statuses)
	}

	res, err := b.VerifyChain(ctx, nil)
	require.NoError(t, err)
	require.True(t, res.Verified, "verify-chain must pass after a mixed workload: %s (seq %d, txn %s)", res.Reason, res.BrokenSeq, res.BrokenTxnID)
	total := countRows(t, ds, `SELECT count(*) FROM blnk.transactions`)
	assert.Equal(t, total, res.LastSeq)

	// The chain still means something: changing a sealed amount (by bypassing the
	// immutability trigger, as someone with database access could) is caught.
	_, err = ds.Conn.ExecContext(ctx, `ALTER TABLE blnk.transactions DISABLE TRIGGER prevent_transaction_update_trigger`)
	require.NoError(t, err)
	_, err = ds.Conn.ExecContext(ctx, `UPDATE blnk.transactions SET precise_amount = precise_amount + 1 WHERE chain_seq = 3`)
	require.NoError(t, err)
	_, err = ds.Conn.ExecContext(ctx, `ALTER TABLE blnk.transactions ENABLE TRIGGER prevent_transaction_update_trigger`)
	require.NoError(t, err)
	res, err = b.VerifyChain(ctx, nil)
	require.NoError(t, err)
	assert.False(t, res.Verified)
	assert.Equal(t, int64(3), res.BrokenSeq)
}

// TestChain_SealingDoesNotFloodTheAuditJournal checks that the extra UPDATE the
// chainer does on every row is not copied into blnk.transaction_journal, while
// real updates (metadata changes) still are.
func TestChain_SealingDoesNotFloodTheAuditJournal(t *testing.T) {
	b, ds := newScratchChainBlnk(t, config.HashChainConfig{Enabled: true})
	ctx := context.Background()
	src, dst := newBalancePair(t, ds)
	txn := recordAppliedTxn(t, b, src.BalanceID, dst.BalanceID, 10)
	recordAppliedTxn(t, b, dst.BalanceID, src.BalanceID, 5)

	journalUpdates := func() int64 {
		return countRows(t, ds, `SELECT count(*) FROM blnk.transaction_journal WHERE action_type = 'UPDATE'`)
	}
	before := journalUpdates()
	chainAll(t, ds)
	assert.Equal(t, int64(0), countRows(t, ds, `SELECT count(*) FROM blnk.transactions WHERE chain_seq IS NULL`))
	assert.Equal(t, before, journalUpdates(), "sealing must not write audit-journal rows")

	_, err := ds.Conn.ExecContext(ctx, `UPDATE blnk.transactions SET meta_data = '{"note":"x"}'::jsonb WHERE transaction_id = $1`, txn.TransactionID)
	require.NoError(t, err)
	assert.Equal(t, before+1, journalUpdates(), "a real update must still be journaled")
}

// TestStartHashChainIfEnabled covers the on/off switch the server uses.
func TestStartHashChainIfEnabled(t *testing.T) {
	t.Run("on starts the chainer and seals new transactions", func(t *testing.T) {
		b, ds := newScratchChainBlnk(t, config.HashChainConfig{Enabled: true, PollInterval: 20 * time.Millisecond, TrailingDelay: time.Millisecond, BatchSize: 50})
		src, dst := newBalancePair(t, ds)
		recordAppliedTxn(t, b, src.BalanceID, dst.BalanceID, 9)

		p := StartHashChainIfEnabled(context.Background(), b)
		require.NotNil(t, p)
		defer p.Stop()
		assert.True(t, p.IsRunning())
		waitUntilSealed(t, ds)
		res, err := b.VerifyChain(context.Background(), nil)
		require.NoError(t, err)
		assert.True(t, res.Verified)
		assert.Equal(t, int64(1), res.LastSeq)
	})

	t.Run("explicit off starts nothing and leaves rows unsealed", func(t *testing.T) {
		b, ds := newScratchChainBlnk(t, config.HashChainConfig{Enabled: false, PollInterval: 20 * time.Millisecond, TrailingDelay: time.Millisecond})
		src, dst := newBalancePair(t, ds)
		recordAppliedTxn(t, b, src.BalanceID, dst.BalanceID, 9)

		assert.Nil(t, StartHashChainIfEnabled(context.Background(), b))
		time.Sleep(300 * time.Millisecond)
		assert.Equal(t, int64(1), countRows(t, ds, `SELECT count(*) FROM blnk.transactions WHERE chain_seq IS NULL`),
			"with the chain off, nothing is sealed")
		// verify-chain still works on a chain that was never started.
		res, err := b.VerifyChain(context.Background(), nil)
		require.NoError(t, err)
		assert.True(t, res.Verified)
		assert.Equal(t, int64(0), res.LastSeq)
	})
}

func TestChainProcessor_ThrottlesRepeatedErrorLogs(t *testing.T) {
	p := &ChainProcessor{}
	boom := fmt.Errorf("relation blnk.chain_state does not exist")
	p.logSealError(boom)
	assert.Equal(t, 0, p.suppressedErrs, "the first failure is logged")
	for i := 0; i < 10; i++ {
		p.logSealError(boom)
	}
	assert.Equal(t, 10, p.suppressedErrs, "repeats inside the interval are counted, not logged")
	p.lastErrLog = time.Now().Add(-2 * chainErrorLogInterval)
	p.logSealError(boom)
	assert.Equal(t, 0, p.suppressedErrs, "after the interval the failure is logged again and the count resets")
}
