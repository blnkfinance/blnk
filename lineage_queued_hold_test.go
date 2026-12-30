package blnk

import (
	"context"
	"database/sql"
	"fmt"
	"math/big"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/model"
	_ "github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

// processQueuedAsWorker applies a QUEUED row the way the queue worker and
// stuck-queue recovery do: it processes the queue copy, whose reference ends
// in "_q" and whose parent is the QUEUED row.
func processQueuedAsWorker(t *testing.T, e *lineageVoidRefundEnv, queuedID string) (*model.Transaction, error) {
	t.Helper()
	stored, err := e.ds.GetTransaction(e.ctx, queuedID)
	require.NoError(t, err)
	require.Equal(t, StatusQueued, stored.Status)
	copy := createQueueCopy(stored, stored.Reference)
	require.Equal(t, stored.Reference+"_q", copy.Reference)
	// The row read back from Postgres has no flag columns; they are kept in
	// meta_data, as stuck-queue recovery reads them back.
	restoreTransactionFlagsFromMetadata(copy)
	return e.blnk.ProcessQueuedTransaction(e.ctx, copy, false)
}

// lineageOutboxDB returns the database connection the test environment wrote to,
// avoiding mismatches if another test initialized the process-wide datasource
// singleton with a different DSN.
func lineageOutboxDB(t *testing.T, ds database.IDataSource) *sql.DB {
	t.Helper()
	if pg, ok := ds.(*database.Datasource); ok && pg.Conn != nil {
		return pg.Conn
	}
	db, err := sql.Open("postgres", lineageTestDSN())
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// outboxRowsForTxn counts the lineage outbox entries written for one
// transaction, optionally only those of the given lineage types.
func outboxRowsForTxn(t *testing.T, ds database.IDataSource, transactionID string, lineageTypes ...string) int {
	t.Helper()
	query := "SELECT count(*) FROM blnk.lineage_outbox WHERE transaction_id = $1"
	args := []interface{}{transactionID}
	for i, lt := range lineageTypes {
		if i == 0 {
			query += " AND lineage_type IN ("
		} else {
			query += ", "
		}
		args = append(args, lt)
		query += fmt.Sprintf("$%d", len(args))
	}
	if len(lineageTypes) > 0 {
		query += ")"
	}
	var n int
	require.NoError(t, lineageOutboxDB(t, ds).QueryRow(query, args...).Scan(&n))
	return n
}

// holdLineageTypes are the outbox entries that reserve a hold's funds on the
// shadow balances. A commit or void records a shadow settlement instead.
var holdLineageTypes = []string{"credit", "debit", "both"}

// queuedCreditHold queues (or applies directly) a 75.00 inflight credit hold on
// a tracked balance.
func queuedCreditHold(t *testing.T, e *lineageVoidRefundEnv, name string, skipQueue bool) (*model.Balance, *model.Transaction) {
	t.Helper()
	balance := e.trackedBalance(t, name)
	hold, err := e.blnk.QueueTransaction(e.ctx, &model.Transaction{
		Reference: fmt.Sprintf("%s_%s", name, e.suffix), Source: "@world", Destination: balance.BalanceID,
		Amount: 75, Currency: "USD", AllowOverdraft: true, Precision: 100, Inflight: true, SkipQueue: skipQueue,
		MetaData: map[string]interface{}{"BLNK_LINEAGE_PROVIDER": "bank"},
	})
	require.NoError(t, err)
	return &balance, hold
}

func shadowOf(t *testing.T, e *lineageVoidRefundEnv, balanceID string) string {
	t.Helper()
	mappings, err := pollForLineageMappings(e.ctx, e.ds, balanceID, 1, 100*time.Millisecond, 10*time.Second)
	require.NoError(t, err)
	require.Len(t, mappings, 1)
	return mappings[0].ShadowBalanceID
}

func shadowInflight(e *lineageVoidRefundEnv, shadowID string, want int64) func(*testing.T) bool {
	return e.balanceIs(shadowID, func(b *model.Balance) bool { return amountIs(b.InflightDebitBalance, want) })
}

// A hold records its lineage reservation however it is applied: directly, or
// through the queue copy of a QUEUED row, plain or reopened by a void refund.
func TestQueuedInflightHoldLineage(t *testing.T) {
	cases := []struct {
		name   string
		refund bool
		queued bool
	}{
		{"plain_hold_sync", false, false},
		{"plain_hold_queued", false, true},
		{"reopened_hold_sync", true, false},
		{"reopened_hold_queued", true, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newLineageVoidRefundEnv(t)
			// A refunded hold is created directly, so it can be voided and
			// reopened; only the reopened hold goes through the queue.
			balance, hold := queuedCreditHold(t, e, "QueuedLineage", tc.refund || !tc.queued)
			shadowID := ""
			if tc.refund || !tc.queued {
				shadowID = shadowOf(t, e, balance.BalanceID)
				e.eventually(t, "shadow holds 75.00", shadowInflight(e, shadowID, 7500))
			}

			applied := hold
			if tc.refund {
				voided, err := e.blnk.VoidInflightTransaction(e.ctx, hold.TransactionID)
				require.NoError(t, err)
				e.eventually(t, "shadow released", shadowInflight(e, shadowID, 0))
				applied, err = e.blnk.RefundTransaction(e.ctx, voided.TransactionID, !tc.queued)
				require.NoError(t, err)
			}
			if tc.queued {
				var err error
				applied, err = processQueuedAsWorker(t, e, applied.TransactionID)
				require.NoError(t, err)
				require.NotEmpty(t, applied.ParentTransaction, "a queue copy has the QUEUED row as its parent")
			}
			require.Equal(t, StatusInflight, applied.Status)
			require.Equal(t, 1, outboxRowsForTxn(t, e.ds, applied.TransactionID, holdLineageTypes...),
				"the hold must record its lineage reservation")

			if shadowID == "" {
				shadowID = shadowOf(t, e, balance.BalanceID)
			}
			e.eventually(t, "shadow holds 75.00", shadowInflight(e, shadowID, 7500))
		})
	}
}

// Committing a queued hold records the settlement of the reservation the hold
// made, not a second reservation. This holds for a commit applied directly and
// for a queued commit.
func TestCommitOfQueuedHoldStillSkipsHoldLineage(t *testing.T) {
	for _, queuedCommit := range []bool{false, true} {
		name := "sync_commit"
		if queuedCommit {
			name = "queued_commit"
		}
		t.Run(name, func(t *testing.T) {
			e := newLineageVoidRefundEnv(t)
			balance, queued := queuedCreditHold(t, e, "QueuedCommit", false)
			hold, err := processQueuedAsWorker(t, e, queued.TransactionID)
			require.NoError(t, err)
			shadowID := shadowOf(t, e, balance.BalanceID)
			e.eventually(t, "shadow holds 75.00", shadowInflight(e, shadowID, 7500))

			var commit *model.Transaction
			if queuedCommit {
				// What a queued commit payload holds: the hold's row with the
				// COMMIT status, the hold as its parent, and the hold's
				// inflight flag still in its meta_data.
				stored, getErr := e.ds.GetTransaction(e.ctx, hold.TransactionID)
				require.NoError(t, getErr)
				payload := stored.Clone()
				payload.MetaData = cloneMetadata(stored.MetaData)
				payload.Status = StatusCommit
				payload.Inflight = false
				payload.ParentTransaction = stored.TransactionID
				payload.TransactionID = model.GenerateUUIDWithSuffix("txn")
				payload.Reference = model.GenerateUUIDWithSuffix("ref")
				payload.CreatedAt = time.Now()
				require.Equal(t, true, payload.MetaData["inflight"])
				commit, err = e.blnk.ProcessQueuedTransaction(e.ctx, payload, false)
			} else {
				commit, err = e.blnk.CommitInflightTransaction(e.ctx, hold.TransactionID, nil)
			}
			require.NoError(t, err)
			require.Equal(t, StatusApplied, commit.Status)
			require.Equal(t, hold.TransactionID, commit.ParentTransaction)

			require.Zero(t, outboxRowsForTxn(t, e.ds, commit.TransactionID, holdLineageTypes...), "a commit must not reserve the funds again")
			e.eventually(t, "the shadow settles with the main balance", e.balanceIs(shadowID, func(b *model.Balance) bool {
				return amountIs(b.InflightDebitBalance, 0) && amountIs(b.DebitBalance, 7500)
			}))
		})
	}
}

// Replaying a queued hold must not reserve its funds twice: a retried worker
// task, and stuck-queue recovery, whichever applies the hold first.
func TestReplayOfQueuedHoldDoesNotReserveTwice(t *testing.T) {
	t.Run("worker_then_replay_and_recovery", func(t *testing.T) {
		e := newLineageVoidRefundEnv(t)
		balance, queued := queuedCreditHold(t, e, "ReplayWorker", false)
		hold, err := processQueuedAsWorker(t, e, queued.TransactionID)
		require.NoError(t, err)
		shadowID := shadowOf(t, e, balance.BalanceID)
		e.eventually(t, "shadow holds 75.00", shadowInflight(e, shadowID, 7500))

		requireReplayIsRefused(t, e, queued.TransactionID, hold.TransactionID)

		// Recovery sees the placeholder again, as when it was scanned before
		// the worker finished.
		recoverStuck(t, e, queued.TransactionID)
		requireHoldReservedOnce(t, e, hold, shadowID)
	})

	t.Run("recovery_then_worker_retry", func(t *testing.T) {
		e := newLineageVoidRefundEnv(t)
		balance, queued := queuedCreditHold(t, e, "ReplayRecovery", false)

		recoverStuck(t, e, queued.TransactionID)
		hold, err := e.ds.GetTransactionByRef(e.ctx, queued.Reference+"_q")
		require.NoError(t, err, "recovery applies the stuck hold through its queue copy")
		require.Equal(t, StatusInflight, hold.Status)
		shadowID := shadowOf(t, e, balance.BalanceID)

		requireReplayIsRefused(t, e, queued.TransactionID, hold.TransactionID)

		recoverStuck(t, e, queued.TransactionID)
		requireHoldReservedOnce(t, e, &hold, shadowID)
	})
}

// requireReplayIsRefused applies the queue copy of an already applied hold
// again. It is refused as a duplicate reference, or answered with the hold that
// was already applied; it never creates a second one.
func requireReplayIsRefused(t *testing.T, e *lineageVoidRefundEnv, queuedID, appliedID string) {
	t.Helper()
	replayed, err := processQueuedAsWorker(t, e, queuedID)
	if err != nil {
		require.True(t, IsDuplicateReferenceError(err), "%v", err)
		return
	}
	require.Equal(t, appliedID, replayed.TransactionID, "a replay must return the hold that was applied")
}

// recoverStuck replays one QUEUED placeholder through stuck-queue recovery. The
// scan itself is left out: a shared test database holds other stuck rows, and
// the replay of this one is what matters. Replaying a row that already has its
// result fails as a duplicate, which recovery treats as done.
func recoverStuck(t *testing.T, e *lineageVoidRefundEnv, queuedID string) {
	t.Helper()
	stored, err := e.ds.GetTransaction(e.ctx, queuedID)
	require.NoError(t, err)
	_ = NewQueuedTransactionRecoveryProcessor(e.blnk).processStuckTransaction(e.ctx, stored)
}

func requireHoldReservedOnce(t *testing.T, e *lineageVoidRefundEnv, hold *model.Transaction, shadowID string) {
	t.Helper()
	require.Equal(t, 1, outboxRowsForTxn(t, e.ds, hold.TransactionID, holdLineageTypes...))
	e.eventually(t, "shadow holds 75.00", shadowInflight(e, shadowID, 7500))
	// Give a second, wrongly queued reservation time to show up.
	time.Sleep(500 * time.Millisecond)
	require.True(t, shadowInflight(e, shadowID, 7500)(t), "the shadow must hold the funds once")
	var rows int
	require.NoError(t, lineageOutboxDB(t, e.ds).QueryRowContext(context.Background(),
		"SELECT count(*) FROM blnk.lineage_outbox WHERE transaction_id IN (SELECT transaction_id FROM blnk.transactions WHERE parent_transaction = $1)",
		hold.ParentTransaction).Scan(&rows))
	require.Equal(t, 1, rows, "only one copy of the queued hold may record lineage")
}

// prepareTransactionOutbox skips a row that settles a hold, which carries the
// hold's inflight flag in its meta_data without being inflight itself, and
// records lineage for a hold, whatever its parent is.
func TestPrepareTransactionOutboxSkipsOnlyCommitsOfAHold(t *testing.T) {
	source := &model.Balance{BalanceID: "bln_src"}
	destination := &model.Balance{BalanceID: "bln_dst", TrackFundLineage: true}
	row := func(parent, reference, status string, inflight bool) *model.Transaction {
		return &model.Transaction{
			TransactionID: "txn_row", ParentTransaction: parent, Reference: reference, Status: status,
			Inflight: inflight, PreciseAmount: big.NewInt(7500), Currency: "USD", Precision: 100,
			MetaData: map[string]interface{}{"inflight": true, "BLNK_LINEAGE_PROVIDER": "bank"},
		}
	}
	cases := []struct {
		name string
		txn  *model.Transaction
		want bool
	}{
		{"hold_without_parent", row("", "ref_hold", StatusInflight, true), true},
		{"queue_copy_of_hold", row("txn_placeholder", "ref_hold_q", StatusInflight, true), true},
		{"row_settling_a_hold", row("txn_hold", "ref_commit", StatusApplied, false), false},
		{"reversal_of_a_commit", row("txn_commit", model.RefundReference("txn_commit"), StatusApplied, false), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			outbox := (&Blnk{}).prepareTransactionOutbox(context.Background(), tc.txn, source, destination)
			require.Equal(t, tc.want, outbox != nil)
		})
	}
}
