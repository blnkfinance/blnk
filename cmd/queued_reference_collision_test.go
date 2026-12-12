package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blnkfinance/blnk"
	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/model"
	"github.com/hibiken/asynq"
	"github.com/stretchr/testify/require"
)

type failingQueuedConflictDataSource struct {
	database.IDataSource
	fail  atomic.Bool
	calls atomic.Int32
	err   error
}

func (d *failingQueuedConflictDataSource) RecordQueuedReferenceConflictRejection(ctx context.Context, rejection *model.Transaction) (*model.Transaction, bool, error) {
	d.calls.Add(1)
	if d.fail.Load() {
		return nil, false, d.err
	}
	return d.IDataSource.RecordQueuedReferenceConflictRejection(ctx, rejection)
}

func newQueuedConflictWorker(t *testing.T) (*blnkInstance, *database.Datasource, *failingQueuedConflictDataSource) {
	t.Helper()
	cfg := realInfraConfig(t)
	suffix := model.GenerateUUIDWithSuffix("queued_conflict")
	cfg.Queue.TransactionQueue = "transaction_" + suffix
	cfg.Queue.WebhookQueue = "webhook_" + suffix
	cfg.Queue.IndexQueue = "index_" + suffix
	cfg.Queue.InflightExpiryQueue = "expiry_" + suffix
	ds, err := database.NewDataSource(cfg)
	require.NoError(t, err)
	wrapped := &failingQueuedConflictDataSource{IDataSource: ds, err: errors.New("collision rejection storage unavailable")}
	ledger, err := blnk.NewBlnk(wrapped)
	require.NoError(t, err)
	inspector := asynq.NewInspector(asynq.RedisClientOpt{Addr: cfg.Redis.Dns})
	t.Cleanup(func() {
		_ = ledger.Close()
		for _, queue := range []string{cfg.Queue.TransactionQueue + "_1", cfg.Queue.WebhookQueue, cfg.Queue.IndexQueue, cfg.Queue.InflightExpiryQueue} {
			_ = inspector.DeleteQueue(queue, true)
		}
		_ = inspector.Close()
	})
	return &blnkInstance{blnk: ledger, cnf: cfg}, ds.(*database.Datasource), wrapped
}

func acceptQueuedConflictOriginal(t *testing.T, b *blnkInstance, inflight bool, scheduled ...bool) *model.Transaction {
	t.Helper()
	source, destination := createBalancePair(t, b)
	request := &model.Transaction{
		Source: source.BalanceID, Destination: destination.BalanceID,
		Reference: model.GenerateUUIDWithSuffix("queued_conflict"),
		Amount:    50, Precision: 100, Currency: "USD", AllowOverdraft: true, Inflight: inflight,
	}
	status := blnk.StatusQueued
	if len(scheduled) > 0 && scheduled[0] {
		request.ScheduledFor = time.Now().Add(time.Hour)
		status = blnk.StatusScheduled
	}
	original, err := b.blnk.QueueTransaction(context.Background(), request)
	require.NoError(t, err)
	require.Equal(t, status, original.Status)
	return original
}

func queuedConflictTask(t *testing.T, b *blnkInstance, original *model.Transaction) *asynq.Task {
	t.Helper()
	payload := original.Clone()
	payload.TransactionID = model.GenerateUUIDWithSuffix("txn")
	payload.ParentTransaction = original.TransactionID
	payload.Reference = original.Reference + "_q"
	data, err := json.Marshal(payload)
	require.NoError(t, err)
	return asynq.NewTask(b.cnf.Queue.TransactionQueue+"_1", data)
}

func occupyWorkerExecutionReference(t *testing.T, b *blnkInstance, original *model.Transaction) *model.Transaction {
	t.Helper()
	source, destination := createBalancePair(t, b)
	other, err := b.blnk.QueueTransaction(context.Background(), &model.Transaction{
		Source: source.BalanceID, Destination: destination.BalanceID,
		Reference: original.Reference + "_q", Amount: 1, Precision: 100, Currency: "USD",
		SkipQueue: true, AllowOverdraft: true,
	})
	require.NoError(t, err)
	require.Equal(t, blnk.StatusApplied, other.Status)
	return other
}

func queuedWorkerChildIDs(t *testing.T, ds *database.Datasource, original *model.Transaction) []string {
	t.Helper()
	rows, err := ds.Conn.QueryContext(context.Background(), "SELECT transaction_id FROM blnk.transactions WHERE parent_transaction = $1 ORDER BY transaction_id", original.TransactionID)
	require.NoError(t, err)
	defer func() { require.NoError(t, rows.Close()) }()
	var ids []string
	for rows.Next() {
		var id string
		require.NoError(t, rows.Scan(&id))
		ids = append(ids, id)
	}
	require.NoError(t, rows.Err())
	return ids
}

func requireWorkerCollisionResolved(t *testing.T, ds *database.Datasource, original, other *model.Transaction) string {
	t.Helper()
	ids := queuedWorkerChildIDs(t, ds, original)
	require.Len(t, ids, 1, "worker success requires its own durable terminal child")
	rejected, err := ds.GetTransaction(context.Background(), ids[0])
	require.NoError(t, err)
	require.Equal(t, blnk.StatusRejected, rejected.Status)
	require.Equal(t, original.Source, rejected.Source)
	require.Equal(t, original.Destination, rejected.Destination)
	require.Equal(t, original.PreciseAmount.String(), rejected.PreciseAmount.String())
	require.NotEqual(t, other.Reference, rejected.Reference)
	require.NotEqual(t, other.TransactionID, rejected.TransactionID)
	for balanceID, expected := range map[string]string{
		original.Source: "0", original.Destination: "0", other.Source: "-100", other.Destination: "100",
	} {
		balance, err := ds.GetBalanceByIDLite(balanceID)
		require.NoError(t, err)
		require.Equal(t, expected, balance.Balance.String())
		require.Zero(t, balance.InflightDebitBalance.Sign())
		require.Zero(t, balance.InflightCreditBalance.Sign())
	}
	storedOther, err := ds.GetTransaction(context.Background(), other.TransactionID)
	require.NoError(t, err)
	require.Equal(t, blnk.StatusApplied, storedOther.Status)
	require.Equal(t, other.ParentTransaction, storedOther.ParentTransaction)
	storedOriginal, err := ds.GetTransaction(context.Background(), original.TransactionID)
	require.NoError(t, err)
	require.Equal(t, original.Status, storedOriginal.Status, "the accepted original remains immutable")
	if original.Inflight {
		pending, err := ds.GetInflightTransactionsByParentID(context.Background(), original.TransactionID, 10, 0)
		require.NoError(t, err)
		require.Empty(t, pending, "an alternate-reference rejection must stop parent settlement from waiting on this queued hold")
	}
	return rejected.TransactionID
}

func TestWorkerQueuedReferenceCollisionPersistsRejection(t *testing.T) {
	for _, test := range []struct {
		name                string
		inflight, scheduled bool
	}{
		{name: "ordinary"},
		{name: "inflight", inflight: true},
		{name: "scheduled", scheduled: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			b, ds, _ := newQueuedConflictWorker(t)
			original := acceptQueuedConflictOriginal(t, b, test.inflight, test.scheduled)
			other := occupyWorkerExecutionReference(t, b, original)
			require.NoError(t, b.processTransaction(context.Background(), queuedConflictTask(t, b, original)))
			rejectedID := requireWorkerCollisionResolved(t, ds, original, other)
			require.NoError(t, b.processTransaction(context.Background(), queuedConflictTask(t, b, original)))
			require.Equal(t, rejectedID, requireWorkerCollisionResolved(t, ds, original, other), "a fresh task ID must reuse the same terminal rejection")
		})
	}
}

func TestWorkerQueuedReferenceReplayKeepsOneMovement(t *testing.T) {
	for _, inflight := range []bool{false, true} {
		t.Run(fmt.Sprintf("inflight=%t", inflight), func(t *testing.T) {
			b, ds, _ := newQueuedConflictWorker(t)
			original := acceptQueuedConflictOriginal(t, b, inflight)
			require.NoError(t, b.processTransaction(context.Background(), queuedConflictTask(t, b, original)))
			ids := queuedWorkerChildIDs(t, ds, original)
			require.Len(t, ids, 1)
			require.NoError(t, b.processTransaction(context.Background(), queuedConflictTask(t, b, original)))
			require.Equal(t, ids, queuedWorkerChildIDs(t, ds, original))
			source, err := ds.GetBalanceByIDLite(original.Source)
			require.NoError(t, err)
			destination, err := ds.GetBalanceByIDLite(original.Destination)
			require.NoError(t, err)
			if inflight {
				require.Equal(t, "5000", source.InflightDebitBalance.String())
				require.Equal(t, "5000", destination.InflightCreditBalance.String())
				require.Equal(t, "0", source.Balance.String())
				require.Equal(t, "0", destination.Balance.String())
			} else {
				require.Equal(t, "-5000", source.Balance.String())
				require.Equal(t, "5000", destination.Balance.String())
			}
		})
	}
}

func TestWorkerQueuedReferenceCollisionWriteFailureRetries(t *testing.T) {
	b, ds, wrapped := newQueuedConflictWorker(t)
	original := acceptQueuedConflictOriginal(t, b, false)
	other := occupyWorkerExecutionReference(t, b, original)
	wrapped.fail.Store(true)
	err := b.processTransaction(context.Background(), queuedConflictTask(t, b, original))
	require.ErrorIs(t, err, wrapped.err, "the worker must not acknowledge a failed terminal write as a duplicate")
	require.Equal(t, int32(1), wrapped.calls.Load())
	require.Empty(t, queuedWorkerChildIDs(t, ds, original))
	wrapped.fail.Store(false)
	require.NoError(t, b.processTransaction(context.Background(), queuedConflictTask(t, b, original)))
	rejectedID := requireWorkerCollisionResolved(t, ds, original, other)
	require.NoError(t, b.processTransaction(context.Background(), queuedConflictTask(t, b, original)))
	require.Equal(t, rejectedID, requireWorkerCollisionResolved(t, ds, original, other))
}
