package blnk

import (
	"context"
	"database/sql"
	"encoding/json"
	"testing"

	"github.com/blnkfinance/blnk/model"
	"github.com/hibiken/asynq"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestCoreReplayRefundQueueLookup(t *testing.T) {
	for _, mode := range []string{"found", "invalid payload", "queue read failure"} {
		t.Run(mode, func(t *testing.T) {
			b, ds, server, _ := newPostingFailureBlnk(t)
			options := asynq.RedisClientOpt{Addr: server.Addr()}
			inspector := asynq.NewInspector(options)
			t.Cleanup(func() { _ = inspector.Close() })
			b.config.Queue.NumberOfQueues = 1
			b.config.Queue.TransactionQueue = "refund"
			b.queue = &Queue{config: b.config, Inspector: inspector}
			txn := dryRunTxn("original", "source", "destination", 20, StatusQueued)
			client := asynq.NewClient(options)
			t.Cleanup(func() { _ = client.Close() })
			payload, err := json.Marshal(txn)
			require.NoError(t, err)
			if mode == "invalid payload" {
				payload = []byte("{")
			}
			_, err = client.Enqueue(asynq.NewTask("post", payload), asynq.Queue("refund_1"), asynq.TaskID(txn.TransactionID))
			require.NoError(t, err)
			if mode == "queue read failure" {
				server.SetError("injected read failure")
			}
			ds.On("GetTransaction", mock.Anything, txn.TransactionID).Return((*model.Transaction)(nil), sql.ErrNoRows).Once()
			got, err := b.getOriginalTransactionForRefund(context.Background(), txn.TransactionID)
			if mode == "found" {
				require.NoError(t, err)
				require.Equal(t, txn.Reference, got.Reference)
				require.Equal(t, txn.PreciseAmount, got.PreciseAmount)
				return
			}
			require.Nil(t, got)
			require.ErrorIs(t, err, sql.ErrNoRows)
			if mode == "queue read failure" {
				require.ErrorContains(t, err, "injected read failure")
			}
		})
	}
}

func TestRefundLookupWithUnreadableQueueShards(t *testing.T) {
	const id = "original"
	for _, tc := range []struct {
		name    string
		foundIn string
		broken  []string
	}{
		{"later shard contains original", "refund_2", []string{"refund_1"}},
		{"hot lane contains original", "hot", []string{"refund_1", "refund_2"}},
		{"missing shards do not hide read errors", "", []string{"refund_1", "hot"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, ds, server, _ := newPostingFailureBlnk(t)
			options := asynq.RedisClientOpt{Addr: server.Addr()}
			client := asynq.NewClient(options)
			t.Cleanup(func() { _ = client.Close() })
			inspector := asynq.NewInspector(options)
			t.Cleanup(func() { _ = inspector.Close() })
			b.config.Queue.NumberOfQueues = 2
			b.config.Queue.TransactionQueue = "refund"
			b.config.Queue.EnableHotLane = true
			b.config.Queue.HotQueueName = "hot"
			b.queue = &Queue{config: b.config, Inspector: inspector}

			original := dryRunTxn(id, "source", "destination", 20, StatusQueued)
			payload, err := json.Marshal(original)
			require.NoError(t, err)
			enqueue := func(name string) {
				t.Helper()
				_, err := client.Enqueue(asynq.NewTask("post", payload), asynq.Queue(name), asynq.TaskID(id))
				require.NoError(t, err)
			}
			for _, name := range tc.broken {
				enqueue(name)
				// Corrupt only this shard's Asynq envelope. Its task still exists,
				// but the inspector cannot decode it to reach the transaction payload.
				server.HSet("asynq:{"+name+"}:t:"+id, "msg", "invalid protobuf")
				_, err := inspector.GetTaskInfo(name, id)
				require.Error(t, err)
				require.NotErrorIs(t, err, asynq.ErrTaskNotFound)
				require.NotErrorIs(t, err, asynq.ErrQueueNotFound)
			}
			if tc.foundIn != "" {
				enqueue(tc.foundIn)
			}
			ds.On("GetTransaction", mock.Anything, id).Return((*model.Transaction)(nil), sql.ErrNoRows).Once()
			got, err := b.getOriginalTransactionForRefund(context.Background(), id)
			if tc.foundIn != "" {
				require.NoError(t, err)
				require.Equal(t, original.TransactionID, got.TransactionID)
				require.Equal(t, original.Reference, got.Reference)
				return
			}
			require.Nil(t, got)
			require.ErrorIs(t, err, sql.ErrNoRows)
			for _, name := range tc.broken {
				require.ErrorContains(t, err, "read queue "+name+":")
			}
			require.NotContains(t, err.Error(), "read queue refund_2:")
		})
	}
}
