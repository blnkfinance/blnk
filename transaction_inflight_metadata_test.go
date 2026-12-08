package blnk

import (
	"context"
	"encoding/json"
	"math/big"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/model"
	"github.com/hibiken/asynq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMergeInflightActionMetadata(t *testing.T) {
	hold := map[string]interface{}{"type": "deposit", "inflight": true, "allow_overdraft": true}

	t.Run("no patch keeps the hold's metadata", func(t *testing.T) {
		assert.Equal(t, hold, mergeInflightActionMetadata(hold, nil))
		assert.Equal(t, hold, mergeInflightActionMetadata(hold, map[string]interface{}{}))
	})

	t.Run("patch keys are added and win on conflict", func(t *testing.T) {
		got := mergeInflightActionMetadata(hold, map[string]interface{}{
			"type":       "settlement",
			"settled_at": "2026-12-01T00:00:00Z",
		})
		assert.Equal(t, "settlement", got["type"])
		assert.Equal(t, "2026-12-01T00:00:00Z", got["settled_at"])
		assert.Equal(t, true, got["inflight"])

		assert.Equal(t, "deposit", hold["type"], "the hold's map must not change")
		assert.NotContains(t, hold, "settled_at")
	})

	t.Run("server-owned flags keep the hold's values", func(t *testing.T) {
		got := mergeInflightActionMetadata(hold, map[string]interface{}{
			"inflight":        false,
			"allow_overdraft": false,
			"atomic":          true,
			"overdraft_limit": 1e9,
		})
		assert.Equal(t, true, got["inflight"])
		assert.Equal(t, true, got["allow_overdraft"])
		assert.NotContains(t, got, "atomic")
		assert.NotContains(t, got, "overdraft_limit")
	})

	t.Run("engine-owned keys keep the hold's values", func(t *testing.T) {
		held := map[string]interface{}{"inflight": true, "QUEUED_PARENT_TRANSACTION": "bulk_1"}
		got := mergeInflightActionMetadata(held, map[string]interface{}{
			"QUEUED_PARENT_TRANSACTION": "bulk_other",
			"BLNK_RUN_RECONCILIATION":   "SOURCE",
			"_shadow_for":               "txn_other",
			"queue_lane":                "hot",
			"note":                      "kept",
		})
		assert.Equal(t, "bulk_1", got["QUEUED_PARENT_TRANSACTION"])
		assert.NotContains(t, got, "BLNK_RUN_RECONCILIATION")
		assert.NotContains(t, got, "_shadow_for")
		assert.NotContains(t, got, "queue_lane")
		assert.Equal(t, "kept", got["note"])
	})

	t.Run("lineage keys keep the hold's values", func(t *testing.T) {
		alloc := []interface{}{map[string]interface{}{"balance_id": "bln_1"}}
		held := map[string]interface{}{"inflight": true, LineageProviderKey: "stripe", LineageFundAllocation: alloc}
		got := mergeInflightActionMetadata(held, map[string]interface{}{
			LineageProviderKey:    "other",
			LineageFundAllocation: "tampered",
			"note":                "kept",
		})
		assert.Equal(t, "stripe", got[LineageProviderKey])
		assert.Equal(t, alloc, got[LineageFundAllocation])
		assert.Equal(t, "kept", got["note"])

		cleared := mergeInflightActionMetadata(held, map[string]interface{}{LineageProviderKey: nil, LineageFundAllocation: nil})
		assert.Equal(t, "stripe", cleared[LineageProviderKey], "a patch must not clear the provider")
		assert.Equal(t, alloc, cleared[LineageFundAllocation])

		unset := mergeInflightActionMetadata(map[string]interface{}{"inflight": true}, map[string]interface{}{LineageProviderKey: "stripe"})
		assert.NotContains(t, unset, LineageProviderKey, "a patch must not add a provider the hold never had")
	})

	t.Run("hold without metadata", func(t *testing.T) {
		got := mergeInflightActionMetadata(nil, map[string]interface{}{"settled_at": "2026-12-01"})
		assert.Equal(t, map[string]interface{}{"settled_at": "2026-12-01"}, got)
	})
}

func TestInflightActionPayloadMetaDataJSON(t *testing.T) {
	in := InflightActionPayload{
		TransactionID: "txn_1",
		Action:        InflightActionCommit,
		PreciseAmount: "0",
		ActionID:      "act_1",
		MetaData:      map[string]interface{}{"settled_at": "2026-12-01"},
	}
	raw, err := json.Marshal(in)
	require.NoError(t, err)

	var out InflightActionPayload
	require.NoError(t, json.Unmarshal(raw, &out))
	assert.Equal(t, in, out)

	// A task enqueued before meta_data existed still decodes.
	var legacy InflightActionPayload
	require.NoError(t, json.Unmarshal([]byte(`{"transaction_id":"txn_1","action":"commit","precise_amount":"0","action_id":"act_1"}`), &legacy))
	assert.Nil(t, legacy.MetaData)
}

func newInflightMetadataTestBlnk(t *testing.T) (*Blnk, database.IDataSource, *config.Configuration) {
	t.Helper()
	cnf := &config.Configuration{
		Redis: config.RedisConfig{Dns: "localhost:6379"},
		DataSource: config.DataSourceConfig{
			Dns: "postgres://postgres:password@localhost:5432/blnk?sslmode=disable",
		},
		Queue: config.QueueConfig{
			WebhookQueue:        "webhook_queue_test",
			IndexQueue:          "index_queue_test",
			TransactionQueue:    "transaction_queue_test",
			InflightCommitQueue: "inflight_commit_queue_test_meta_data",
			NumberOfQueues:      1,
		},
		Server: config.ServerConfig{SecretKey: "test-secret"},
		Transaction: config.TransactionConfig{
			BatchSize:        100,
			MaxQueueSize:     1000,
			LockDuration:     time.Second * 30,
			IndexQueuePrefix: "test_index",
		},
	}
	config.ConfigStore.Store(cnf)

	ds, err := database.NewDataSource(cnf)
	require.NoError(t, err)
	b, err := NewBlnk(ds)
	require.NoError(t, err)
	return b, ds, cnf
}

func createInflightHoldWithMetadata(t *testing.T, ctx context.Context, b *Blnk, ds database.IDataSource) *model.Transaction {
	t.Helper()
	source, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: "general_ledger_id"})
	require.NoError(t, err)
	dest, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: "general_ledger_id"})
	require.NoError(t, err)

	hold, err := b.QueueTransaction(ctx, &model.Transaction{
		Reference:      "txn_" + model.GenerateUUIDWithSuffix("test"),
		Source:         source.BalanceID,
		Destination:    dest.BalanceID,
		Amount:         40,
		Precision:      100,
		Currency:       "USD",
		Inflight:       true,
		AllowOverdraft: true,
		SkipQueue:      true,
		MetaData:       map[string]interface{}{"type": "deposit"},
	})
	require.NoError(t, err)
	require.Equal(t, StatusInflight, hold.Status)
	return hold
}

func TestQueuedInflightCommitCarriesMetaData(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping database test in short mode")
	}
	ctx := context.Background()
	b, ds, cnf := newInflightMetadataTestBlnk(t)
	hold := createInflightHoldWithMetadata(t, ctx, b, ds)

	opts := InflightActionOptions{MetaData: map[string]interface{}{
		"settled_at": "2026-12-01T00:00:00Z",
		"inflight":   false,
	}}
	_, queued, err := b.QueueInflightActionWithOptions(ctx, hold.TransactionID, big.NewInt(0), InflightActionCommit, "", opts)
	require.NoError(t, err)
	require.True(t, queued)

	inspector := asynq.NewInspector(asynq.RedisClientOpt{Addr: cnf.Redis.Dns})
	defer func() { _ = inspector.Close() }()
	taskID := "inflight-action:" + hold.TransactionID
	task, err := inspector.GetTaskInfo(cnf.Queue.InflightCommitQueue, taskID)
	require.NoError(t, err)
	t.Cleanup(func() { _ = inspector.DeleteTask(cnf.Queue.InflightCommitQueue, taskID) })

	var p InflightActionPayload
	require.NoError(t, json.Unmarshal(task.Payload, &p))
	assert.Equal(t, opts.MetaData, p.MetaData)

	// Apply the task the way the inflight-commit worker does.
	retryable, err := b.RunInflightActionByParentWithOptions(ctx, p.TransactionID, p.Action, big.NewInt(0), p.ActionID, InflightActionOptions{MetaData: p.MetaData})
	require.NoError(t, err)
	require.False(t, retryable)

	child, err := ds.GetTransactionByRef(ctx, inflightActionReference(hold.TransactionID, InflightActionCommit, p.ActionID))
	require.NoError(t, err)
	assert.Equal(t, StatusApplied, child.Status)
	assert.Equal(t, "deposit", child.MetaData["type"], "inherited from the hold")
	assert.Equal(t, "2026-12-01T00:00:00Z", child.MetaData["settled_at"], "from the commit request")

	storedHold, err := ds.GetTransactionByRef(ctx, hold.Reference)
	require.NoError(t, err)
	assert.NotContains(t, storedHold.MetaData, "settled_at", "the hold itself is unchanged")

	// The request's "inflight": false must not change the server-owned flags:
	// they match a commit sent without meta_data.
	control := createInflightHoldWithMetadata(t, ctx, b, ds)
	controlActionID := model.GenerateUUIDWithSuffix("act")
	_, err = b.RunInflightActionByParentWithOptions(ctx, control.TransactionID, InflightActionCommit, big.NewInt(0), controlActionID, InflightActionOptions{})
	require.NoError(t, err)
	controlChild, err := ds.GetTransactionByRef(ctx, inflightActionReference(control.TransactionID, InflightActionCommit, controlActionID))
	require.NoError(t, err)
	for _, key := range serverOwnedTransactionFlagKeys {
		assert.Equal(t, controlChild.MetaData[key], child.MetaData[key], key)
	}
}

func TestInflightVoidCarriesMetaData(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping database test in short mode")
	}
	ctx := context.Background()
	b, ds, _ := newInflightMetadataTestBlnk(t)
	hold := createInflightHoldWithMetadata(t, ctx, b, ds)

	actionID := model.GenerateUUIDWithSuffix("act")
	retryable, err := b.RunInflightActionByParentWithOptions(ctx, hold.TransactionID, InflightActionVoid, big.NewInt(0), actionID, InflightActionOptions{
		MetaData: map[string]interface{}{"void_reason": "customer_cancelled"},
	})
	require.NoError(t, err)
	require.False(t, retryable)

	child, err := ds.GetTransactionByRef(ctx, inflightActionReference(hold.TransactionID, InflightActionVoid, actionID))
	require.NoError(t, err)
	assert.Equal(t, StatusVoid, child.Status)
	assert.Equal(t, "deposit", child.MetaData["type"])
	assert.Equal(t, "customer_cancelled", child.MetaData["void_reason"])
}
