package blnk

import (
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Pause one worker after its fresh manifest read, before it can allocate.
// The second worker reads the real database after the Redis lease expires.
type initialLeaseExpirySource struct {
	database.IDataSource
	target    atomic.Value
	armed     atomic.Bool
	reached   chan struct{}
	resume    chan struct{}
	afterPlan bool
}

func (d *initialLeaseExpirySource) GetOutboxByTransactionID(ctx context.Context, id string) (*model.LineageOutbox, error) {
	entry, err := d.IDataSource.GetOutboxByTransactionID(ctx, id)
	target, _ := d.target.Load().(string)
	if err == nil && !d.afterPlan && id == target && d.armed.CompareAndSwap(true, false) {
		close(d.reached)
		select {
		case <-d.resume:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return entry, err
}

func (d *initialLeaseExpirySource) SaveInitialLineagePlan(ctx context.Context, id string, plan []byte) ([]byte, error) {
	payload, err := d.IDataSource.SaveInitialLineagePlan(ctx, id, plan)
	target, _ := d.target.Load().(string)
	if err == nil && d.afterPlan && id == target && d.armed.CompareAndSwap(true, false) {
		close(d.reached)
		select {
		case <-d.resume:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return payload, err
}

func TestInitialLineageLeaseExpiryCannotExpandFrozenAllocation(t *testing.T) {
	for _, afterPlan := range []bool{false, true} {
		for _, attributed := range []bool{false, true} {
			t.Run(fmt.Sprintf("after_plan=%t/attributed=%t", afterPlan, attributed), func(t *testing.T) {
				testInitialLineageLeaseExpiry(t, afterPlan, attributed)
			})
		}
	}
}

func testInitialLineageLeaseExpiry(t *testing.T, afterPlan, attributed bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	server := miniredis.RunT(t)
	previous := config.ConfigStore.Load()
	configuration := &config.Configuration{
		Redis:      config.RedisConfig{Dns: server.Addr()},
		DataSource: config.DataSourceConfig{Dns: "postgres://postgres:@localhost:5432/blnk?sslmode=disable"},
		Queue: config.QueueConfig{WebhookQueue: "lease_webhook", IndexQueue: "lease_index",
			TransactionQueue: "lease_transaction", NumberOfQueues: 1},
		Transaction: config.TransactionConfig{LockDuration: 30 * time.Second},
	}
	config.ConfigStore.Store(configuration)
	if previous != nil {
		t.Cleanup(func() { config.ConfigStore.Store(previous) })
	}
	ds, err := database.NewDataSource(configuration)
	require.NoError(t, err)
	fault := &initialLeaseExpirySource{IDataSource: ds, reached: make(chan struct{}), resume: make(chan struct{}), afterPlan: afterPlan}
	b, err := NewBlnk(fault)
	require.NoError(t, err)
	t.Cleanup(func() { _ = b.Close() })
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(fault.resume) }) }
	t.Cleanup(release)

	source := lineageCreditDestination(t, b)
	_, destination := newBalancePair(t, ds)
	depositWith := func(worker *Blnk, amount float64, provider string) {
		t.Helper()
		txn := &model.Transaction{Source: "@world", Destination: source.BalanceID, Amount: amount, Precision: 100,
			Currency: "USD", AllowOverdraft: true, SkipQueue: true, Reference: model.GenerateUUIDWithSuffix("lease_deposit")}
		if provider != "" {
			txn.MetaData = map[string]interface{}{LineageProviderKey: provider}
		}
		posted, err := worker.QueueTransaction(ctx, txn)
		require.NoError(t, err)
		if provider != "" {
			work, err := ds.GetOutboxByTransactionID(ctx, posted.TransactionID)
			require.NoError(t, err)
			require.NotNil(t, work)
			require.NoError(t, worker.ProcessLineageFromOutbox(ctx, *work))
			require.NoError(t, ds.MarkOutboxCompleted(ctx, work.ID))
		}
	}
	if attributed {
		depositWith(b, 60, "p")
		depositWith(b, 40, "")
	} else {
		depositWith(b, 100, "")
	}
	hold, err := b.QueueTransaction(ctx, &model.Transaction{Source: source.BalanceID, Destination: destination.BalanceID,
		Amount: 100, Precision: 100, Currency: "USD", SkipQueue: true, Inflight: true,
		Reference: model.GenerateUUIDWithSuffix("lease_initial")})
	require.NoError(t, err)
	initial, err := ds.GetOutboxByTransactionID(ctx, hold.TransactionID)
	require.NoError(t, err)
	require.NotNil(t, initial)
	fault.target.Store(hold.TransactionID)
	fault.armed.Store(true)
	staleResult := make(chan error, 1)
	go func() { staleResult <- b.ProcessLineageFromOutbox(ctx, *initial) }()
	select {
	case <-fault.reached:
	case <-ctx.Done():
		t.Fatal("stale worker did not reach the manifest read")
	}
	lockKey := "shadow-settlement:" + hold.TransactionID
	require.True(t, server.Exists(lockKey))
	server.FastForward(configuration.Transaction.LockDuration + time.Second)
	require.False(t, server.Exists(lockKey), "the competing worker must acquire an expired lease")
	competing, err := NewBlnk(ds)
	require.NoError(t, err)
	t.Cleanup(func() { _ = competing.Close() })
	require.NoError(t, competing.ProcessLineageFromOutbox(ctx, *initial))
	require.NoError(t, ds.MarkOutboxCompleted(ctx, initial.ID))
	frozen, err := ds.GetOutboxByTransactionID(ctx, hold.TransactionID)
	require.NoError(t, err)
	var payload LineageOutboxPayload
	require.NoError(t, json.Unmarshal(frozen.Payload, &payload))
	require.NotNil(t, payload.ShadowHolds)
	if attributed {
		require.Len(t, *payload.ShadowHolds, 1)
		require.Equal(t, "6000", (*payload.ShadowHolds)[0].Amount)
	} else {
		require.Empty(t, *payload.ShadowHolds)
	}
	depositWith(competing, 40, "q")
	release()
	select {
	case staleErr := <-staleResult:
		t.Logf("stale initial worker result: %v", staleErr)
	case <-ctx.Done():
		t.Fatal("stale worker did not finish after resuming")
	}
	current, err := ds.GetOutboxByTransactionID(ctx, hold.TransactionID)
	require.NoError(t, err)
	require.JSONEq(t, string(frozen.Payload), string(current.Payload), "the first completed manifest must remain immutable")
	created, err := ds.TransactionExistsByRef(ctx, releaseReference(hold.Reference, "q"))
	require.NoError(t, err)
	assert.False(t, created, "an expired initial worker must not add a provider hold outside the frozen manifest")

	commit, err := b.CommitInflightTransaction(ctx, hold.TransactionID, big.NewInt(0))
	require.NoError(t, err)
	work, err := ds.GetOutboxByTransactionID(ctx, settlementShadowWork(hold.TransactionID, commit, model.LineageTypeShadowCommit, nil).TransactionID)
	require.NoError(t, err)
	require.NoError(t, b.ProcessLineageFromOutbox(ctx, *work))
	q, err := ds.GetLineageMappingByProvider(ctx, source.BalanceID, "q")
	require.NoError(t, err)
	require.NotNil(t, q)
	qBalance, err := ds.GetBalanceByIDLite(q.ShadowBalanceID)
	require.NoError(t, err)
	assert.Zero(t, qBalance.InflightCreditBalance.Sign(), "settling the main hold must not leave a hidden provider hold")
	assert.Equal(t, "-4000", qBalance.Balance.String(), "later provider funds remain unspent")
}
