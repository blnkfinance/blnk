package blnk

import (
	"context"
	"encoding/json"
	"errors"
	"math/big"
	"sync/atomic"
	"testing"

	"github.com/blnkfinance/blnk/database"
	redlock "github.com/blnkfinance/blnk/internal/lock"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

type initialCompletionFailure struct {
	database.IDataSource
	workID atomic.Int64
	fail   atomic.Bool
}

func (d *initialCompletionFailure) MarkOutboxCompleted(ctx context.Context, id int64) error {
	if id == d.workID.Load() && d.fail.CompareAndSwap(true, false) {
		return errors.New("initial completion acknowledgment unavailable")
	}
	return d.IDataSource.MarkOutboxCompleted(ctx, id)
}

func TestInitialLineageCompletionRetryKeepsFrozenAllocation(t *testing.T) {
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	fault := &initialCompletionFailure{IDataSource: ds}
	b.datasource = fault
	source := lineageCreditDestination(t, b)
	_, destination := newBalancePair(t, ds)
	deposit := func(amount float64, provider string) {
		t.Helper()
		txn := &model.Transaction{Source: "@world", Destination: source.BalanceID, Amount: amount, Precision: 100, Currency: "USD",
			SkipQueue: true, AllowOverdraft: true, Reference: model.GenerateUUIDWithSuffix("freeze_deposit")}
		if provider != "" {
			txn.MetaData = map[string]interface{}{LineageProviderKey: provider}
		}
		posted, err := b.QueueTransaction(ctx, txn)
		require.NoError(t, err)
		if provider != "" {
			work, err := ds.GetOutboxByTransactionID(ctx, posted.TransactionID)
			require.NoError(t, err)
			require.NoError(t, b.ProcessLineageFromOutbox(ctx, *work))
			require.NoError(t, fault.MarkOutboxCompleted(ctx, work.ID))
		}
	}
	deposit(60, "p")
	deposit(40, "")
	hold, err := b.QueueTransaction(ctx, &model.Transaction{Source: source.BalanceID, Destination: destination.BalanceID,
		Amount: 100, Precision: 100, Currency: "USD", SkipQueue: true, Inflight: true, Reference: model.GenerateUUIDWithSuffix("freeze_hold")})
	require.NoError(t, err)
	initial, err := ds.GetOutboxByTransactionID(ctx, hold.TransactionID)
	require.NoError(t, err)
	fault.workID.Store(initial.ID)
	fault.fail.Store(true)
	require.NoError(t, b.ProcessLineageFromOutbox(ctx, *initial))
	require.ErrorContains(t, fault.MarkOutboxCompleted(ctx, initial.ID), "completion acknowledgment unavailable")
	before, err := ds.GetOutboxByTransactionID(ctx, hold.TransactionID)
	require.NoError(t, err)
	require.NotEqual(t, model.OutboxStatusCompleted, before.Status)
	var frozen LineageOutboxPayload
	require.NoError(t, json.Unmarshal(before.Payload, &frozen))
	require.NotNil(t, frozen.ShadowHolds)
	require.Len(t, *frozen.ShadowHolds, 1)
	require.Equal(t, "6000", (*frozen.ShadowHolds)[0].Amount)
	deposit(40, "q")
	// Retrying the stale delivery may acknowledge the old allocation. It
	// cannot create new holds from funds that arrived after it was frozen.
	require.NoError(t, b.ProcessLineageFromOutbox(ctx, *initial))
	require.NoError(t, fault.MarkOutboxCompleted(ctx, initial.ID))
	after, err := ds.GetOutboxByTransactionID(ctx, hold.TransactionID)
	require.NoError(t, err)
	require.JSONEq(t, string(before.Payload), string(after.Payload))
	created, err := ds.TransactionExistsByRef(ctx, releaseReference(hold.Reference, "q"))
	require.NoError(t, err)
	require.False(t, created, "a retry must not create a hold omitted from the manifest")
	commit, err := b.CommitInflightTransaction(ctx, hold.TransactionID, big.NewInt(0))
	require.NoError(t, err)
	work, err := ds.GetOutboxByTransactionID(ctx, settlementShadowWork(hold.TransactionID, commit, model.LineageTypeShadowCommit, nil).TransactionID)
	require.NoError(t, err)
	require.NoError(t, b.ProcessLineageFromOutbox(ctx, *work))
	q, err := ds.GetLineageMappingByProvider(ctx, source.BalanceID, "q")
	require.NoError(t, err)
	qBalance, err := ds.GetBalanceByIDLite(q.ShadowBalanceID)
	require.NoError(t, err)
	require.Equal(t, "-4000", qBalance.Balance.String())
	require.Zero(t, qBalance.InflightCreditBalance.Sign())
}

func TestInitialLineageUsesSettlementLockBeforeAllocating(t *testing.T) {
	b, ds, server := newSettlementMock(t)
	require.NoError(t, server.Set("shadow-settlement:hold", "other-initial-worker"))
	err := b.ProcessLineageFromOutbox(context.Background(), model.LineageOutbox{
		TransactionID: "hold", LineageType: model.LineageTypeDebit, Inflight: true,
	})
	require.ErrorIs(t, err, redlock.ErrLockHeld)
	require.Empty(t, ds.Calls)
}
