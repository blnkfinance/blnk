package blnk

import (
	"context"
	"math/big"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

func TestShadowCommitReferenceCollisionCannotCompleteUnsettledPlan(t *testing.T) {
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	destination := lineageCreditDestination(t, b)
	hold, err := b.QueueTransaction(ctx, &model.Transaction{
		Reference: model.GenerateUUIDWithSuffix("shadow_conflict_hold"), Source: "@world", Destination: destination.BalanceID,
		Amount: 60, Precision: 100, Currency: "USD", AllowOverdraft: true, SkipQueue: true, Inflight: true,
		MetaData: map[string]interface{}{LineageProviderKey: "provider"},
	})
	require.NoError(t, err)
	initial, err := ds.GetOutboxByTransactionID(ctx, hold.TransactionID)
	require.NoError(t, err)
	require.NotNil(t, initial)
	require.NoError(t, b.ProcessLineageFromOutbox(ctx, *initial))
	require.NoError(t, ds.MarkOutboxCompleted(ctx, initial.ID))
	shadows, err := ds.GetTransactionsByShadowFor(ctx, hold.TransactionID)
	require.NoError(t, err)
	require.Len(t, shadows, 1)
	mapping, err := ds.GetLineageMappingByProvider(ctx, destination.BalanceID, "provider")
	require.NoError(t, err)
	require.NotNil(t, mapping)

	// A competing shadow worker may delay settlement after the main commit.
	// The main commit and its recovery outbox must remain durable meanwhile.
	lockKey := "shadow-settlement:" + hold.TransactionID
	require.NoError(t, b.redis.Set(ctx, lockKey, "other-worker", time.Minute).Err())
	t.Cleanup(func() { _ = b.redis.Del(ctx, lockKey).Err() })
	committed, err := b.CommitInflightTransaction(ctx, hold.TransactionID, big.NewInt(2000))
	require.NoError(t, err)
	workID := settlementShadowWork(hold.TransactionID, committed, model.LineageTypeShadowCommit, nil).TransactionID
	work, err := ds.GetOutboxByTransactionID(ctx, workID)
	require.NoError(t, err)
	require.NotNil(t, work)
	require.NotEqual(t, model.OutboxStatusCompleted, work.Status)

	// This ordinary payment is unrelated to either hold. Its globally unique
	// reference happens to occupy the deterministic shadow settlement key.
	_, unrelatedDestination := newBalancePair(t, ds)
	collision, err := b.QueueTransaction(ctx, &model.Transaction{
		Reference: shadowCommitReference(committed.TransactionID, shadows[0].TransactionID),
		Source:    "@world", Destination: unrelatedDestination.BalanceID, Amount: 1, Precision: 100,
		Currency: "USD", AllowOverdraft: true, SkipQueue: true,
	})
	require.NoError(t, err)
	require.Empty(t, collision.ParentTransaction)
	require.NoError(t, b.redis.Del(ctx, lockKey).Err())

	settlementErr := b.ProcessLineageFromOutbox(ctx, *work)
	storedWork, err := ds.GetOutboxByTransactionID(ctx, workID)
	require.NoError(t, err)
	main, err := ds.GetBalanceByIDLite(destination.BalanceID)
	require.NoError(t, err)
	aggregate, err := ds.GetBalanceByIDLite(mapping.AggregateBalanceID)
	require.NoError(t, err)
	shadowCommitted, err := ds.GetTotalCommittedTransactions(ctx, shadows[0].TransactionID)
	require.NoError(t, err)
	t.Logf("main settled=%s held=%s; aggregate settled=%s held=%s; shadow committed=%s; outbox=%s; error=%v",
		main.Balance, main.InflightCreditBalance, aggregate.Balance, aggregate.InflightCreditBalance,
		shadowCommitted, storedWork.Status, settlementErr)
	require.Error(t, settlementErr, "an unrelated occupied reference is not proof that the planned shadow moved")
	require.NotEqual(t, model.OutboxStatusCompleted, storedWork.Status)
	require.Equal(t, "2000", main.Balance.String())
	require.Equal(t, "4000", main.InflightCreditBalance.String())
	require.Zero(t, aggregate.Balance.Sign())
	require.Equal(t, "6000", aggregate.InflightCreditBalance.String())
	require.Zero(t, shadowCommitted.Sign())
}
