package blnk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

type legacyShadowCompletionFailure struct {
	database.IDataSource
	workID int64
	fail   atomic.Bool
	err    error
}

func (d *legacyShadowCompletionFailure) MarkOutboxCompleted(ctx context.Context, id int64) error {
	if id == d.workID && d.fail.CompareAndSwap(true, false) {
		return d.err
	}
	return d.IDataSource.MarkOutboxCompleted(ctx, id)
}

func legacyShadowCommitFixture(t *testing.T, shares map[string]int64) (*lineageReservationFixture, map[string]model.Transaction, *model.LineageOutbox) {
	t.Helper()
	ctx := context.Background()
	f := newLineageReservationFixture(t, AllocationFIFO)
	hold := f.debit(t, 100, true)
	shadows, err := f.ds.GetTransactionsByShadowFor(ctx, hold.TransactionID)
	require.NoError(t, err)
	require.Len(t, shadows, 2)
	byProvider := make(map[string]model.Transaction, len(shadows))
	amounts := make(map[string]string, len(shares))
	if shares == nil {
		// Simulate the historical payload before any exact plan was saved.
		amounts = nil
	}
	for _, shadow := range shadows {
		provider := shadow.MetaData["_provider"].(string)
		byProvider[provider] = shadow
		if amount, planned := shares[provider]; planned {
			amounts[shadow.TransactionID] = big.NewInt(amount).String()
		}
	}

	// Land the real main commitment while postponing its shadow work. Re-key
	// only this fixture's recovery entry to model the old full-commit format,
	// which did not include a main commit ID in its payload or references.
	lockKey := "shadow-settlement:" + hold.TransactionID
	require.NoError(t, f.b.redis.Set(ctx, lockKey, "legacy-fixture", time.Minute).Err())
	t.Cleanup(func() { _ = f.b.redis.Del(ctx, lockKey).Err() })
	committed, err := f.b.CommitInflightTransaction(ctx, hold.TransactionID, big.NewInt(0))
	require.NoError(t, err)
	work, err := f.ds.GetOutboxByTransactionID(ctx, settlementShadowWork(hold.TransactionID, committed, model.LineageTypeShadowCommit, nil).TransactionID)
	require.NoError(t, err)
	require.NotNil(t, work)
	require.NotEqual(t, model.OutboxStatusCompleted, work.Status)
	legacyID := hold.TransactionID + "_" + model.LineageTypeShadowCommit
	payload, err := json.Marshal(shadowWorkPayload{ParentTransactionID: hold.TransactionID, Amounts: amounts})
	require.NoError(t, err)
	result, err := f.ds.(*database.Datasource).Conn.ExecContext(ctx,
		"UPDATE blnk.lineage_outbox SET transaction_id = $1, payload = $2 WHERE id = $3", legacyID, payload, work.ID)
	require.NoError(t, err)
	updated, err := result.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(1), updated)
	require.NoError(t, f.b.redis.Del(ctx, lockKey).Err())
	work, err = f.ds.GetOutboxByTransactionID(ctx, legacyID)
	require.NoError(t, err)
	require.NotNil(t, work)
	return f, byProvider, work
}

func legacyShadowAppliedChildren(t *testing.T, ds database.IDataSource, shadowID string) []model.Transaction {
	t.Helper()
	ctx := context.Background()
	rows, err := ds.(*database.Datasource).Conn.QueryContext(ctx,
		"SELECT transaction_id FROM blnk.transactions WHERE parent_transaction = $1 AND status = 'APPLIED' ORDER BY transaction_id", shadowID)
	require.NoError(t, err)
	var ids []string
	for rows.Next() {
		var id string
		require.NoError(t, rows.Scan(&id))
		ids = append(ids, id)
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	children := make([]model.Transaction, 0, len(ids))
	for _, id := range ids {
		child, err := ds.GetTransaction(ctx, id)
		require.NoError(t, err)
		children = append(children, *child)
	}
	return children
}

func TestLegacyShadowCommitReusesRandomReceiptsAndRetriesCompletion(t *testing.T) {
	for _, previousB := range []int64{0, 1000} {
		t.Run(fmt.Sprintf("preexisting_b=%d", previousB), func(t *testing.T) {
			ctx := context.Background()
			f, shadows, work := legacyShadowCommitFixture(t, map[string]int64{"a": 5000, "b": 5000 - previousB})
			priorA, err := f.b.CommitInflightTransaction(ctx, shadows["a"].TransactionID, big.NewInt(5000))
			require.NoError(t, err)
			if previousB > 0 {
				_, err = f.b.CommitInflightTransaction(ctx, shadows["b"].TransactionID, big.NewInt(previousB))
				require.NoError(t, err)
			}
			fault := &legacyShadowCompletionFailure{IDataSource: f.ds, workID: work.ID, err: errors.New("legacy completion write unavailable")}
			fault.fail.Store(true)
			f.b.datasource = fault
			require.ErrorIs(t, f.b.ProcessLineageFromOutbox(ctx, *work), fault.err, "the movement can land before the completion acknowledgment fails")
			stored, err := f.ds.GetOutboxByTransactionID(ctx, work.TransactionID)
			require.NoError(t, err)
			require.NotEqual(t, model.OutboxStatusCompleted, stored.Status)
			beforeA := legacyShadowAppliedChildren(t, f.ds, shadows["a"].TransactionID)
			beforeB := legacyShadowAppliedChildren(t, f.ds, shadows["b"].TransactionID)
			require.Len(t, beforeA, 1)
			require.Equal(t, priorA.TransactionID, beforeA[0].TransactionID)
			wantBCount := 1
			if previousB > 0 {
				wantBCount++
			}
			require.Len(t, beforeB, wantBCount)
			stableReference := shadowCommitReference(work.TransactionID, shadows["b"].TransactionID)
			stable, err := f.ds.GetTransactionByRef(ctx, stableReference)
			require.NoError(t, err, "new legacy writes need an identity that survives retries")
			require.Equal(t, shadows["b"].TransactionID, stable.ParentTransaction)
			require.Equal(t, big.NewInt(5000-previousB).String(), stable.PreciseAmount.String())

			for attempt := 0; attempt < 2; attempt++ {
				require.NoError(t, f.b.ProcessLineageFromOutbox(ctx, *work))
			}
			require.Equal(t, beforeA, legacyShadowAppliedChildren(t, f.ds, shadows["a"].TransactionID))
			require.Equal(t, beforeB, legacyShadowAppliedChildren(t, f.ds, shadows["b"].TransactionID))
			stored, err = f.ds.GetOutboxByTransactionID(ctx, work.TransactionID)
			require.NoError(t, err)
			require.Equal(t, model.OutboxStatusCompleted, stored.Status)
			f.assertSettledBalances(t, "0", map[string]string{"a": "0", "b": "0"})
		})
	}
}

func TestLegacyShadowCommitAmbiguousPartialPlanDoesNotMoveOrComplete(t *testing.T) {
	ctx := context.Background()
	f, shadows, work := legacyShadowCommitFixture(t, map[string]int64{"a": 2000})
	prior, err := f.b.CommitInflightTransaction(ctx, shadows["a"].TransactionID, big.NewInt(1000))
	require.NoError(t, err)
	beforeSource, err := f.ds.GetBalanceByIDLite(prior.Source)
	require.NoError(t, err)
	beforeDestination, err := f.ds.GetBalanceByIDLite(prior.Destination)
	require.NoError(t, err)

	// A random-reference receipt does not identify which legacy work it
	// satisfied. This saved share is neither the whole hold nor its remainder.
	err = f.b.ProcessLineageFromOutbox(ctx, *work)
	require.Error(t, err, "ambiguous partial legacy work must not silently settle another share")
	stored, err := f.ds.GetOutboxByTransactionID(ctx, work.TransactionID)
	require.NoError(t, err)
	require.NotEqual(t, model.OutboxStatusCompleted, stored.Status)
	children := legacyShadowAppliedChildren(t, f.ds, shadows["a"].TransactionID)
	require.Len(t, children, 1)
	require.Equal(t, prior.TransactionID, children[0].TransactionID)
	for balanceID, before := range map[string]*model.Balance{prior.Source: beforeSource, prior.Destination: beforeDestination} {
		after, err := f.ds.GetBalanceByIDLite(balanceID)
		require.NoError(t, err)
		require.Equal(t, before.Balance.String(), after.Balance.String())
		require.Equal(t, before.InflightDebitBalance.String(), after.InflightDebitBalance.String())
		require.Equal(t, before.InflightCreditBalance.String(), after.InflightCreditBalance.String())
	}
}

func TestLegacyShadowCommitWithoutPlanRejectsMalformedOldReceipt(t *testing.T) {
	ctx := context.Background()
	f, shadows, work := legacyShadowCommitFixture(t, nil)
	var payload shadowWorkPayload
	require.NoError(t, json.Unmarshal(work.Payload, &payload))
	require.Nil(t, payload.Amounts)
	otherSource, otherDestination := newBalancePair(t, f.ds)
	// This real payment points at the shadow hold but moves different balances.
	// Its amount satisfies the old unvalidated SUM(parent_transaction) check.
	wrong, err := f.b.QueueTransaction(ctx, &model.Transaction{
		Source: otherSource.BalanceID, Destination: otherDestination.BalanceID,
		ParentTransaction: shadows["a"].TransactionID,
		Reference:         model.GenerateUUIDWithSuffix("legacy_wrong_movement"),
		Amount:            50, Precision: 100, Currency: "USD", SkipQueue: true, AllowOverdraft: true,
	})
	require.NoError(t, err)
	require.Equal(t, shadows["a"].TransactionID, wrong.ParentTransaction)
	committed, err := f.ds.GetTotalCommittedTransactions(ctx, shadows["a"].TransactionID)
	require.NoError(t, err)
	require.Zero(t, committed.Sign(), "a payment between other accounts did not settle this hold")

	err = f.b.ProcessLineageFromOutbox(ctx, *work)
	require.Error(t, err, "a legacy plan must verify old receipts before omitting an apparently completed hold")
	stored, err := f.ds.GetOutboxByTransactionID(ctx, work.TransactionID)
	require.NoError(t, err)
	require.NotEqual(t, model.OutboxStatusCompleted, stored.Status)
	children := legacyShadowAppliedChildren(t, f.ds, shadows["a"].TransactionID)
	require.Len(t, children, 1)
	require.Equal(t, wrong.TransactionID, children[0].TransactionID)
	require.Empty(t, legacyShadowAppliedChildren(t, f.ds, shadows["b"].TransactionID), "validate old movements before settling another provider")
	aggregate, err := f.ds.GetBalanceByIDLite(shadows["a"].Source)
	require.NoError(t, err)
	require.Equal(t, "10000", aggregate.Balance.String())
	require.Equal(t, "10000", aggregate.InflightDebitBalance.String())
}
