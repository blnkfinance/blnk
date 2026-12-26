package blnk

import (
	"context"
	"errors"
	"math/big"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

type refundRestoreFailureDatasource struct {
	database.IDataSource
	refundID string
	writes   atomic.Int64
	failed   atomic.Bool
}

func (d *refundRestoreFailureDatasource) RecordTransactionWithBalancesAndOutbox(ctx context.Context, txn *model.Transaction, source, destination *model.Balance, outbox *model.LineageOutbox) (*model.Transaction, error) {
	if txn.MetaData["_shadow_for"] == d.refundID && txn.MetaData["_lineage_type"] == "refund" {
		if d.writes.Add(1) == 2 {
			d.failed.Store(true)
			return nil, errors.New("injected second refund restoration write failure")
		}
	}
	return d.IDataSource.RecordTransactionWithBalancesAndOutbox(ctx, txn, source, destination, outbox)
}

func TestLineageRefundRetryCompletesPartialProviderRestoration(t *testing.T) {
	fixture := newLineageRefundFixture(t, false, true)
	ctx := context.Background()
	mappings, err := fixture.ds.GetLineageMappings(ctx, fixture.source.BalanceID)
	require.NoError(t, err)
	require.Len(t, mappings, 2)
	faulty := &refundRestoreFailureDatasource{IDataSource: fixture.ds, refundID: fixture.refund.TransactionID}
	fixture.b.datasource = faulty
	t.Cleanup(func() { fixture.b.datasource = fixture.ds })

	firstErr := fixture.b.ProcessLineageFromOutbox(ctx, *fixture.refundOutbox)
	require.ErrorContains(t, firstErr, "injected second refund restoration write failure")
	require.True(t, faulty.failed.Load())
	require.NoError(t, fixture.ds.MarkOutboxFailed(ctx, fixture.refundOutbox.ID, firstErr.Error()))
	partial, err := fixture.ds.GetTransactionsByShadowFor(ctx, fixture.refund.TransactionID)
	require.NoError(t, err)
	require.Len(t, partial, 1, "the first provider restoration committed before the second write failed")
	aggregate, err := fixture.ds.GetBalanceByIDLite(mappings[0].AggregateBalanceID)
	require.NoError(t, err)
	wantPartial := new(big.Int).Add(big.NewInt(2000), partial[0].PreciseAmount)
	require.Equal(t, wantPartial.String(), aggregate.Balance.String())

	require.NoError(t, fixture.b.ProcessLineageFromOutbox(ctx, *fixture.refundOutbox))
	require.NoError(t, fixture.ds.MarkOutboxCompleted(ctx, fixture.refundOutbox.ID))
	require.NoError(t, fixture.b.ProcessLineageFromOutbox(ctx, *fixture.refundOutbox), "an acknowledgement retry must also be harmless")
	restored, err := fixture.ds.GetTransactionsByShadowFor(ctx, fixture.refund.TransactionID)
	require.NoError(t, err)
	require.Len(t, restored, 2)
	var preserved int
	total := new(big.Int)
	for _, row := range restored {
		total.Add(total, row.PreciseAmount)
		if row.TransactionID == partial[0].TransactionID {
			preserved++
		}
	}
	require.Equal(t, 1, preserved, "retry must retain the already committed provider restoration")
	require.Equal(t, "8000", total.String())
	require.Equal(t, int64(3), faulty.writes.Load(), "only the failed provider write is retried")
	aggregate, err = fixture.ds.GetBalanceByIDLite(mappings[0].AggregateBalanceID)
	require.NoError(t, err)
	require.Equal(t, "10000", aggregate.Balance.String())
	wantProviders := map[string]string{"provider0": "-6000", "provider1": "-4000"}
	for _, mapping := range mappings {
		shadow, err := fixture.ds.GetBalanceByIDLite(mapping.ShadowBalanceID)
		require.NoError(t, err)
		require.Equal(t, wantProviders[mapping.Provider], shadow.Balance.String())
	}
	entry, err := fixture.ds.GetOutboxByTransactionID(ctx, fixture.refund.TransactionID)
	require.NoError(t, err)
	require.Equal(t, model.OutboxStatusCompleted, entry.Status)
	require.Equal(t, 1, entry.Attempts)
}

// Return the selected refund for each simulated expired lease, without claiming
// unrelated integration-test outbox rows. The real worker still decides whether
// a dependency wait consumes attempts or completes the refund.
type refundWaitDatasource struct {
	database.IDataSource
	entry     model.LineageOutbox
	failed    atomic.Int64
	completed atomic.Int64
}

func (d *refundWaitDatasource) ClaimPendingOutboxEntries(context.Context, int, time.Duration) ([]model.LineageOutbox, error) {
	return []model.LineageOutbox{d.entry}, nil
}

func (d *refundWaitDatasource) MarkOutboxFailed(ctx context.Context, id int64, message string) error {
	d.failed.Add(1)
	return d.IDataSource.MarkOutboxFailed(ctx, id, message)
}

func (d *refundWaitDatasource) MarkOutboxCompleted(ctx context.Context, id int64) error {
	d.completed.Add(1)
	return d.IDataSource.MarkOutboxCompleted(ctx, id)
}

func TestLineageRefundWaitsForOriginalAllocationWithoutMovingShadows(t *testing.T) {
	fixture := newLineageRefundFixture(t, false, false)
	ctx := context.Background()
	mappings, err := fixture.ds.GetLineageMappings(ctx, fixture.source.BalanceID)
	require.NoError(t, err)
	require.Len(t, mappings, 2)
	before := make(map[string]*model.Balance)
	for _, id := range []string{mappings[0].AggregateBalanceID, mappings[0].ShadowBalanceID, mappings[1].ShadowBalanceID} {
		before[id], err = fixture.ds.GetBalanceByIDLite(id)
		require.NoError(t, err)
	}
	waiting := &refundWaitDatasource{IDataSource: fixture.ds, entry: *fixture.refundOutbox}
	fixture.b.datasource = waiting
	t.Cleanup(func() { fixture.b.datasource = fixture.ds })
	worker := NewLineageOutboxProcessor(fixture.b)
	for attempt := 0; attempt < 7; attempt++ {
		require.ErrorIs(t, fixture.b.ProcessLineageFromOutbox(ctx, *fixture.refundOutbox), errInitialLineagePending)
		worker.processBatch(ctx)
	}
	require.Zero(t, waiting.failed.Load(), "waiting beyond the five-attempt budget must not exhaust refund recovery")
	require.Zero(t, waiting.completed.Load(), "the refund cannot be acknowledged before original provider allocations exist")
	for id, snapshot := range before {
		after, err := fixture.ds.GetBalanceByIDLite(id)
		require.NoError(t, err)
		require.Equal(t, snapshot, after, "pending original lineage must not change shadow balances or counters")
	}
	restored, err := fixture.ds.GetTransactionsByShadowFor(ctx, fixture.refund.TransactionID)
	require.NoError(t, err)
	require.Empty(t, restored)
	entry, err := fixture.ds.GetOutboxByTransactionID(ctx, fixture.refund.TransactionID)
	require.NoError(t, err)
	require.Equal(t, model.OutboxStatusPending, entry.Status)
	require.Zero(t, entry.Attempts)

	require.NoError(t, fixture.b.ProcessLineageFromOutbox(ctx, *fixture.debitOutbox))
	require.NoError(t, fixture.ds.MarkOutboxCompleted(ctx, fixture.debitOutbox.ID))
	worker.processBatch(ctx)
	require.Zero(t, waiting.failed.Load())
	require.Equal(t, int64(1), waiting.completed.Load())
	restored, err = fixture.ds.GetTransactionsByShadowFor(ctx, fixture.refund.TransactionID)
	require.NoError(t, err)
	require.Len(t, restored, 2, "the deferred refund recovers every original provider after the dependency completes")
	aggregate, err := fixture.ds.GetBalanceByIDLite(mappings[0].AggregateBalanceID)
	require.NoError(t, err)
	require.Equal(t, "10000", aggregate.Balance.String())
}

func TestLineageRefundRejectsCollidingRestoreReferences(t *testing.T) {
	for _, change := range []struct {
		name   string
		mutate func(*model.Transaction)
	}{
		{"another refund", func(txn *model.Transaction) { txn.MetaData["_shadow_for"] = "other-refund" }},
		{"another release", func(txn *model.Transaction) { txn.MetaData["_refund_of"] = "other-release" }},
		{"reference", func(txn *model.Transaction) { txn.Reference = "other-reference" }},
		{"source", func(txn *model.Transaction) { txn.Source = "other-shadow" }},
		{"destination", func(txn *model.Transaction) { txn.Destination = "other-aggregate" }},
		{"amount", func(txn *model.Transaction) { txn.PreciseAmount = big.NewInt(1) }},
		{"missing amount", func(txn *model.Transaction) { txn.PreciseAmount = nil }},
		{"currency", func(txn *model.Transaction) { txn.Currency = "EUR" }},
		{"precision", func(txn *model.Transaction) { txn.Precision = 1 }},
		{"provider", func(txn *model.Transaction) { txn.MetaData["_provider"] = "other-provider" }},
		{"type", func(txn *model.Transaction) { txn.MetaData["_lineage_type"] = "release" }},
		{"main balance", func(txn *model.Transaction) { txn.MetaData["_main_balance"] = "other-main" }},
		{"missing metadata", func(txn *model.Transaction) { txn.MetaData = nil }},
		{"queued", func(txn *model.Transaction) { txn.Status = StatusQueued }},
		{"inflight", func(txn *model.Transaction) { txn.Status = StatusInflight }},
		{"rejected", func(txn *model.Transaction) { txn.Status = StatusRejected }},
	} {
		t.Run(change.name, func(t *testing.T) {
			b, ds, server, hooks := newPostingFailureBlnk(t)
			refund := &model.Transaction{TransactionID: "refund", Destination: "tracked-main", Currency: "USD", Precision: 100}
			release := &model.Transaction{TransactionID: "release", Source: "aggregate", Destination: "shadow", Currency: "USD", Precision: 100, PreciseAmount: big.NewInt(6000),
				MetaData: map[string]interface{}{"_provider": "provider"}}
			reference := refundLineageReference(refund.TransactionID, release.TransactionID)
			prior := model.Transaction{
				TransactionID: "collision", Reference: reference, Status: StatusApplied,
				Source: "shadow", Destination: "aggregate", Currency: "USD", Precision: 100, PreciseAmount: big.NewInt(6000),
				MetaData: map[string]interface{}{
					"_shadow_for": "refund", "_refund_of": "release", "_provider": "provider",
					"_lineage_type": "refund", "_main_balance": "tracked-main",
				},
			}
			change.mutate(&prior)
			ds.On("TransactionExistsByRef", mock.Anything, reference).Return(true, nil).Once()
			ds.On("GetTransactionByRef", mock.Anything, reference).Return(prior, nil).Once()
			ds.On("GetTransaction", mock.Anything, prior.TransactionID).Return(&prior, nil).Once()
			err := b.restoreRefundLineageRelease(context.Background(), refund, release)
			require.ErrorContains(t, err, "does not match its release", "an occupied reference alone never proves restoration completed")
			ds.AssertNotCalled(t, "RecordTransactionWithBalancesAndOutbox", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
			require.Zero(t, hooks.postCalls)
			require.Empty(t, server.Keys(), "the collision must release locks for a later retry")
		})
	}
}

func TestLineageRefundDoesNotBlockUnattributedOriginalDebit(t *testing.T) {
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	source := lineageCreditDestination(t, b)
	_, destination := newBalancePair(t, ds)
	_, err := b.QueueTransaction(ctx, &model.Transaction{
		Reference: model.GenerateUUIDWithSuffix("unattributed_funding"), Source: "@world", Destination: source.BalanceID,
		Amount: 100, Precision: 100, Currency: "USD", SkipQueue: true, AllowOverdraft: true,
	})
	require.NoError(t, err)
	debit, err := b.QueueTransaction(ctx, &model.Transaction{
		Reference: model.GenerateUUIDWithSuffix("unattributed_debit"), Source: source.BalanceID, Destination: destination.BalanceID,
		Amount: 80, Precision: 100, Currency: "USD", SkipQueue: true,
	})
	require.NoError(t, err)
	debitWork, err := ds.GetOutboxByTransactionID(ctx, debit.TransactionID)
	require.NoError(t, err)
	require.NotNil(t, debitWork)
	refund, err := b.RefundTransaction(ctx, debit.TransactionID, true)
	require.NoError(t, err)
	refundWork, err := ds.GetOutboxByTransactionID(ctx, refund.TransactionID)
	require.NoError(t, err)
	require.NotNil(t, refundWork)

	require.NoError(t, b.ProcessLineageFromOutbox(ctx, *debitWork), "the original debit must not wait for its own dependent refund")
	require.NoError(t, ds.MarkOutboxCompleted(ctx, debitWork.ID))
	require.NoError(t, b.ProcessLineageFromOutbox(ctx, *refundWork))
	require.NoError(t, ds.MarkOutboxCompleted(ctx, refundWork.ID))
	require.NoError(t, b.ProcessLineageFromOutbox(ctx, *refundWork))
	mappings, err := ds.GetLineageMappings(ctx, source.BalanceID)
	require.NoError(t, err)
	require.Empty(t, mappings, "unattributed funds must stay unattributed")
	for _, txn := range []*model.Transaction{debit, refund} {
		shadows, err := ds.GetTransactionsByShadowFor(ctx, txn.TransactionID)
		require.NoError(t, err)
		require.Empty(t, shadows)
		entry, err := ds.GetOutboxByTransactionID(ctx, txn.TransactionID)
		require.NoError(t, err)
		require.Equal(t, model.OutboxStatusCompleted, entry.Status)
	}
	require.Equal(t, "10000", balanceOf(t, ds, source.BalanceID))
	require.Equal(t, "0", balanceOf(t, ds, destination.BalanceID))
}

func TestLineageRefundAcquiresEveryProviderLockBeforeRestoring(t *testing.T) {
	for _, blocked := range []string{"aggregate", "first provider", "second provider"} {
		t.Run(blocked, func(t *testing.T) {
			fixture := newLineageRefundFixture(t, false, true)
			ctx := context.Background()
			mappings, err := fixture.ds.GetLineageMappings(ctx, fixture.source.BalanceID)
			require.NoError(t, err)
			require.Len(t, mappings, 2)
			ids := []string{mappings[0].AggregateBalanceID, mappings[0].ShadowBalanceID, mappings[1].ShadowBalanceID}
			before := make(map[string]*model.Balance)
			for _, id := range ids {
				before[id], err = fixture.ds.GetBalanceByIDLite(id)
				require.NoError(t, err)
			}
			blockedID := ids[0]
			switch blocked {
			case "first provider":
				blockedID = ids[1]
			case "second provider":
				blockedID = ids[2]
			}
			// Use the same helper as credit/debit workers. Holding even the
			// later provider must prevent all refund movement, not merely that
			// provider's write after an earlier provider already restored.
			blocker, err := fixture.b.acquireLineageLocks(ctx, []string{blockedID})
			require.NoError(t, err)
			locked := true
			t.Cleanup(func() {
				if locked {
					require.NoError(t, blocker.Unlock(ctx))
				}
			})
			require.ErrorContains(t, fixture.b.ProcessLineageFromOutbox(ctx, *fixture.refundOutbox), "failed to acquire lineage locks")
			for id, snapshot := range before {
				after, err := fixture.ds.GetBalanceByIDLite(id)
				require.NoError(t, err)
				require.Equal(t, snapshot, after, "a competing lineage operation cannot observe a partially restored refund")
			}
			restored, err := fixture.ds.GetTransactionsByShadowFor(ctx, fixture.refund.TransactionID)
			require.NoError(t, err)
			require.Empty(t, restored)
			require.NoError(t, blocker.Unlock(ctx))
			locked = false
			require.NoError(t, fixture.b.ProcessLineageFromOutbox(ctx, *fixture.refundOutbox), "releasing the competing lock makes the complete refund retryable")
			require.NoError(t, fixture.ds.MarkOutboxCompleted(ctx, fixture.refundOutbox.ID))
			restored, err = fixture.ds.GetTransactionsByShadowFor(ctx, fixture.refund.TransactionID)
			require.NoError(t, err)
			require.Len(t, restored, 2)
			require.Equal(t, "10000", balanceOf(t, fixture.ds, mappings[0].AggregateBalanceID))
		})
	}
}
