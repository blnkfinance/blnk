package blnk

import (
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

type settlementRefundFixture struct {
	*lineageReservationFixture
	hold, commit, refund   *model.Transaction
	commitWork, refundWork *model.LineageOutbox
	fault                  *settlementRefundDatasource
}

// Install once before posting can start asynchronous datasource readers.
// Atomic controls select only this fixture's refund for failure injection and
// simulated worker leases; completing its prerequisite does not affect counts.
type settlementRefundDatasource struct {
	database.IDataSource
	refundWork atomic.Pointer[model.LineageOutbox]
	failWrite  atomic.Bool
	writes     atomic.Int64
	failed     atomic.Int64
	completed  atomic.Int64
}

func (d *settlementRefundDatasource) RecordTransactionWithBalancesAndOutbox(ctx context.Context, txn *model.Transaction, source, destination *model.Balance, outbox *model.LineageOutbox) (*model.Transaction, error) {
	if work := d.refundWork.Load(); work != nil && d.failWrite.Load() &&
		txn.MetaData["_shadow_for"] == work.TransactionID && txn.MetaData["_lineage_type"] == "refund" {
		if d.writes.Add(1) == 2 {
			return nil, fmt.Errorf("injected second refund restoration write failure")
		}
	}
	return d.IDataSource.RecordTransactionWithBalancesAndOutbox(ctx, txn, source, destination, outbox)
}

func (d *settlementRefundDatasource) ClaimPendingOutboxEntries(context.Context, int, time.Duration) ([]model.LineageOutbox, error) {
	if work := d.refundWork.Load(); work != nil {
		return []model.LineageOutbox{*work}, nil
	}
	return nil, nil
}

func (d *settlementRefundDatasource) MarkOutboxFailed(ctx context.Context, id int64, message string) error {
	if work := d.refundWork.Load(); work != nil && work.ID == id {
		d.failed.Add(1)
	}
	return d.IDataSource.MarkOutboxFailed(ctx, id, message)
}

func (d *settlementRefundDatasource) MarkOutboxCompleted(ctx context.Context, id int64) error {
	if work := d.refundWork.Load(); work != nil && work.ID == id {
		d.completed.Add(1)
	}
	return d.IDataSource.MarkOutboxCompleted(ctx, id)
}

func newSettlementRefundFixture(t *testing.T, queued, laterCommit, delayShadows bool) *settlementRefundFixture {
	t.Helper()
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	fault := &settlementRefundDatasource{IDataSource: ds}
	b.datasource = fault
	source := lineageCreditDestination(t, b)
	_, destination := newBalancePair(t, ds)
	f := &lineageReservationFixture{b: b, ds: ds, source: source, destination: *destination}
	f.deposit(t, "a", 50)
	f.deposit(t, "b", 50)
	hold := f.debit(t, 80, true)
	lockKey := "shadow-settlement:" + hold.TransactionID
	if delayShadows {
		require.NoError(t, f.b.redis.Set(ctx, lockKey, "delayed-refund-fixture", time.Minute).Err())
		t.Cleanup(func() { _ = f.b.redis.Del(ctx, lockKey).Err() })
	}
	commit, err := f.b.CommitInflightTransaction(ctx, hold.TransactionID, big.NewInt(7000))
	require.NoError(t, err)
	commitWork, err := f.ds.GetOutboxByTransactionID(ctx, settlementShadowWork(hold.TransactionID, commit, model.LineageTypeShadowCommit, nil).TransactionID)
	require.NoError(t, err)
	require.NotNil(t, commitWork)
	if delayShadows {
		require.NoError(t, f.b.redis.Del(ctx, lockKey).Err())
		require.NotEqual(t, model.OutboxStatusCompleted, commitWork.Status)
	} else {
		require.Equal(t, model.OutboxStatusCompleted, commitWork.Status)
	}
	if laterCommit {
		later, err := f.b.CommitInflightTransaction(ctx, hold.TransactionID, big.NewInt(1000))
		require.NoError(t, err)
		f.processOutbox(t, settlementShadowWork(hold.TransactionID, later, model.LineageTypeShadowCommit, nil).TransactionID)
	}
	refund, err := f.b.RefundTransactionWithOptions(ctx, commit.TransactionID, RefundOptions{
		SkipQueue: !queued,
		MetaData: map[string]interface{}{
			LineageProviderKey:    "caller-provider",
			LineageFundAllocation: []interface{}{map[string]interface{}{"provider": "caller-provider", "amount": "999999"}},
		},
	})
	require.NoError(t, err)
	if queued {
		refund, err = f.b.ProcessQueuedTransaction(ctx, createQueueCopy(refund, refund.Reference), false)
		require.NoError(t, err)
	}
	refundWork, err := f.ds.GetOutboxByTransactionID(ctx, refund.TransactionID)
	require.NoError(t, err)
	require.NotNil(t, refundWork)
	require.Equal(t, model.LineageTypeRefundCredit, refundWork.LineageType)
	fault.refundWork.Store(refundWork)
	return &settlementRefundFixture{lineageReservationFixture: f, hold: hold, commit: commit, refund: refund, commitWork: commitWork, refundWork: refundWork, fault: fault}
}

func (f *settlementRefundFixture) requireRestored(t *testing.T, laterCommit bool) {
	t.Helper()
	ctx := context.Background()
	wantBalance, wantHeld := "10000", "1000"
	wantProviders := map[string]string{"a": "-5000", "b": "-5000"}
	if laterCommit {
		wantBalance, wantHeld = "9000", "0"
		wantProviders["b"] = "-4000"
	}
	main, err := f.ds.GetBalanceByIDLite(f.source.BalanceID)
	require.NoError(t, err)
	require.Equal(t, wantBalance, main.Balance.String())
	require.Equal(t, wantHeld, main.InflightDebitBalance.String())
	mappings, err := f.ds.GetLineageMappings(ctx, f.source.BalanceID)
	require.NoError(t, err)
	require.Len(t, mappings, 2, "refund metadata must not introduce another provider")
	for _, mapping := range mappings {
		provider, err := f.ds.GetBalanceByIDLite(mapping.ShadowBalanceID)
		require.NoError(t, err)
		require.Equal(t, wantProviders[mapping.Provider], provider.Balance.String())
		if mapping.Provider == "b" {
			require.Equal(t, wantHeld, provider.InflightCreditBalance.String())
		} else {
			require.Zero(t, provider.InflightCreditBalance.Sign())
		}
		aggregate, err := f.ds.GetBalanceByIDLite(mapping.AggregateBalanceID)
		require.NoError(t, err)
		require.Equal(t, wantBalance, aggregate.Balance.String())
		require.Equal(t, wantHeld, aggregate.InflightDebitBalance.String())
	}
	restored, err := f.ds.GetTransactionsByShadowFor(ctx, f.refund.TransactionID)
	require.NoError(t, err)
	require.Len(t, restored, 2)
	got := make(map[string]string, 2)
	for _, row := range restored {
		provider := row.MetaData["_provider"].(string)
		got[provider] = row.PreciseAmount.String()
		receipt, err := f.ds.GetTransaction(ctx, row.MetaData["_refund_of"].(string))
		require.NoError(t, err)
		require.Equal(t, shadowCommitReference(f.commit.TransactionID, receipt.ParentTransaction), receipt.Reference)
		require.Equal(t, refundLineageReference(f.refund.TransactionID, receipt.TransactionID), row.Reference)
		require.Equal(t, receipt.PreciseAmount.String(), row.PreciseAmount.String())
	}
	require.Equal(t, map[string]string{"a": "5000", "b": "2000"}, got)
}

func TestSettlementRefundRestoresOnlyItsCommitProviders(t *testing.T) {
	for _, queued := range []bool{false, true} {
		for _, later := range []bool{false, true} {
			t.Run(fmt.Sprintf("queued=%t/later_commit=%t", queued, later), func(t *testing.T) {
				f := newSettlementRefundFixture(t, queued, later, false)
				ctx := context.Background()
				var payload shadowWorkPayload
				require.NoError(t, json.Unmarshal(f.commitWork.Payload, &payload))
				for shadowID, amount := range payload.Amounts {
					if amount == "0" {
						continue
					}
					child, err := f.ds.GetTransactionByRef(ctx, shadowCommitReference(f.commit.TransactionID, shadowID))
					require.NoError(t, err)
					for _, id := range []string{shadowID, child.TransactionID} {
						_, err := f.b.UpdateMetadata(ctx, id, map[string]interface{}{"_shadow_for": "edited", "_provider": "edited", "_lineage_type": "edited"})
						require.NoError(t, err)
					}
				}
				for attempt := 0; attempt < 2; attempt++ {
					require.NoError(t, f.b.ProcessLineageFromOutbox(ctx, *f.refundWork))
					f.requireRestored(t, later)
				}
				require.NoError(t, f.ds.MarkOutboxCompleted(ctx, f.refundWork.ID))
			})
		}
	}
}

func TestSettlementRefundWaitsForItsShadowCommit(t *testing.T) {
	f := newSettlementRefundFixture(t, false, false, true)
	ctx := context.Background()
	waiting := f.fault
	worker := NewLineageOutboxProcessor(f.b)
	for attempt := 0; attempt < 7; attempt++ {
		require.ErrorIs(t, f.b.ProcessLineageFromOutbox(ctx, *f.refundWork), errPriorShadowCommitPending)
		worker.processBatch(ctx)
	}
	require.Zero(t, waiting.failed.Load(), "an unfinished dependency must not exhaust refund retry attempts")
	require.Zero(t, waiting.completed.Load())
	restored, err := f.ds.GetTransactionsByShadowFor(ctx, f.refund.TransactionID)
	require.NoError(t, err)
	require.Empty(t, restored)
	require.NoError(t, f.b.ProcessLineageFromOutbox(ctx, *f.commitWork))
	worker.processBatch(ctx)
	require.Equal(t, int64(1), waiting.completed.Load())
	f.requireRestored(t, false)
}

func TestSettlementRefundRetriesOnlyUnrestoredProviders(t *testing.T) {
	f := newSettlementRefundFixture(t, false, false, false)
	ctx := context.Background()
	fault := f.fault
	fault.failWrite.Store(true)
	require.ErrorContains(t, f.b.ProcessLineageFromOutbox(ctx, *f.refundWork), "injected second refund restoration write failure")
	partial, err := f.ds.GetTransactionsByShadowFor(ctx, f.refund.TransactionID)
	require.NoError(t, err)
	require.Len(t, partial, 1)
	require.NoError(t, f.b.ProcessLineageFromOutbox(ctx, *f.refundWork))
	require.NoError(t, f.b.ProcessLineageFromOutbox(ctx, *f.refundWork))
	require.Equal(t, int64(3), fault.writes.Load(), "only the failed restoration write should run again")
	f.requireRestored(t, false)
}

func TestSettlementRefundRejectsOccupiedRestorationReference(t *testing.T) {
	f := newSettlementRefundFixture(t, false, false, false)
	ctx := context.Background()
	releases, handled, err := f.b.settlementRefundReleases(ctx, f.commit)
	require.NoError(t, err)
	require.True(t, handled)
	require.Len(t, releases, 2)
	_, other := newBalancePair(t, f.ds)
	_, err = f.b.QueueTransaction(ctx, &model.Transaction{
		Source: "@world", Destination: other.BalanceID, Amount: 1, Precision: 100, Currency: "USD",
		Reference: refundLineageReference(f.refund.TransactionID, releases[0].TransactionID), AllowOverdraft: true, SkipQueue: true,
	})
	require.NoError(t, err)
	require.ErrorContains(t, f.b.ProcessLineageFromOutbox(ctx, *f.refundWork), "does not match its release")
	restored, err := f.ds.GetTransactionsByShadowFor(ctx, f.refund.TransactionID)
	require.NoError(t, err)
	require.Empty(t, restored)
	work, err := f.ds.GetOutboxByTransactionID(ctx, f.refund.TransactionID)
	require.NoError(t, err)
	require.NotEqual(t, model.OutboxStatusCompleted, work.Status)
}

func TestSettlementRefundRestoresOnlyAttributedCommitShare(t *testing.T) {
	for _, scenario := range []struct {
		name        string
		attributed  float64
		priorCommit bool
	}{
		{name: "partially attributed", attributed: 40},
		{name: "earlier commitment consumed attribution", attributed: 40, priorCommit: true},
		{name: "wholly unattributed"},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			ctx := context.Background()
			b, ds := newCoreTestBlnk(t)
			source := lineageCreditDestination(t, b)
			_, destination := newBalancePair(t, ds)
			f := &lineageReservationFixture{b: b, ds: ds, source: source, destination: *destination}
			if scenario.attributed > 0 {
				f.deposit(t, "known", scenario.attributed)
			}
			_, err := b.QueueTransaction(ctx, &model.Transaction{
				Source: "@world", Destination: source.BalanceID, Amount: 100 - scenario.attributed, Precision: 100, Currency: "USD",
				Reference: model.GenerateUUIDWithSuffix("unattributed_commit_refund"), SkipQueue: true, AllowOverdraft: true,
			})
			require.NoError(t, err)
			hold := f.debit(t, 80, true)
			amount := int64(7000)
			wantMain, wantProvider, wantRows := "10000", "4000", 1
			if scenario.priorCommit {
				prior, err := b.CommitInflightTransaction(ctx, hold.TransactionID, big.NewInt(4000))
				require.NoError(t, err)
				f.processOutbox(t, settlementShadowWork(hold.TransactionID, prior, model.LineageTypeShadowCommit, nil).TransactionID)
				amount, wantMain, wantProvider, wantRows = 3000, "6000", "0", 0
			}
			if scenario.attributed == 0 {
				wantRows = 0
			}
			commit, err := b.CommitInflightTransaction(ctx, hold.TransactionID, big.NewInt(amount))
			require.NoError(t, err)
			f.processOutbox(t, settlementShadowWork(hold.TransactionID, commit, model.LineageTypeShadowCommit, nil).TransactionID)
			refund, err := b.RefundTransaction(ctx, commit.TransactionID, true)
			require.NoError(t, err)
			for attempt := 0; attempt < 2; attempt++ {
				f.processOutbox(t, refund.TransactionID)
			}
			main, err := ds.GetBalanceByIDLite(source.BalanceID)
			require.NoError(t, err)
			require.Equal(t, wantMain, main.Balance.String())
			require.Equal(t, "1000", main.InflightDebitBalance.String())
			rows, err := ds.GetTransactionsByShadowFor(ctx, refund.TransactionID)
			require.NoError(t, err)
			require.Len(t, rows, wantRows)
			if scenario.attributed == 0 {
				mappings, err := ds.GetLineageMappings(ctx, source.BalanceID)
				require.NoError(t, err)
				require.Empty(t, mappings)
				return
			}
			mapping, err := ds.GetLineageMappingByProvider(ctx, source.BalanceID, "known")
			require.NoError(t, err)
			aggregate, err := ds.GetBalanceByIDLite(mapping.AggregateBalanceID)
			require.NoError(t, err)
			require.Equal(t, wantProvider, aggregate.Balance.String())
			require.Zero(t, aggregate.InflightDebitBalance.Sign())
			provider, err := ds.GetBalanceByIDLite(mapping.ShadowBalanceID)
			require.NoError(t, err)
			require.Zero(t, new(big.Int).Add(provider.Balance, aggregate.Balance).Sign())
			require.Zero(t, provider.InflightCreditBalance.Sign())
		})
	}
}
