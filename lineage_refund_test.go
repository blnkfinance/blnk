package blnk

import (
	"context"
	"fmt"
	"math/big"
	"testing"

	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/database/mocks"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

type lineageRefundFixture struct {
	b                         *Blnk
	ds                        database.IDataSource
	source, destination       *model.Balance
	debit, refund             *model.Transaction
	debitOutbox, refundOutbox *model.LineageOutbox
}

func newLineageRefundFixture(t *testing.T, queuedRefund, processDebit bool) *lineageRefundFixture {
	t.Helper()
	return newLineageRefundAttemptFixture(t, queuedRefund, processDebit, false)
}

func newLineageRefundAttemptFixture(t *testing.T, queuedRefund, processDebit, retry bool) *lineageRefundFixture {
	t.Helper()
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	source := lineageCreditDestination(t, b)
	_, destination := newBalancePair(t, ds)
	for i, amount := range []float64{60, 40} {
		deposit, err := b.QueueTransaction(ctx, &model.Transaction{
			Source: "@world", Destination: source.BalanceID, Reference: model.GenerateUUIDWithSuffix("refund_deposit"),
			Amount: amount, Precision: 100, Currency: "USD", AllowOverdraft: true, SkipQueue: true,
			MetaData: map[string]interface{}{LineageProviderKey: fmt.Sprintf("provider%d", i)},
		})
		require.NoError(t, err)
		entry, err := ds.GetOutboxByTransactionID(ctx, deposit.TransactionID)
		require.NoError(t, err)
		require.NotNil(t, entry)
		require.NoError(t, b.ProcessLineageFromOutbox(ctx, *entry))
		require.NoError(t, ds.MarkOutboxCompleted(ctx, entry.ID))
	}
	debit, err := b.QueueTransaction(ctx, &model.Transaction{
		Source: source.BalanceID, Destination: destination.BalanceID, Reference: model.GenerateUUIDWithSuffix("refund_debit"),
		Amount: 80, Precision: 100, Currency: "USD", SkipQueue: true,
	})
	require.NoError(t, err)
	debitOutbox, err := ds.GetOutboxByTransactionID(ctx, debit.TransactionID)
	require.NoError(t, err)
	require.NotNil(t, debitOutbox)
	if processDebit {
		require.NoError(t, b.ProcessLineageFromOutbox(ctx, *debitOutbox))
		require.NoError(t, ds.MarkOutboxCompleted(ctx, debitOutbox.ID))
	}
	if retry {
		first, err := b.RefundTransaction(ctx, debit.TransactionID, false)
		require.NoError(t, err)
		rejectQueuedRefund(t, b, first)
	}
	refund, err := b.RefundTransactionWithOptions(ctx, debit.TransactionID, RefundOptions{
		SkipQueue: !queuedRefund,
		MetaData: map[string]interface{}{
			LineageProviderKey:    "caller_supplied_provider",
			LineageFundAllocation: []interface{}{map[string]interface{}{"provider": "caller_supplied_provider", "amount": "999999"}},
		},
	})
	require.NoError(t, err)
	if queuedRefund {
		b.Config().Transaction.EnableCoalescing = false
		refund, err = b.ProcessQueuedTransaction(ctx, createQueueCopy(refund, refund.Reference), false)
		require.NoError(t, err)
	}
	refundOutbox, err := ds.GetOutboxByTransactionID(ctx, refund.TransactionID)
	require.NoError(t, err)
	require.NotNil(t, refundOutbox, "restoration intent must commit with the main refund")
	require.Equal(t, model.LineageTypeRefundCredit, refundOutbox.LineageType)
	return &lineageRefundFixture{b: b, ds: ds, source: &source, destination: destination,
		debit: debit, refund: refund, debitOutbox: debitOutbox, refundOutbox: refundOutbox}
}

func TestLineageRefundRestoresOriginalProviders(t *testing.T) {
	for _, tc := range []struct{ queued, retry bool }{{}, {queued: true}, {retry: true}, {queued: true, retry: true}} {
		t.Run(fmt.Sprintf("queued=%t/retry=%t", tc.queued, tc.retry), func(t *testing.T) {
			f := newLineageRefundAttemptFixture(t, tc.queued, true, tc.retry)
			ctx := context.Background()
			main, err := f.ds.GetBalanceByIDLite(f.source.BalanceID)
			require.NoError(t, err)
			require.Equal(t, "10000", main.Balance.String())
			for attempt := 0; attempt < 2; attempt++ {
				require.NoError(t, f.b.ProcessLineageFromOutbox(ctx, *f.refundOutbox))
				require.NoError(t, f.ds.MarkOutboxCompleted(ctx, f.refundOutbox.ID))
			}
			mappings, err := f.ds.GetLineageMappings(ctx, f.source.BalanceID)
			require.NoError(t, err)
			require.Len(t, mappings, 2, "caller metadata must not create a different provider")
			want := map[string]string{"provider0": "-6000", "provider1": "-4000"}
			for _, mapping := range mappings {
				shadow, err := f.ds.GetBalanceByIDLite(mapping.ShadowBalanceID)
				require.NoError(t, err)
				require.Equal(t, want[mapping.Provider], shadow.Balance.String())
				aggregate, err := f.ds.GetBalanceByIDLite(mapping.AggregateBalanceID)
				require.NoError(t, err)
				require.Equal(t, main.Balance.String(), aggregate.Balance.String())
			}
			restored, err := f.ds.GetTransactionsByShadowFor(ctx, f.refund.TransactionID)
			require.NoError(t, err)
			require.Len(t, restored, 2)
			total := new(big.Int)
			for _, row := range restored {
				total.Add(total, row.PreciseAmount)
				require.Equal(t, "refund", row.MetaData["_lineage_type"])
			}
			require.Equal(t, "8000", total.String())
		})
	}
}

func TestLineageRefundCandidatePreservesUnsupportedPaths(t *testing.T) {
	for _, kind := range []string{"unrelated queued suffix", "legacy original without lineage", "inflight original"} {
		t.Run(kind, func(t *testing.T) {
			ds := new(mocks.MockDataSource)
			b := &Blnk{datasource: ds}
			source, destination := postingBalance("untracked", 0), postingBalance("tracked", 100)
			destination.TrackFundLineage = true
			refund := &model.Transaction{TransactionID: "refund", ParentTransaction: "original", Reference: model.RefundReference("original"),
				Source: source.BalanceID, Destination: destination.BalanceID, Currency: "USD", Precision: 100, PreciseAmount: big.NewInt(100), Status: StatusApplied}
			if kind == "unrelated queued suffix" {
				refund.ParentTransaction, refund.Reference = "queued", "customer_refund_q"
				ds.On("GetTransaction", mock.Anything, "queued").Return(&model.Transaction{TransactionID: "queued", Status: StatusQueued, Reference: "customer_refund"}, nil).Once()
			} else {
				original := refund.Clone()
				original.TransactionID, original.Source, original.Destination = "original", refund.Destination, refund.Source
				original.ParentTransaction = ""
				ds.On("GetTransaction", mock.Anything, "original").Return(original, nil).Once()
				var initial *model.LineageOutbox
				if kind == "inflight original" {
					initial = &model.LineageOutbox{LineageType: model.LineageTypeDebit, Inflight: true}
				}
				ds.On("GetOutboxByTransactionID", mock.Anything, "original").Return(initial, nil).Once()
			}
			handled, err := b.processRefundLineage(context.Background(), refund, source, destination)
			require.NoError(t, err)
			require.False(t, handled, "unsupported candidates must keep their existing lineage behavior")
			ds.AssertExpectations(t)
		})
	}
}

func TestLineageRefundRejectsChangedCanonicalMovement(t *testing.T) {
	for _, queued := range []bool{false, true} {
		for _, change := range []struct {
			name   string
			mutate func(*model.Transaction)
		}{
			{name: "amount", mutate: func(txn *model.Transaction) { txn.PreciseAmount = big.NewInt(101) }},
			{name: "source", mutate: func(txn *model.Transaction) { txn.Source = "other" }},
			{name: "destination", mutate: func(txn *model.Transaction) { txn.Destination = "other" }},
			{name: "currency", mutate: func(txn *model.Transaction) { txn.Currency = "EUR" }},
			{name: "precision", mutate: func(txn *model.Transaction) { txn.Precision = 10 }},
		} {
			t.Run(fmt.Sprintf("queued=%t/%s", queued, change.name), func(t *testing.T) {
				ds := new(mocks.MockDataSource)
				b := &Blnk{datasource: ds}
				original := &model.Transaction{TransactionID: "original", Source: "tracked", Destination: "untracked",
					Currency: "USD", Precision: 100, PreciseAmount: big.NewInt(100), Status: StatusApplied}
				refund := prepareRefundTransaction(original, RefundOptions{SkipQueue: !queued})
				refund.Status = StatusApplied
				if queued {
					placeholder := refund.Clone()
					placeholder.Status = StatusQueued
					refund.ParentTransaction, refund.Reference = placeholder.TransactionID, placeholder.Reference+"_q"
					ds.On("GetTransaction", mock.Anything, placeholder.TransactionID).Return(placeholder, nil).Once()
				} else {
					ds.On("GetTransaction", mock.Anything, original.TransactionID).Return(original, nil).Once()
				}
				change.mutate(refund)
				_, err := b.resolveLineageRefund(context.Background(), refund)
				require.Error(t, err)
				ds.AssertExpectations(t)
			})
		}
	}
}

func TestLineageRefundFindsReleaseWithChangedShadowMetadata(t *testing.T) {
	f := newLineageRefundFixture(t, false, true)
	ctx := context.Background()
	release, err := f.ds.GetTransactionByRef(ctx, releaseReference(f.debit.Reference, "provider1"))
	require.NoError(t, err)
	release.MetaData["_shadow_for"] = "unrelated_parent"
	require.NoError(t, f.ds.UpdateTransactionMetadata(ctx, release.TransactionID, release.MetaData))
	require.ErrorContains(t, f.b.ProcessLineageFromOutbox(ctx, *f.refundOutbox), "does not match lineage debit")
	restored, err := f.ds.GetTransactionsByShadowFor(ctx, f.refund.TransactionID)
	require.NoError(t, err)
	require.Empty(t, restored, "validate every durable release before restoring the first provider")
	mappings, err := f.ds.GetLineageMappings(ctx, f.source.BalanceID)
	require.NoError(t, err)
	aggregate, err := f.ds.GetBalanceByIDLite(mappings[0].AggregateBalanceID)
	require.NoError(t, err)
	require.Equal(t, "2000", aggregate.Balance.String(), "changing metadata cannot hide an unmatched release")
}

func TestLineageRefundRestoresOnlyAttributedPortion(t *testing.T) {
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	source := lineageCreditDestination(t, b)
	_, destination := newBalancePair(t, ds)
	for i, amount := range []float64{40, 60} {
		var metadata map[string]interface{}
		if i == 0 {
			metadata = map[string]interface{}{LineageProviderKey: "known_provider"}
		}
		deposit, err := b.QueueTransaction(ctx, &model.Transaction{Source: "@world", Destination: source.BalanceID,
			Reference: model.GenerateUUIDWithSuffix("partial_attribution"), Amount: amount, Precision: 100, Currency: "USD",
			SkipQueue: true, AllowOverdraft: true, MetaData: metadata})
		require.NoError(t, err)
		entry, err := ds.GetOutboxByTransactionID(ctx, deposit.TransactionID)
		require.NoError(t, err)
		if i == 0 {
			require.NotNil(t, entry)
			require.NoError(t, b.ProcessLineageFromOutbox(ctx, *entry))
			require.NoError(t, ds.MarkOutboxCompleted(ctx, entry.ID))
		} else {
			require.Nil(t, entry)
		}
	}
	debit, err := b.QueueTransaction(ctx, &model.Transaction{Source: source.BalanceID, Destination: destination.BalanceID,
		Reference: model.GenerateUUIDWithSuffix("partial_debit"), Amount: 80, Precision: 100, Currency: "USD", SkipQueue: true})
	require.NoError(t, err)
	initial, err := ds.GetOutboxByTransactionID(ctx, debit.TransactionID)
	require.NoError(t, err)
	require.NotNil(t, initial)
	require.NoError(t, b.ProcessLineageFromOutbox(ctx, *initial))
	require.NoError(t, ds.MarkOutboxCompleted(ctx, initial.ID))
	refund, err := b.RefundTransaction(ctx, debit.TransactionID, true)
	require.NoError(t, err)
	work, err := ds.GetOutboxByTransactionID(ctx, refund.TransactionID)
	require.NoError(t, err)
	require.NotNil(t, work)
	require.Equal(t, model.LineageTypeRefundCredit, work.LineageType)
	require.NoError(t, b.ProcessLineageFromOutbox(ctx, *work))
	require.NoError(t, ds.MarkOutboxCompleted(ctx, work.ID))
	mapping, err := ds.GetLineageMappingByProvider(ctx, source.BalanceID, "known_provider")
	require.NoError(t, err)
	require.NotNil(t, mapping)
	aggregate, err := ds.GetBalanceByIDLite(mapping.AggregateBalanceID)
	require.NoError(t, err)
	require.Equal(t, "4000", aggregate.Balance.String())
	require.Equal(t, "10000", balanceOf(t, ds, source.BalanceID))
	restored, err := ds.GetTransactionsByShadowFor(ctx, refund.TransactionID)
	require.NoError(t, err)
	require.Len(t, restored, 1)
	require.Equal(t, "4000", restored[0].PreciseAmount.String())
}
