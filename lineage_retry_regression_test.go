package blnk

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"sync/atomic"
	"testing"

	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/database/mocks"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// Delegate to the real database except at the selected failure boundary. This
// leaves the preceding release (or receive) committed when the worker retries.
type lineageRetryFailureDatasource struct {
	database.IDataSource
	receiveRef       string
	mappingBalanceID string
	mappingProvider  string
	failMapping      bool
	failed           atomic.Bool
}

func (d *lineageRetryFailureDatasource) RecordTransactionWithBalancesAndOutbox(ctx context.Context, txn *model.Transaction, source, destination *model.Balance, outbox *model.LineageOutbox) (*model.Transaction, error) {
	if !d.failMapping && txn.Reference == d.receiveRef && d.failed.CompareAndSwap(false, true) {
		return nil, errors.New("injected lineage receive persistence failure")
	}
	return d.IDataSource.RecordTransactionWithBalancesAndOutbox(ctx, txn, source, destination, outbox)
}

func (d *lineageRetryFailureDatasource) UpsertLineageMapping(ctx context.Context, mapping model.LineageMapping) error {
	if d.failMapping && mapping.BalanceID == d.mappingBalanceID && mapping.Provider == d.mappingProvider && d.failed.CompareAndSwap(false, true) {
		return errors.New("injected destination lineage mapping failure")
	}
	return d.IDataSource.UpsertLineageMapping(ctx, mapping)
}

func TestLineageRetryRepairsCommittedReleases(t *testing.T) {
	for _, tc := range []struct {
		name        string
		deposits    []float64
		transfer    float64
		strategy    string
		failMapping bool
		allocations []int64
	}{
		{name: "full release missing receive", deposits: []float64{60}, transfer: 60, strategy: AllocationFIFO, allocations: []int64{6000}},
		{name: "receive committed mapping missing", deposits: []float64{60}, transfer: 60, strategy: AllocationFIFO, failMapping: true, allocations: []int64{6000}},
		{name: "partial provider retry", deposits: []float64{40, 60}, transfer: 100, strategy: AllocationFIFO, allocations: []int64{4000, 6000}},
		{name: "proportional retry retains prior amount", deposits: []float64{100, 100}, transfer: 100, strategy: AllocationProp, allocations: []int64{5000, 5000}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			b, ds := newCoreTestBlnk(t)
			newTrackedBalance := func(label string) model.Balance {
				identity, err := ds.CreateIdentity(model.Identity{
					FirstName: model.GenerateUUIDWithSuffix(label), LastName: "LineageRetry", Category: "individual",
				})
				require.NoError(t, err)
				balance, err := ds.CreateBalance(model.Balance{
					Currency: "USD", LedgerID: GeneralLedgerID, IdentityID: identity.IdentityID,
					TrackFundLineage: true, AllocationStrategy: tc.strategy,
				})
				require.NoError(t, err)
				return balance
			}
			source := newTrackedBalance("source")
			destination := newTrackedBalance("destination")
			for i, amount := range tc.deposits {
				deposit, err := b.QueueTransaction(ctx, &model.Transaction{
					Reference: model.GenerateUUIDWithSuffix("lineage_deposit"), Source: "@world", Destination: source.BalanceID,
					Amount: amount, Precision: 100, Currency: "USD", SkipQueue: true, AllowOverdraft: true,
					MetaData: map[string]interface{}{LineageProviderKey: fmt.Sprintf("provider%d", i)},
				})
				require.NoError(t, err)
				entry, err := ds.GetOutboxByTransactionID(ctx, deposit.TransactionID)
				require.NoError(t, err)
				require.NotNil(t, entry)
				require.NoError(t, b.ProcessLineageFromOutbox(ctx, *entry))
				require.NoError(t, ds.MarkOutboxCompleted(ctx, entry.ID))
			}

			transfer, err := b.QueueTransaction(ctx, &model.Transaction{
				Reference: model.GenerateUUIDWithSuffix("lineage_transfer"), Source: source.BalanceID, Destination: destination.BalanceID,
				Amount: tc.transfer, Precision: 100, Currency: "USD", SkipQueue: true,
			})
			require.NoError(t, err)
			entry, err := ds.GetOutboxByTransactionID(ctx, transfer.TransactionID)
			require.NoError(t, err)
			require.NotNil(t, entry)
			faulty := &lineageRetryFailureDatasource{
				IDataSource: ds, receiveRef: receiveReference(transfer.Reference, "provider0"),
				mappingBalanceID: destination.BalanceID, mappingProvider: "provider0", failMapping: tc.failMapping,
			}
			b.datasource = faulty
			defer func() { b.datasource = ds }()

			firstErr := b.ProcessLineageFromOutbox(ctx, *entry)
			require.ErrorContains(t, firstErr, "injected")
			require.True(t, faulty.failed.Load())
			require.NoError(t, ds.MarkOutboxFailed(ctx, entry.ID, firstErr.Error()))
			released, err := ds.TransactionExistsByRef(ctx, releaseReference(transfer.Reference, "provider0"))
			require.NoError(t, err)
			require.True(t, released, "the release must commit before the injected failure")
			received, err := ds.TransactionExistsByRef(ctx, faulty.receiveRef)
			require.NoError(t, err)
			require.Equal(t, tc.failMapping, received, "mapping failure happens after receive commit")
			missingMapping, err := ds.GetLineageMappingByProvider(ctx, destination.BalanceID, "provider0")
			require.NoError(t, err)
			require.Nil(t, missingMapping)

			// Retry through the worker's real processing path. Replay once more
			// after completion to ensure neither side can be applied twice.
			require.NoError(t, b.ProcessLineageFromOutbox(ctx, *entry))
			require.NoError(t, ds.MarkOutboxCompleted(ctx, entry.ID))
			require.NoError(t, b.ProcessLineageFromOutbox(ctx, *entry))
			mappings, err := ds.GetLineageMappings(ctx, destination.BalanceID)
			require.NoError(t, err)
			require.Len(t, mappings, len(tc.deposits))
			aggregate, err := ds.GetBalanceByIDLite(mappings[0].AggregateBalanceID)
			require.NoError(t, err)
			main, err := ds.GetBalanceByIDLite(destination.BalanceID)
			require.NoError(t, err)
			assert.Equal(t, transfer.PreciseAmount.String(), aggregate.Balance.String())
			assert.Equal(t, main.Balance.String(), aggregate.Balance.String())

			shadows, err := ds.GetTransactionsByShadowFor(ctx, transfer.TransactionID)
			require.NoError(t, err)
			assert.Len(t, shadows, 2*len(tc.deposits), "one release and receive per provider, including repeated delivery")
			for i, expected := range tc.allocations {
				provider := fmt.Sprintf("provider%d", i)
				release, err := ds.GetTransactionByRef(ctx, releaseReference(transfer.Reference, provider))
				require.NoError(t, err)
				receive, err := ds.GetTransactionByRef(ctx, receiveReference(transfer.Reference, provider))
				require.NoError(t, err)
				assert.Equal(t, fmt.Sprint(expected), release.PreciseAmount.String())
				assert.Equal(t, release.PreciseAmount.String(), receive.PreciseAmount.String())
			}
			outbox, err := ds.GetOutboxByTransactionID(ctx, transfer.TransactionID)
			require.NoError(t, err)
			assert.Equal(t, model.OutboxStatusCompleted, outbox.Status)
		})
	}
}

func TestLineageDebitPreparationFailuresRemainRetryable(t *testing.T) {
	ctx := context.Background()
	source := &model.Balance{BalanceID: "source", TrackFundLineage: true}
	destination := &model.Balance{BalanceID: "destination", TrackFundLineage: true, IdentityID: "identity"}
	txn := &model.Transaction{Reference: "debit", PreciseAmount: big.NewInt(100)}
	t.Run("pending credit lookup", func(t *testing.T) {
		ds := new(mocks.MockDataSource)
		ds.On("GetLineageMappings", mock.Anything, source.BalanceID).Return([]model.LineageMapping{}, nil)
		ds.On("HasPendingCreditOutbox", mock.Anything, source.BalanceID).Return(false, assert.AnError)
		b := &Blnk{datasource: ds}
		require.ErrorIs(t, b.processLineageDebit(ctx, txn, source, destination), assert.AnError)
		ds.AssertExpectations(t)
	})
	t.Run("destination preparation", func(t *testing.T) {
		ds := new(mocks.MockDataSource)
		ds.On("GetLineageMappings", mock.Anything, source.BalanceID).Return([]model.LineageMapping{{Provider: "provider"}}, nil)
		ds.On("GetLineageMappings", mock.Anything, destination.BalanceID).Return([]model.LineageMapping(nil), nil)
		ds.On("GetIdentityByID", destination.IdentityID).Return((*model.Identity)(nil), assert.AnError)
		b := &Blnk{datasource: ds}
		require.ErrorIs(t, b.processLineageDebit(ctx, txn, source, destination), assert.AnError)
		ds.AssertExpectations(t)
	})
	t.Run("destination read", func(t *testing.T) {
		ds := new(mocks.MockDataSource)
		ds.On("GetTransaction", mock.Anything, "transaction").Return(txn, nil)
		ds.On("GetBalanceByIDLite", destination.BalanceID).Return((*model.Balance)(nil), assert.AnError)
		b := &Blnk{datasource: ds}
		err := b.ProcessLineageFromOutbox(ctx, model.LineageOutbox{TransactionID: "transaction", DestinationBalanceID: destination.BalanceID})
		require.ErrorIs(t, err, assert.AnError)
		ds.AssertExpectations(t)
	})
}

func TestPriorLineageReleasesRejectInvalidProgress(t *testing.T) {
	for _, tc := range []struct {
		name   string
		amount *big.Int
		status string
		want   string
	}{
		{name: "missing amount", status: StatusApplied, want: "invalid amount"},
		{name: "negative amount", amount: big.NewInt(-1), status: StatusApplied, want: "invalid amount"},
		{name: "excess released", amount: big.NewInt(101), status: StatusApplied, want: "releases exceed debit amount"},
		{name: "rejected release", amount: big.NewInt(100), status: StatusRejected, want: "has not been applied"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ds := new(mocks.MockDataSource)
			ds.On("TransactionExistsByRef", mock.Anything, "debit_release_provider").Return(true, nil)
			ds.On("GetTransactionByRef", mock.Anything, "debit_release_provider").Return(model.Transaction{
				Source: "aggregate", Destination: "shadow", Currency: "USD", PreciseAmount: tc.amount, Status: tc.status,
				MetaData: map[string]interface{}{"_shadow_for": "parent", "_provider": "provider", "_lineage_type": "release", "_main_balance": "main"},
			}, nil)
			b := &Blnk{datasource: ds}
			_, _, err := b.priorLineageReleases(context.Background(), &model.Transaction{TransactionID: "parent", Reference: "debit", Currency: "USD", PreciseAmount: big.NewInt(100)},
				[]model.LineageMapping{{BalanceID: "main", Provider: "provider", AggregateBalanceID: "aggregate", ShadowBalanceID: "shadow"}})
			require.ErrorContains(t, err, tc.want)
			ds.AssertExpectations(t)
		})
	}
}

func TestLineageAllocationsRetryWhenReleaseChanged(t *testing.T) {
	ds := new(mocks.MockDataSource)
	ds.On("TransactionExistsByRef", mock.Anything, "debit_release_provider").Return(true, nil)
	ds.On("GetTransactionByRef", mock.Anything, "debit_release_provider").Return(model.Transaction{PreciseAmount: big.NewInt(60), Status: StatusApplied}, nil)
	b := &Blnk{datasource: ds}
	err := b.processAllocations(context.Background(), &model.Transaction{Reference: "debit"},
		[]Allocation{{BalanceID: "shadow", Amount: big.NewInt(40)}},
		[]model.LineageMapping{{Provider: "provider", ShadowBalanceID: "shadow"}}, nil, nil, nil)
	require.ErrorContains(t, err, "retry lineage debit")
	ds.AssertExpectations(t)
}
