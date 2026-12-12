package blnk

import (
	"context"
	"fmt"
	"testing"

	"github.com/blnkfinance/blnk/internal/apierror"
	"github.com/blnkfinance/blnk/internal/hotpairs"
	"github.com/blnkfinance/blnk/model"
	"github.com/hibiken/asynq"
	"github.com/stretchr/testify/require"
)

func isolateSplitAcceptanceQueue(t *testing.T, b *Blnk) {
	t.Helper()
	b.Config().Queue.TransactionQueue = model.GenerateUUIDWithSuffix("split_acceptance")
	inspector := asynq.NewInspector(asynq.RedisClientOpt{Addr: b.Config().Redis.Dns})
	t.Cleanup(func() {
		_ = inspector.DeleteQueue(b.Config().Queue.TransactionQueue+"_1", true)
		_ = inspector.Close()
	})
}

func TestQueuedSplitAcceptanceFailureLeavesNoPartialOriginals(t *testing.T) {
	for _, atomic := range []bool{false, true} {
		for _, failure := range []string{"prepare second leg", "duplicate second reference"} {
			t.Run(fmt.Sprintf("atomic=%t/%s", atomic, failure), func(t *testing.T) {
				b, ds, source, destinations := fundedSplitRegression(t)
				isolateSplitAcceptanceQueue(t, b)
				ctx := context.Background()
				parent := &model.Transaction{
					Source: source.BalanceID, Amount: 100, Precision: 100, Currency: "USD", Atomic: atomic,
					Reference: model.GenerateUUIDWithSuffix("split_acceptance_failure"),
					Destinations: []model.Distribution{
						{Identifier: destinations[0].BalanceID, Distribution: "50%"},
						{Identifier: destinations[1].BalanceID, Distribution: "50%"},
					},
				}
				if failure == "prepare second leg" {
					parent.Destinations[1].Identifier = "bln_missing_split_destination"
				} else {
					// Reuse a real applied reference for the second leg. The earlier
					// split leg must roll back when PostgreSQL rejects this one.
					_, err := b.QueueTransaction(ctx, &model.Transaction{
						Source: destinations[2].BalanceID, Destination: destinations[1].BalanceID,
						Amount: 1, Precision: 100, Currency: "USD", AllowOverdraft: true,
						SkipQueue: true, Reference: parent.Reference + "_2",
					})
					require.NoError(t, err)
				}

				_, err := b.QueueTransaction(ctx, parent)
				require.Error(t, err)
				if failure == "duplicate second reference" {
					require.True(t, IsDuplicateReferenceError(err), "the duplicate reference must remain identifiable")
					var duplicate apierror.APIError
					require.ErrorAs(t, err, &duplicate)
					require.Equal(t, apierror.ErrTxnDuplicateReference, duplicate.Code)
				}
				children, err := ds.GetTransactionsByParent(ctx, parent.TransactionID, 100, 0)
				require.NoError(t, err)
				require.Empty(t, children, "failed acceptance must leave no queued leg for recovery to execute")
				exists, err := ds.TransactionExistsByRef(ctx, parent.Reference+"_1")
				require.NoError(t, err)
				require.False(t, exists, "the first leg's reference must be reusable after acceptance fails")
				after, err := ds.GetBalanceByID(source.BalanceID, nil, true)
				require.NoError(t, err)
				require.Equal(t, "100000", after.Balance.String())
				require.Zero(t, after.QueuedDebitBalance.Sign(), "a failed split must not reserve funds")
			})
		}
	}
}

func TestQueuedSplitAcceptancePersistsEveryLegBeforeProcessing(t *testing.T) {
	b, ds, source, destinations := fundedSplitRegression(t)
	isolateSplitAcceptanceQueue(t, b)
	b.Config().Transaction.EnableQueuedChecks = true
	b.Config().Transaction.EnableCoalescing = false
	ctx := context.Background()
	parent := &model.Transaction{
		Source: source.BalanceID, Amount: 100, Precision: 100, Currency: "USD",
		Reference: model.GenerateUUIDWithSuffix("split_accepted"),
		Destinations: []model.Distribution{
			{Identifier: destinations[0].BalanceID, Distribution: "30%"},
			{Identifier: destinations[1].BalanceID, Distribution: "70%"},
		},
	}
	_, err := b.QueueTransaction(ctx, parent)
	require.NoError(t, err)
	queued, err := ds.GetTransactionsByParent(ctx, parent.TransactionID, 100, 0)
	require.NoError(t, err)
	require.Len(t, queued, 2)
	after, err := ds.GetBalanceByID(source.BalanceID, nil, true)
	require.NoError(t, err)
	require.Equal(t, "100000", after.Balance.String(), "acceptance must not post any leg")
	require.Equal(t, "10000", after.QueuedDebitBalance.String())
	want := map[string]string{destinations[0].BalanceID: "3000", destinations[1].BalanceID: "7000"}
	for _, original := range queued {
		require.Equal(t, StatusQueued, original.Status)
		require.Equal(t, want[original.Destination], original.PreciseAmount.String())
		require.Equal(t, b.hotPairs.PairKey(original.Source, original.Destination, original.Currency), original.MetaData[hotpairs.QueuePairMetaKey], "each accepted leg retains its own queue routing metadata")
		posted, err := b.ProcessQueuedTransaction(ctx, createQueueCopy(original, original.Reference), false)
		require.NoError(t, err)
		require.Equal(t, StatusApplied, posted.Status)
		require.Equal(t, original.TransactionID, posted.ParentTransaction)
		children, err := ds.GetTransactionsByParent(ctx, original.TransactionID, 100, 0)
		require.NoError(t, err)
		require.Len(t, children, 1)
	}
	after, err = ds.GetBalanceByID(source.BalanceID, nil, true)
	require.NoError(t, err)
	require.Equal(t, "90000", after.Balance.String())
	require.Zero(t, after.QueuedDebitBalance.Sign())
	for _, destination := range destinations[:2] {
		require.Equal(t, want[destination.BalanceID], balanceOf(t, ds, destination.BalanceID))
	}
}

// A cached @indicator balance can stop existing. The split's one write then
// fails on the missing balance; every leg is resolved again from fresh reads
// and the write is tried once more, as saveQueuedTransaction does for one row.
func TestQueuedSplitAcceptanceRetriesAfterStaleCachedBalance(t *testing.T) {
	b, ds, source, destinations := fundedSplitRegression(t)
	isolateSplitAcceptanceQueue(t, b)
	// The accept-path balance cache is used only without queued checks.
	b.Config().Transaction.EnableQueuedChecks = false
	ctx := context.Background()
	indicator := "@" + model.GenerateUUIDWithSuffix("split_stale")
	stale := &model.Balance{BalanceID: model.GenerateUUIDWithSuffix("bln"), Indicator: indicator, Currency: "USD", LedgerID: GeneralLedgerID}
	b.acceptBalances.put(indicator, stale)

	parent := &model.Transaction{
		Source: source.BalanceID, Amount: 100, Precision: 100, Currency: "USD",
		Reference: model.GenerateUUIDWithSuffix("split_stale_cache"),
		Destinations: []model.Distribution{
			{Identifier: destinations[0].BalanceID, Distribution: "50%"},
			{Identifier: indicator, Distribution: "50%"},
		},
	}
	_, err := b.QueueTransaction(ctx, parent)
	require.NoError(t, err)

	created, err := ds.GetBalanceByIndicator(indicator, "USD")
	require.NoError(t, err)
	require.NotEqual(t, stale.BalanceID, created.BalanceID)
	queued, err := ds.GetTransactionsByParent(ctx, parent.TransactionID, 100, 0)
	require.NoError(t, err)
	require.Len(t, queued, 2)
	legDestinations := map[string]bool{}
	for _, leg := range queued {
		require.Equal(t, StatusQueued, leg.Status)
		legDestinations[leg.Destination] = true
	}
	require.True(t, legDestinations[destinations[0].BalanceID])
	require.True(t, legDestinations[created.BalanceID], "the @indicator leg must point at the balance that exists")
	_, cached := b.acceptBalances.get(stale.BalanceID, "")
	require.False(t, cached, "the missing balance must be forgotten")
}
