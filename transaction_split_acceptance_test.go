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

func TestAtomicSyncBulkCompensatesSplitLegs(t *testing.T) {
	for _, inflight := range []bool{false, true} {
		for _, failure := range []string{"later item", "second split leg"} {
			t.Run(fmt.Sprintf("inflight=%t/%s", inflight, failure), func(t *testing.T) {
				b, ds, source, destinations := fundedSplitRegression(t)
				ctx := context.Background()
				split := &model.Transaction{
					Source: source.BalanceID, Amount: 100, Precision: 100, Currency: "USD",
					Reference: model.GenerateUUIDWithSuffix("bulk_split"),
					Destinations: []model.Distribution{
						{Identifier: destinations[0].BalanceID, Distribution: "50%"},
						{Identifier: destinations[1].BalanceID, Distribution: "50%"},
					},
					MetaData: map[string]interface{}{"QUEUED_PARENT_TRANSACTION": "bulk_untrusted"},
				}
				items := []*model.Transaction{split}
				booked := 2
				if failure == "second split leg" {
					split.Destinations[1].Identifier = "bln_missing_split_destination"
					booked = 1
				} else {
					items = append(items, &model.Transaction{
						Source: source.BalanceID, Destination: destinations[2].BalanceID,
						Amount: 0, Precision: 100, Currency: "USD", Reference: model.GenerateUUIDWithSuffix("invalid"),
					})
				}
				result, err := b.CreateBulkTransactions(ctx, &model.BulkTransactionRequest{
					Atomic: true, SkipQueue: true, Inflight: inflight, Transactions: items,
				})
				require.Error(t, err)
				require.Equal(t, "failed", result.Status)
				after, err := ds.GetBalanceByIDLite(source.BalanceID)
				require.NoError(t, err)
				require.Equal(t, "100000", after.Balance.String(), "failed atomic bulk must restore every split debit")
				require.Zero(t, after.InflightDebitBalance.Sign(), "failed atomic bulk must release every split hold")
				for _, destination := range destinations {
					after, err := ds.GetBalanceByIDLite(destination.BalanceID)
					require.NoError(t, err)
					require.Zero(t, after.Balance.Sign())
					require.Zero(t, after.InflightCreditBalance.Sign())
				}
				legs, err := ds.GetTransactionsByParent(ctx, split.TransactionID, 100, 0)
				require.NoError(t, err)
				require.Len(t, legs, booked)
				for _, leg := range legs {
					require.Equal(t, result.BatchID, leg.MetaData["QUEUED_PARENT_TRANSACTION"], "split legs retain the authoritative bulk identity")
					compensation, err := ds.GetTransactionsByParent(ctx, leg.TransactionID, 100, 0)
					require.NoError(t, err)
					require.Len(t, compensation, 1)
					if inflight {
						require.Equal(t, StatusVoid, compensation[0].Status)
					} else {
						require.Equal(t, StatusApplied, compensation[0].Status)
						require.Equal(t, model.RefundReference(leg.TransactionID), compensation[0].Reference)
					}
				}
			})
		}
	}
}
