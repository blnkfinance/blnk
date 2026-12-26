/*
Copyright 2024 Blnk Finance Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package blnk

import (
	"context"
	"fmt"
	"testing"

	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

func TestSkipQueueSplitFailureAppliesNothing(t *testing.T) {
	for _, splitKind := range []string{"destinations", "sources"} {
		for _, failure := range []string{"missing balance", "duplicate reference"} {
			t.Run(fmt.Sprintf("%s/%s", splitKind, failure), func(t *testing.T) {
				b, ds, source, destinations := fundedSplitRegression(t)
				ctx := context.Background()
				parent := &model.Transaction{
					Amount: 100, Precision: 100, Currency: "USD", AllowOverdraft: true, SkipQueue: true,
					Reference: model.GenerateUUIDWithSuffix("skip_split_fail"),
				}
				if splitKind == "destinations" {
					parent.Source = source.BalanceID
					parent.Destinations = []model.Distribution{
						{Identifier: destinations[0].BalanceID, Distribution: "50"},
						{Identifier: destinations[1].BalanceID, Distribution: "50"},
					}
				} else {
					parent.Destination = destinations[2].BalanceID
					parent.Sources = []model.Distribution{
						{Identifier: source.BalanceID, Distribution: "50"},
						{Identifier: destinations[0].BalanceID, Distribution: "50"},
					}
				}

				if failure == "missing balance" {
					if splitKind == "destinations" {
						parent.Destinations[1].Identifier = "bln_missing_skip_split_destination"
					} else {
						parent.Sources[1].Identifier = "bln_missing_skip_split_source"
					}
				} else {
					occupied := parent.Reference + "-2"
					_, err := b.QueueTransaction(ctx, &model.Transaction{
						Source: destinations[2].BalanceID, Destination: destinations[1].BalanceID,
						Amount: 1, Precision: 100, Currency: "USD", AllowOverdraft: true,
						SkipQueue: true, Reference: occupied,
					})
					require.NoError(t, err)
				}

				_, err := b.QueueTransaction(ctx, parent)
				require.Error(t, err)
				if failure == "duplicate reference" {
					require.True(t, IsDuplicateReferenceError(err), "the duplicate reference must remain identifiable")
				}

				children, err := ds.GetTransactionsByParent(ctx, parent.TransactionID, 100, 0)
				require.NoError(t, err)
				require.Empty(t, children, "a failed skip_queue split must persist no legs")

				firstRef := parent.Reference + "-1"
				exists, err := ds.TransactionExistsByRef(ctx, firstRef)
				require.NoError(t, err)
				require.False(t, exists, "the first leg reference must stay reusable")

				after, err := ds.GetBalanceByIDLite(source.BalanceID)
				require.NoError(t, err)
				require.Equal(t, "100000", after.Balance.String(), "no money may move when a skip_queue split fails")
			})
		}
	}
}

func TestSkipQueueSplitSuccessStillAppliesEveryLeg(t *testing.T) {
	b, ds, source, destinations := fundedSplitRegression(t)
	parent := &model.Transaction{
		Source: source.BalanceID, Amount: 100, Precision: 100, Currency: "USD",
		Reference: model.GenerateUUIDWithSuffix("skip_split_ok"), SkipQueue: true,
		Destinations: []model.Distribution{
			{Identifier: destinations[0].BalanceID, Distribution: "40"},
			{Identifier: destinations[1].BalanceID, Distribution: "60"},
		},
	}
	recorded, err := b.QueueTransaction(context.Background(), parent)
	require.NoError(t, err)
	require.Equal(t, StatusApplied, recorded.Status)

	sourceAfter, destinationsAfter := splitRegressionBalances(t, ds, source, destinations)
	require.Equal(t, "10000", sourceAfter.DebitBalance.String())
	require.Equal(t, "4000", destinationsAfter[0].CreditBalance.String())
	require.Equal(t, "6000", destinationsAfter[1].CreditBalance.String())
}

func TestSkipQueueSingleTransactionUnchanged(t *testing.T) {
	b, ds := newCoreTestBlnk(t)
	feeder, source := newBalancePair(t, ds)
	recordAppliedTxn(t, b, feeder.BalanceID, source.BalanceID, 50)
	_, dest := newBalancePair(t, ds)

	txn := &model.Transaction{
		Source: source.BalanceID, Destination: dest.BalanceID, Amount: 25, Precision: 100,
		Currency: "USD", Reference: model.GenerateUUIDWithSuffix("skip_single"), SkipQueue: true,
	}
	recorded, err := b.QueueTransaction(context.Background(), txn)
	require.NoError(t, err)
	require.Equal(t, StatusApplied, recorded.Status)
	require.Equal(t, "2500", balanceOf(t, ds, dest.BalanceID))
}

func TestFailedSplitDoesNotLeaveNewIndicatorBalance(t *testing.T) {
	for _, skipQueue := range []bool{true, false} {
		t.Run(fmt.Sprintf("skip_queue=%t", skipQueue), func(t *testing.T) {
			b, ds, source, _ := fundedSplitRegression(t)
			if !skipQueue {
				isolateSplitAcceptanceQueue(t, b)
			}
			indicator := "@" + model.GenerateUUIDWithSuffix("split_orphan")
			parent := &model.Transaction{
				Source: source.BalanceID, Amount: 100, Precision: 100, Currency: "USD",
				Reference: model.GenerateUUIDWithSuffix("split_indicator_fail"), SkipQueue: skipQueue,
				Destinations: []model.Distribution{
					{Identifier: indicator, Distribution: "50"},
					{Identifier: "bln_missing_after_indicator", Distribution: "50"},
				},
			}
			_, err := b.QueueTransaction(context.Background(), parent)
			require.Error(t, err)

			_, err = ds.GetBalanceByIndicator(indicator, "USD")
			require.Error(t, err, "a failed split must not leave a newly created @indicator balance")

			children, err := ds.GetTransactionsByParent(context.Background(), parent.TransactionID, 100, 0)
			require.NoError(t, err)
			require.Empty(t, children)

			after, err := ds.GetBalanceByIDLite(source.BalanceID)
			require.NoError(t, err)
			require.Equal(t, "100000", after.Balance.String())
		})
	}
}

func TestSuccessfulSplitStillCreatesIndicatorBalance(t *testing.T) {
	for _, skipQueue := range []bool{true, false} {
		t.Run(fmt.Sprintf("skip_queue=%t", skipQueue), func(t *testing.T) {
			b, ds, source, destinations := fundedSplitRegression(t)
			if !skipQueue {
				isolateSplitAcceptanceQueue(t, b)
			}
			indicator := "@" + model.GenerateUUIDWithSuffix("split_ok_ind")
			parent := &model.Transaction{
				Source: source.BalanceID, Amount: 100, Precision: 100, Currency: "USD",
				Reference: model.GenerateUUIDWithSuffix("split_indicator_ok"), SkipQueue: skipQueue,
				Destinations: []model.Distribution{
					{Identifier: destinations[0].BalanceID, Distribution: "40"},
					{Identifier: indicator, Distribution: "60"},
				},
			}
			_, err := b.QueueTransaction(context.Background(), parent)
			require.NoError(t, err)
			created, err := ds.GetBalanceByIndicator(indicator, "USD")
			require.NoError(t, err)
			require.NotEmpty(t, created.BalanceID)
			if skipQueue {
				require.Equal(t, "6000", created.Balance.String())
			}
		})
	}
}

func TestSplitLateFailureRollsBackIndicator(t *testing.T) {
	for _, mode := range []string{"insufficient funds", "inflight shortfall", "duplicate queued reference"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			b, ds, source, destinations := fundedSplitRegression(t)
			indicator := "@" + model.GenerateUUIDWithSuffix("rollback")
			transfer := &model.Transaction{
				Source: source.BalanceID, Amount: 1100, Precision: 100, Currency: "USD",
				Reference: model.GenerateUUIDWithSuffix("late_failure"), SkipQueue: true,
				Inflight: mode == "inflight shortfall",
				Destinations: []model.Distribution{
					{Identifier: indicator, Distribution: "50%"},
					{Identifier: destinations[0].BalanceID, Distribution: "50%"},
				},
			}
			if mode == "duplicate queued reference" {
				transfer.SkipQueue = false
				isolateSplitAcceptanceQueue(t, b)
				_, err := b.QueueTransaction(ctx, &model.Transaction{
					Reference: transfer.Reference + "_2", Amount: 1, Currency: "USD", Precision: 100,
					Source: destinations[1].BalanceID, Destination: destinations[2].BalanceID,
					AllowOverdraft: true, SkipQueue: true,
				})
				require.NoError(t, err)
			}
			_, err := b.QueueTransaction(ctx, transfer)
			require.Error(t, err)
			if !transfer.SkipQueue {
				require.True(t, IsDuplicateReferenceError(err))
			} else {
				require.ErrorContains(t, err, "insufficient")
			}
			_, err = ds.GetBalanceByIndicator(indicator, transfer.Currency)
			require.True(t, isBalanceIndicatorNotFound(err, indicator))
			_, cached := b.acceptBalances.get(indicator, transfer.Currency)
			require.False(t, cached)
			children, err := ds.GetTransactionsByParent(ctx, transfer.TransactionID, 10, 0)
			require.NoError(t, err)
			require.Empty(t, children)
			after, err := ds.GetBalanceByID(source.BalanceID, nil, true)
			require.NoError(t, err)
			require.Equal(t, "100000", after.Balance.String())
			require.Zero(t, after.InflightDebitBalance.Sign())
			require.Zero(t, after.QueuedDebitBalance.Sign())
		})
	}
}

func TestSkipQueueSplitMissingZeroLeg(t *testing.T) {
	b, ds, source, destinations := fundedSplitRegression(t)
	_, err := b.QueueTransaction(context.Background(), &model.Transaction{
		Source: source.BalanceID, Amount: 1, Precision: 1, Currency: "USD",
		Reference: model.GenerateUUIDWithSuffix("zero_missing"), SkipQueue: true,
		Destinations: []model.Distribution{
			{Identifier: destinations[0].BalanceID, Distribution: "100%"},
			{Identifier: "bln_missing_zero_leg", Distribution: "0%"},
		},
	})
	require.ErrorContains(t, err, "bln_missing_zero_leg")
	require.Equal(t, "100000", balanceOf(t, ds, source.BalanceID))
}

func TestSplitRejectsBalanceAlias(t *testing.T) {
	for _, skip := range []bool{true, false} {
		t.Run(fmt.Sprint(skip), func(t *testing.T) {
			b, ds := newCoreTestBlnk(t)
			if !skip {
				isolateSplitAcceptanceQueue(t, b)
			}
			ctx := context.Background()
			source, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: GeneralLedgerID, Indicator: "@" + model.GenerateUUIDWithSuffix("alias")})
			require.NoError(t, err)
			_, dest := newBalancePair(t, ds)
			txn := &model.Transaction{
				Source: source.BalanceID, Amount: 100, Currency: "USD", Precision: 100, SkipQueue: skip, AllowOverdraft: true,
				Reference: model.GenerateUUIDWithSuffix("alias"),
				Destinations: []model.Distribution{
					{Identifier: dest.BalanceID, Distribution: "50%"},
					{Identifier: source.Indicator, Distribution: "50%"},
				},
			}
			_, err = b.QueueTransaction(ctx, txn)
			require.Error(t, err)
			children, err := ds.GetTransactionsByParent(ctx, txn.TransactionID, 10, 0)
			require.NoError(t, err)
			require.Empty(t, children)
		})
	}
}

// Insert the same indicator after the split chose an ID but before its
// transaction starts. The first write must roll back and resolve the winner.
type splitIndicatorWinner struct {
	*database.Datasource
	winner model.Balance
}

func (d *splitIndicatorWinner) RecordSplitWithIndicators(ctx context.Context, legs []*model.Transaction, balances []*model.Balance, outboxes []*model.LineageOutbox, indicators []*model.Balance) ([]*model.Transaction, error) {
	if d.winner.BalanceID == "" {
		var err error
		d.winner, err = d.CreateBalance(model.Balance{Indicator: indicators[0].Indicator, Currency: "USD", LedgerID: GeneralLedgerID})
		if err != nil {
			return nil, err
		}
	}
	return d.Datasource.RecordSplitWithIndicators(ctx, legs, balances, outboxes, indicators)
}

func TestSplitReresolvesConcurrentIndicator(t *testing.T) {
	for _, skip := range []bool{true, false} {
		t.Run(fmt.Sprint(skip), func(t *testing.T) {
			b, ds := newCoreTestBlnk(t)
			wrapper := &splitIndicatorWinner{Datasource: ds.(*database.Datasource)}
			b.datasource = wrapper
			if !skip {
				isolateSplitAcceptanceQueue(t, b)
			}
			ctx := context.Background()
			source, _ := newBalancePair(t, ds)
			first := "@" + model.GenerateUUIDWithSuffix("race_a")
			second := "@" + model.GenerateUUIDWithSuffix("race_b")
			txn := &model.Transaction{
				Source: source.BalanceID, Amount: 100, Currency: "USD", Precision: 100, SkipQueue: skip, AllowOverdraft: true,
				Reference: model.GenerateUUIDWithSuffix("split_race"),
				Destinations: []model.Distribution{
					{Identifier: first, Distribution: "50%"},
					{Identifier: second, Distribution: "50%"},
				},
			}
			_, err := b.QueueTransaction(ctx, txn)
			require.NoError(t, err)
			children, err := ds.GetTransactionsByParent(ctx, txn.TransactionID, 10, 0)
			require.NoError(t, err)
			require.Len(t, children, 2)
			other, err := ds.GetBalanceByIndicator(second, "USD")
			require.NoError(t, err)
			require.NotEmpty(t, wrapper.winner.BalanceID)
			require.ElementsMatch(t, []string{wrapper.winner.BalanceID, other.BalanceID}, []string{children[0].Destination, children[1].Destination})
			for _, child := range children {
				require.Equal(t, child.HashTxn(), child.Hash)
				if !skip {
					err = NewQueuedTransactionRecoveryProcessor(b).processStuckTransaction(ctx, child)
					require.NoError(t, err)
				}
			}
			require.Equal(t, "-10000", balanceOf(t, ds, source.BalanceID))
			require.Equal(t, "5000", balanceOf(t, ds, wrapper.winner.BalanceID))
			require.Equal(t, "5000", balanceOf(t, ds, other.BalanceID))
		})
	}
}

func TestSplitCannotSettleAHold(t *testing.T) {
	for _, status := range []string{StatusCommit, StatusVoid} {
		t.Run(status, func(t *testing.T) {
			b := &Blnk{}
			_, _, err := b.prepareSplitLegs(context.Background(), []*model.Transaction{
				{Status: status, ParentTransaction: "txn_split"},
			}, true)
			require.ErrorContains(t, err, "a split cannot commit or void a hold")
		})
	}
}
