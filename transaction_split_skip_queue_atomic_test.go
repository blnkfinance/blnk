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
			b, ds, source, destinations := fundedSplitRegression(t)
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
			_ = destinations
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
