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
	"errors"
	"sync"
	"testing"

	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/internal/apierror"
	redlock "github.com/blnkfinance/blnk/internal/lock"
	"github.com/blnkfinance/blnk/model"
	"github.com/brianvoe/gofakeit/v6"
	"github.com/stretchr/testify/require"
)

func postingLeg(source, destination string, amount float64) *model.Transaction {
	leg := &model.Transaction{
		TransactionID: model.GenerateUUIDWithSuffix("txn"), Reference: "ref_" + gofakeit.UUID(),
		Source: source, Destination: destination, Amount: amount, Precision: 100, Currency: "USD",
		SkipQueue: true, Status: StatusApplied,
	}
	model.ApplyPrecision(leg)
	return leg
}

func requireBalance(t *testing.T, ds database.IDataSource, id, want string) {
	t.Helper()
	balance, err := ds.GetBalanceByIDLite(id)
	require.NoError(t, err)
	require.Equal(t, want, balance.Balance.String())
}

func TestApplyPostingFailureWritesNothing(t *testing.T) {
	for _, tc := range []struct {
		name string
		last func(source, indicator string, legs []*model.Transaction) *model.Transaction
		want string
	}{
		{"insufficient funds", func(source, indicator string, _ []*model.Transaction) *model.Transaction {
			return postingLeg(source, indicator, 1000)
		}, "insufficient funds"},
		{"missing balance", func(source, _ string, _ []*model.Transaction) *model.Transaction {
			return postingLeg(source, "bln_missing", 1)
		}, "not found"},
		{"reference repeated in the posting", func(source, indicator string, legs []*model.Transaction) *model.Transaction {
			leg := postingLeg(source, indicator, 1)
			leg.Reference = legs[0].Reference
			return leg
		}, "already been used"},
		{"transfer to itself", func(source, _ string, _ []*model.Transaction) *model.Transaction {
			return postingLeg(source, source, 1)
		}, "Optimistic locking failure"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, ds := newCoreTestBlnk(t)
			feeder, source := newBalancePair(t, ds)
			recordAppliedTxn(t, b, feeder.BalanceID, source.BalanceID, 100)
			indicator := "@" + gofakeit.UUID()
			legs := []*model.Transaction{postingLeg(source.BalanceID, indicator, 60)}
			legs = append(legs, tc.last(source.BalanceID, indicator, legs))

			_, err := b.applyPosting(context.Background(), posting{legs: legs})
			require.ErrorContains(t, err, tc.want)
			leg, ok := failedLeg(err)
			require.True(t, ok)
			require.Equal(t, 1, leg)
			require.Equal(t, indicator, legs[0].Destination, "a failed posting must leave its legs as they came")

			requireBalance(t, ds, source.BalanceID, "10000")
			_, err = ds.GetBalanceByIndicator(indicator, "USD")
			require.Error(t, err, "a failed posting must not leave its new balance behind")
			used, err := ds.TransactionExistsByRef(context.Background(), legs[0].Reference)
			require.NoError(t, err)
			require.False(t, used, "the caller must be able to retry with the same references")
		})
	}
}

// Later legs see earlier ones, new balances included, and a leg that rounds to
// zero is dropped without failing the rest.
func TestApplyPostingAppliesLegsInOrder(t *testing.T) {
	b, ds := newCoreTestBlnk(t)
	feeder, source := newBalancePair(t, ds)
	recordAppliedTxn(t, b, feeder.BalanceID, source.BalanceID, 100)
	middle, end := "@"+gofakeit.UUID(), "@"+gofakeit.UUID()

	recorded, err := b.applyPosting(context.Background(), posting{legs: []*model.Transaction{
		postingLeg(source.BalanceID, middle, 100), postingLeg(middle, end, 0), postingLeg(middle, end, 70),
	}})
	require.NoError(t, err)
	require.Len(t, recorded, 3)
	requireBalance(t, ds, source.BalanceID, "0")
	for indicator, want := range map[string]string{middle: "3000", end: "7000"} {
		balance, err := ds.GetBalanceByIndicator(indicator, "USD")
		require.NoError(t, err)
		require.Equal(t, want, balance.Balance.String())
	}
	dropped, err := ds.TransactionExistsByRef(context.Background(), recorded[1].Reference)
	require.NoError(t, err)
	require.False(t, dropped)
}

func TestApplyPostingRefusesQueuedZeroLeg(t *testing.T) {
	b, ds := newCoreTestBlnk(t)
	source, destination := newBalancePair(t, ds)
	_, err := b.applyPosting(context.Background(), posting{queued: true, legs: []*model.Transaction{postingLeg(source.BalanceID, destination.BalanceID, 0)}})
	require.ErrorIs(t, err, ErrZeroAmount)
}

// Postings that race to create the same balances, named in opposite orders,
// must all apply to one balance per indicator.
func TestApplyPostingConcurrentIndicatorCreation(t *testing.T) {
	b, ds := newCoreTestBlnk(t)
	first, second := "@"+gofakeit.UUID(), "@"+gofakeit.UUID()
	const workers = 12
	errs := make([]error, workers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range workers {
		source, destination := newBalancePair(t, ds)
		legs := []*model.Transaction{postingLeg(source.BalanceID, first, 1), postingLeg(destination.BalanceID, second, 1)}
		if i%2 == 1 {
			legs[0], legs[1] = legs[1], legs[0]
		}
		for _, leg := range legs {
			leg.AllowOverdraft = true
		}
		wg.Go(func() {
			<-start
			// The lock on a balance that just appeared may be held.
			for {
				if _, errs[i] = b.applyPosting(context.Background(), posting{legs: legs}); !errors.Is(errs[i], redlock.ErrLockHeld) {
					return
				}
			}
		})
	}
	close(start)
	wg.Wait()
	for _, err := range errs {
		require.NoError(t, err)
	}
	for _, indicator := range []string{first, second} {
		balance, err := ds.GetBalanceByIndicator(indicator, "USD")
		require.NoError(t, err)
		require.Equal(t, "1200", balance.Balance.String())
	}
}

func TestApplyPostingMissingBalanceKeepsItsErrorCode(t *testing.T) {
	b, ds := newCoreTestBlnk(t)
	source, _ := newBalancePair(t, ds)
	_, err := b.applyPosting(context.Background(), posting{legs: []*model.Transaction{postingLeg(source.BalanceID, "bln_missing", 1)}})
	var apiErr apierror.APIError
	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, apierror.ErrBalNotFound, apiErr.Code)
}

func TestAtomicBulkAppliesTogetherOrNotAtAll(t *testing.T) {
	b, ds := newCoreTestBlnk(t)
	feeder, source := newBalancePair(t, ds)
	recordAppliedTxn(t, b, feeder.BalanceID, source.BalanceID, 100)
	destination := "@" + gofakeit.UUID()
	run := func(last float64) (*model.BulkTransactionResult, []*model.Transaction, error) {
		items := []*model.Transaction{postingLeg(source.BalanceID, destination, 60), postingLeg(source.BalanceID, destination, last)}
		result, err := b.CreateBulkTransactions(context.Background(), &model.BulkTransactionRequest{Transactions: items, Atomic: true, SkipQueue: true})
		return result, items, err
	}

	_, items, err := run(60)
	require.ErrorContains(t, err, "transactions[1]")
	requireBalance(t, ds, source.BalanceID, "10000")
	for _, item := range items {
		used, err := ds.TransactionExistsByRef(context.Background(), item.Reference)
		require.NoError(t, err)
		require.False(t, used, "a failed atomic batch must leave no applied or refund rows")
	}

	_, _, err = run(40)
	require.NoError(t, err)
	requireBalance(t, ds, source.BalanceID, "0")
}

func TestAtomicBulkPrecisionMismatchSavesNothing(t *testing.T) {
	for _, tc := range []struct {
		name     string
		newDest  bool
		secondTo func(fresh, existing string) string
	}{
		{"against existing balance", false, func(_, existing string) string { return existing }},
		{"against balance established by earlier item", true, func(fresh, _ string) string { return fresh }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, ds := newCoreTestBlnk(t)
			feeder, source := newBalancePair(t, ds)
			recordAppliedTxn(t, b, feeder.BalanceID, source.BalanceID, 100)
			_, fresh := newBalancePair(t, ds)
			indicator := "@" + gofakeit.UUID()

			first := postingLeg(source.BalanceID, fresh.BalanceID, 40)
			if !tc.newDest {
				first = postingLeg(source.BalanceID, indicator, 40)
			}
			second := postingLeg(source.BalanceID, tc.secondTo(fresh.BalanceID, source.BalanceID), 10)
			second.Precision = 1000
			second.PreciseAmount = nil
			second.AmountString = ""
			if tc.newDest {
				// Leg 0 targets fresh at precision 100; leg 1 targets fresh at 1000 from a fresh source.
				_, otherSource := newBalancePair(t, ds)
				second = postingLeg(otherSource.BalanceID, fresh.BalanceID, 10)
				second.AllowOverdraft = true
				second.Precision = 1000
				second.PreciseAmount = nil
				second.AmountString = ""
			} else {
				// Existing balance already has precision 100 from feeder -> source.
				second = postingLeg(source.BalanceID, fresh.BalanceID, 10)
				second.Precision = 1000
				second.PreciseAmount = nil
				second.AmountString = ""
			}

			items := []*model.Transaction{first, second}
			_, err := b.CreateBulkTransactions(context.Background(), &model.BulkTransactionRequest{
				Transactions: items,
				Atomic:       true,
				SkipQueue:    true,
			})
			require.ErrorIs(t, err, model.ErrPrecisionMismatch)
			requireBalance(t, ds, source.BalanceID, "10000")
			requireBalance(t, ds, fresh.BalanceID, "0")
			if !tc.newDest {
				_, err = ds.GetBalanceByIndicator(indicator, "USD")
				require.Error(t, err, "a failed atomic batch must not leave a new indicator balance behind")
			}
			for _, item := range items {
				used, err := ds.TransactionExistsByRef(context.Background(), item.Reference)
				require.NoError(t, err)
				require.False(t, used, "a failed atomic batch must leave no applied or refund rows")
			}
		})
	}
}
