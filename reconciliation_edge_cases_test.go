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
	"math/big"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/database/mocks"
	"github.com/blnkfinance/blnk/model"
)

func TestRecon_ProcessTransactions_MultiWorkerCountIsRaceFree(t *testing.T) {
	storeReconEngineConfig()
	cnf, err := config.Fetch()
	require.NoError(t, err)
	cnf.Transaction.MaxWorkers = 4
	cnf.Transaction.BatchSize = 10
	cnf.Transaction.MaxQueueSize = 50

	mockDS := new(mocks.MockDataSource)
	b := &Blnk{datasource: mockDS}

	tp := &transactionProcessor{
		reconciliation: model.Reconciliation{ReconciliationID: "recon_race", IsDryRun: true},
		reconciler: func(ctx context.Context, txns []*model.Transaction) ([]model.Match, []string) {
			return nil, nil
		},
		datasource:        mockDS,
		progressSaveCount: 1000,
		blnk:              b,
	}

	page := make([]*model.ExternalTransaction, 25)
	for i := range page {
		page[i] = &model.ExternalTransaction{ID: fmt.Sprintf("ext_%d", i), Amount: 1, Date: time.Now()}
	}
	mockDS.On("GetExternalTransactionsPaginated", mock.Anything, "upload_race", 10, int64(0)).Return(page[:10], nil).Once()
	mockDS.On("GetExternalTransactionsPaginated", mock.Anything, "upload_race", 10, int64(10)).Return(page[10:20], nil).Once()
	mockDS.On("GetExternalTransactionsPaginated", mock.Anything, "upload_race", 10, int64(20)).Return(page[20:], nil).Once()
	mockDS.On("GetExternalTransactionsPaginated", mock.Anything, "upload_race", 10, mock.Anything).Return([]*model.ExternalTransaction{}, nil)

	err = b.processTransactions(context.Background(), "upload_race", tp, "one_to_one")
	require.NoError(t, err)
}

func TestRecon_MatchesGroup_ExactDecimalSumsAtZeroTolerance(t *testing.T) {
	b := &Blnk{}
	rules := []model.MatchingRule{{Criteria: []model.MatchingCriteria{
		{Field: "amount", Operator: "equals", AllowableDrift: 0},
	}}}

	group := []*model.Transaction{
		{TransactionID: "g1", Amount: 10.10, PreciseAmount: big.NewInt(1010), Precision: 100, Currency: "USD"},
		{TransactionID: "g2", Amount: 20.20, PreciseAmount: big.NewInt(2020), Precision: 100, Currency: "USD"},
	}
	require.True(t, b.matchesGroup(&model.Transaction{Amount: 30.30, Currency: "USD"}, group, rules),
		"10.10 + 20.20 must equal 30.30 at zero tolerance")

	cents := []*model.Transaction{
		{TransactionID: "c1", Amount: 0.1, PreciseAmount: big.NewInt(10), Precision: 100, Currency: "USD"},
		{TransactionID: "c2", Amount: 0.2, PreciseAmount: big.NewInt(20), Precision: 100, Currency: "USD"},
	}
	require.True(t, b.matchesGroup(&model.Transaction{Amount: 0.3, Currency: "USD"}, cents, rules),
		"0.1 + 0.2 must equal 0.3 at zero tolerance")

	short := []*model.Transaction{
		{TransactionID: "s1", Amount: 30.00, PreciseAmount: big.NewInt(3000), Precision: 100, Currency: "USD"},
		{TransactionID: "s2", Amount: 29.99, PreciseAmount: big.NewInt(2999), Precision: 100, Currency: "USD"},
	}
	require.False(t, b.matchesGroup(&model.Transaction{Amount: 60.00, Currency: "USD"}, short, rules),
		"59.99 must not match 60.00 at zero tolerance")
}

func TestRecon_MatchesGroup_PreservesMinorUnitsAcrossPrecisions(t *testing.T) {
	b := &Blnk{}
	group := []*model.Transaction{
		{PreciseAmount: big.NewInt(100), Precision: 100, Amount: 1, Currency: "USD"},
		{PreciseAmount: big.NewInt(1), Precision: 1e18, Amount: 1e-18, Currency: "ETH"},
	}
	match := func(single *model.Transaction, operator string, drift float64) bool {
		return b.matchesGroup(single, group, []model.MatchingRule{{Criteria: []model.MatchingCriteria{
			{Field: "amount", Operator: operator, AllowableDrift: drift},
		}}})
	}
	one := &model.Transaction{Amount: 1}
	require.False(t, match(one, "equals", 0), "1 must not equal 1+1e-18 at zero tolerance")
	require.True(t, match(one, "less_than", 0))
	require.True(t, match(one, "equals", 1e-18))
	require.False(t, match(one, "equals", 9e-19))
	exact := &model.Transaction{Amount: 1, PreciseAmount: big.NewInt(1_000_000_000_000_000_001), Precision: 1e18}
	require.True(t, match(exact, "equals", 0))
	require.False(t, match(exact, "greater_than", 0))
	require.False(t, match(exact, "less_than", 0))
}

func TestRecon_MatchesEighteenDecimalAmountsAtZeroTolerance(t *testing.T) {
	b := &Blnk{}
	rules := []model.MatchingRule{{Criteria: []model.MatchingCriteria{{Field: "amount", Operator: "equals"}}}}

	for _, tc := range []struct {
		amount  float64
		precise int64
	}{
		{0.000000000000000123, 123},
		{0.000123456789012345, 123456789012345},
		{0.012345678901234567, 12345678901234567},
		{0.12345678901234568, 123456789012345680},
	} {
		external := &model.Transaction{Amount: tc.amount, Currency: "ETH"}
		internal := &model.Transaction{Amount: tc.amount, PreciseAmount: big.NewInt(tc.precise), Precision: 1e18, Currency: "ETH"}
		require.True(t, b.matchesRules(external, *internal, rules), "single %v", tc.amount)
		require.True(t, b.matchesGroup(external, []*model.Transaction{internal}, rules), "group %v", tc.amount)

		internal.PreciseAmount = big.NewInt(tc.precise + 1000)
		require.False(t, b.matchesRules(external, *internal, rules), "different %v", tc.amount)
	}
}

func TestReconScenario_GroupedPageKeepsSplitGroupTogether(t *testing.T) {
	b, ds, run := groupedReconBlnk(t, 4)
	upload := run + "-upload"
	id := func(name string) string { return run + "-" + name }
	bank := func(name, reference string, amount float64) {
		t.Helper()
		require.NoError(t, ds.RecordExternalTransaction(context.Background(), &model.ExternalTransaction{
			ID: id(name), Reference: reference, Currency: "USD", Amount: amount, Date: time.Now(), Source: "bank",
		}, upload))
	}

	// Ordered by reference: A,A,A,B,B. With row pagination and page size 4,
	// group B would be split across the page boundary.
	bank("a1", "A-"+run, 10)
	bank("a2", "A-"+run, 10)
	bank("a3", "A-"+run, 10)
	bank("b1", "B-"+run, 20)
	bank("b2", "B-"+run, 20)

	rules := []model.MatchingRule{{Criteria: []model.MatchingCriteria{
		{Field: "amount", Operator: "equals"}, {Field: "currency", Operator: "equals"},
	}}}
	matches, unmatched := b.createReconciler("many_to_one", upload, "reference", rules)(context.Background(), []*model.Transaction{
		{TransactionID: id("sum-a"), Amount: 30, Currency: "USD"},
		{TransactionID: id("sum-b"), Amount: 40, Currency: "USD"},
	})
	require.Empty(t, unmatched)
	require.Len(t, matches, 5)
}

func TestReconScenario_OneToManyPageKeepsInternalGroupTogether(t *testing.T) {
	// Unique page size so Redis grouped-page cache cannot serve another run's rows.
	b, ds, run := groupedReconBlnk(t, 6+int(time.Now().UnixNano()%1000))
	ctx := context.Background()
	src, dst := newBalancePair(t, ds)

	insert := func(n int, parent string, amount float64, precise int64) {
		t.Helper()
		_, err := ds.RecordTransaction(ctx, &model.Transaction{
			TransactionID:     fmt.Sprintf("%s-int-%d", run, n),
			ParentTransaction: parent,
			Source:            src.BalanceID,
			Destination:       dst.BalanceID,
			Reference:         fmt.Sprintf("%s-ref-%d", run, n),
			Description:       run,
			Amount:            amount,
			AmountString:      fmt.Sprintf("%.2f", amount),
			PreciseAmount:     big.NewInt(precise),
			Precision:         100,
			Currency:          "USD",
			Status:            StatusApplied,
			CreatedAt:         time.Now().UTC(),
			MetaData:          map[string]interface{}{},
			Hash:              fmt.Sprintf("%s-hash-%d", run, n),
		})
		require.NoError(t, err)
	}

	// Group by parent_transaction. Three rows of parent A, then two of parent B.
	parentA, parentB := run+"-parent-a", run+"-parent-b"
	insert(1, parentA, 10, 1000)
	insert(2, parentA, 10, 1000)
	insert(3, parentA, 10, 1000)
	insert(4, parentB, 20, 2000)
	insert(5, parentB, 20, 2000)

	rules := []model.MatchingRule{{Criteria: []model.MatchingCriteria{
		{Field: "amount", Operator: "equals"}, {Field: "currency", Operator: "equals"}, {Field: "description", Operator: "equals"},
	}}}
	matches, unmatched := b.createReconciler("one_to_many", "", "parent_transaction", rules)(ctx, []*model.Transaction{
		{TransactionID: run + "-bank-a", Amount: 30, Currency: "USD", Description: run},
		{TransactionID: run + "-bank-b", Amount: 40, Currency: "USD", Description: run},
	})
	require.Empty(t, unmatched)
	require.Len(t, matches, 5)
}
