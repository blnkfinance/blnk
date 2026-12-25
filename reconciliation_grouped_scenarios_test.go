package blnk

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/model"
)

// These tests run the grouped strategies against real Postgres rows; the other
// grouped tests use mocks. Each group fits at most one transaction, so the
// expected matches do not depend on processing order.

// groupedReconBlnk gives a test its own page size, because grouped pages are
// cached by page size and not by test. It returns a prefix for the test's ids.
func groupedReconBlnk(t *testing.T, pageSize int) (*Blnk, database.IDataSource, string) {
	t.Helper()
	if previous := config.ConfigStore.Load(); previous != nil {
		t.Cleanup(func() { config.ConfigStore.Store(previous) })
	}
	b, ds := newCoreTestBlnk(t)
	cfg, err := config.Fetch()
	require.NoError(t, err)
	cfg.Transaction.BatchSize = pageSize
	config.ConfigStore.Store(cfg)
	return b, ds, model.GenerateUUIDWithSuffix("recon")
}

// matchLines writes matches as sorted "external=internal amount" lines.
func matchLines(matches []model.Match) []string {
	lines := []string{}
	for _, m := range matches {
		lines = append(lines, fmt.Sprintf("%s=%s %.2f", m.ExternalTransactionID, m.InternalTransactionID, m.Amount))
	}
	sort.Strings(lines)
	return lines
}

// Several bank rows settle one ledger transaction.
func TestReconScenario_ManyToOneHandWorkedGroups(t *testing.T) {
	// Pages of 4 rows: the 11 rows of the upload need three pages. Rows are
	// ordered by reference and no group crosses a page boundary.
	b, ds, run := groupedReconBlnk(t, 4)
	upload, other := run+"-upload", run+"-other"
	id := func(name string) string { return run + "-" + name }
	bank := func(upload, name, reference, currency string, amount float64) {
		t.Helper()
		require.NoError(t, ds.RecordExternalTransaction(context.Background(), &model.ExternalTransaction{
			ID: id(name), Reference: reference, Currency: currency, Amount: amount, Date: time.Now(), Source: "bank",
		}, upload))
	}

	// INV-1: three part payments, 40.00 + 35.50 + 24.50 = 100.00.
	bank(upload, "1a", "INV-1", "USD", 40)
	bank(upload, "1b", "INV-1", "USD", 35.5)
	bank(upload, "1c", "INV-1", "USD", 24.5)
	// INV-2: one euro payment of 55.00.
	bank(upload, "2a", "INV-2", "EUR", 55)
	// INV-3: a payment of 100.00 and a credit of 20.00, 80.00 in all.
	bank(upload, "3a", "INV-3", "USD", 100)
	bank(upload, "3b", "INV-3", "USD", -20)
	// INV-4: two part payments, 30.00 + 29.99 = 59.99, one cent short of 60.00.
	bank(upload, "4a", "INV-4", "USD", 30)
	bank(upload, "4b", "INV-4", "USD", 29.99)
	// INV-5: a single full payment on the third page.
	bank(upload, "5a", "INV-5", "USD", 12.5)
	// INV-7: two part payments, 10.10 + 20.20 = 30.30, whose float64 sum is not 30.30.
	bank(upload, "7a", "INV-7", "USD", 10.1)
	bank(upload, "7b", "INV-7", "USD", 20.2)
	// A different upload holds the payment of 75.00.
	bank(other, "6a", "INV-6", "USD", 75)

	ledger := func(name string, amount float64) *model.Transaction {
		return &model.Transaction{TransactionID: id(name), Amount: amount, Currency: "USD"}
	}
	rules := []model.MatchingRule{{Criteria: []model.MatchingCriteria{
		{Field: "amount", Operator: "equals"}, {Field: "currency", Operator: "equals"},
	}}}
	matches, unmatched := b.createReconciler("many_to_one", upload, "reference", rules)(context.Background(), []*model.Transaction{
		ledger("paid-in-parts", 100), ledger("wrong-currency", 55), ledger("net-of-credit", 80),
		ledger("one-cent-short", 60), ledger("last-page", 12.5), ledger("other-upload", 75), ledger("decimal-sum", 30.3),
	})

	require.Equal(t, []string{
		id("1a") + "=" + id("paid-in-parts") + " 40.00",
		id("1b") + "=" + id("paid-in-parts") + " 35.50",
		id("1c") + "=" + id("paid-in-parts") + " 24.50",
		id("3a") + "=" + id("net-of-credit") + " 100.00",
		id("3b") + "=" + id("net-of-credit") + " -20.00",
		id("5a") + "=" + id("last-page") + " 12.50",
		id("7a") + "=" + id("decimal-sum") + " 10.10",
		id("7b") + "=" + id("decimal-sum") + " 20.20",
	}, matchLines(matches))
	require.ElementsMatch(t, []string{id("wrong-currency"), id("one-cent-short"), id("other-upload")}, unmatched)
}

// One bank row settles every leg of a split recorded by the engine.
func TestReconScenario_OneToManyHandWorkedSplit(t *testing.T) {
	// The internal groups come from the whole transactions table, so the page
	// has to be larger than the table. The description keeps other rows out.
	b, ds, run := groupedReconBlnk(t, 1_000_000+int(time.Now().UnixNano()%1_000_000))

	// 300.75 split as 100.25 + left, which is 200.50.
	source, first := newBalancePair(t, ds)
	_, second := newBalancePair(t, ds)
	split, err := b.QueueTransaction(context.Background(), &model.Transaction{
		Reference: run, Description: run, Currency: "USD", Precision: 100, Amount: 300.75, AllowOverdraft: true, SkipQueue: true,
		Source: source.BalanceID,
		Destinations: []model.Distribution{
			{Identifier: first.BalanceID, Distribution: "100.25"}, {Identifier: second.BalanceID, Distribution: "left"},
		},
	})
	require.NoError(t, err)

	rules := []model.MatchingRule{{Criteria: []model.MatchingCriteria{
		{Field: "amount", Operator: "equals"}, {Field: "currency", Operator: "equals"}, {Field: "description", Operator: "equals"},
	}}}
	bank := func(name string, amount float64) *model.Transaction {
		return &model.Transaction{TransactionID: run + "-" + name, Amount: amount, Currency: "USD", Description: run}
	}
	matches, unmatched := b.createReconciler("one_to_many", "", "parent_transaction", rules)(context.Background(), []*model.Transaction{
		bank("exact", 300.75), bank("one-cent-over", 300.76), bank("first-leg-only", 100.25),
	})

	want := []string{
		run + "-exact=" + split.Destinations[0].TransactionID + " 100.25",
		run + "-exact=" + split.Destinations[1].TransactionID + " 200.50",
	}
	sort.Strings(want)
	require.Equal(t, want, matchLines(matches))
	require.ElementsMatch(t, []string{run + "-one-cent-over", run + "-first-leg-only"}, unmatched)
}
