package blnk

import (
	"context"
	"fmt"
	"math/rand"
	"testing"

	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"

	"github.com/blnkfinance/blnk/model"
)

func amountRule(drift float64, extra ...model.MatchingCriteria) []model.MatchingRule {
	criteria := append([]model.MatchingCriteria{{Field: "amount", Operator: "equals", AllowableDrift: drift}}, extra...)
	return []model.MatchingRule{{Criteria: criteria}}
}

// Each bank amount meets its own ledger payment of 100.00 in Postgres, so the
// result depends on the query limits as well as on the rule.
func TestReconScenario_OneToOneReadsEveryAllowedAmount(t *testing.T) {
	b, ds := newCoreTestBlnk(t)
	source, destination := newBalancePair(t, ds)

	for _, tc := range []struct {
		name        string
		drift, bank float64
		matched     bool
	}{
		{"1.5% fee, 1.50 of 1.50 allowed", 0.015, 98.50, true},
		{"one cent more than the fee", 0.015, 98.49, false},
		{"1.50 above", 0.015, 101.50, true},
		{"1.51 above", 0.015, 101.51, false},
		{"1% below", 0.01, 99, true},
		{"100% allows a small bank amount", 1, 1, true},
		{"no drift, same amount", 0, 100, true},
		{"no drift, one cent short", 0, 99.99, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The description keeps rows of other tests out.
			run := model.GenerateUUIDWithSuffix("recon")
			payment, err := b.QueueTransaction(context.Background(), &model.Transaction{
				Reference: run, Description: run, Currency: "USD", Precision: 100, Amount: 100, AllowOverdraft: true, SkipQueue: true,
				Source: source.BalanceID, Destination: destination.BalanceID,
			})
			require.NoError(t, err)

			rules := amountRule(tc.drift, model.MatchingCriteria{Field: "description", Operator: "equals"})
			bankID := run + "-bank"
			matches, unmatched := b.createReconciler("one_to_one", "", "", rules)(context.Background(), []*model.Transaction{
				{TransactionID: bankID, Amount: tc.bank, Currency: "USD", Description: run},
			})

			if tc.matched {
				require.Equal(t, []string{fmt.Sprintf("%s=%s %.2f", bankID, payment.TransactionID, tc.bank)}, matchLines(matches))
				require.Empty(t, unmatched)
			} else {
				require.Empty(t, matches)
				require.Equal(t, []string{bankID}, unmatched)
			}
		})
	}
}

// Whatever the rule accepts has to lie inside the query limits. The limits are
// compared as decimals, the way Postgres compares them with the amount column.
func TestRecon_SearchRangeHoldsEveryAcceptedAmount(t *testing.T) {
	b := &Blnk{}
	rng := rand.New(rand.NewSource(1))
	drifts := []float64{0, 1e-9, 0.0001, 0.001, 0.01, 0.015, 0.029, 0.1, 1.0 / 3, 0.5, 0.7, 0.99, 0.999999, 1}
	accepted := map[string]int{}

	check := func(bank float64, ledger *model.Transaction, drift float64) {
		t.Helper()
		rules := amountRule(drift)
		external := &model.Transaction{Amount: bank}
		if !b.matchesRules(external, *ledger, rules) {
			return
		}
		low, high, _, _, _ := b.calculateMatchingBounds(external, rules)
		require.NotNil(t, low)
		require.NotNil(t, high)
		amount := decimal.NewFromFloat(ledger.Amount)
		require.True(t, decimal.NewFromFloat(*low).LessThanOrEqual(amount) && decimal.NewFromFloat(*high).GreaterThanOrEqual(amount),
			"drift %v: the rule accepts bank %v for ledger %v, but the search covers %v to %v", drift, bank, ledger.Amount, *low, *high)
		switch {
		case bank < 0:
			accepted["negative"]++
		case bank > 0:
			accepted["positive"]++
		default:
			accepted["zero"]++
		}
	}

	for i := 0; i < 20000; i++ {
		drift := drifts[rng.Intn(len(drifts))]
		if i%2 == 0 {
			drift = float64(rng.Intn(1_000_001)) / 1_000_000
		}
		precision := []float64{1, 100, 1000, 1e8}[rng.Intn(4)]
		minor := rng.Int63n(1_000_000_000_000) + 1
		if rng.Intn(2) == 0 {
			minor = -minor
		}
		ledger := &model.Transaction{Amount: float64(minor) / precision, Precision: precision, PreciseAmount: model.Int64ToBigInt(minor)}

		// Both edges of the rule, a point between them, and zero.
		amount := decimal.NewFromInt(minor).Div(decimal.NewFromFloat(precision))
		allowed := amount.Mul(decimal.NewFromFloat(drift))
		for _, share := range []float64{-1, 1, 2*rng.Float64() - 1} {
			check(amount.Add(allowed.Mul(decimal.NewFromFloat(share))).InexactFloat64(), ledger, drift)
		}
		check(0, ledger, drift)
	}
	require.Greater(t, accepted["positive"], 10000)
	require.Greater(t, accepted["negative"], 10000)
	require.Greater(t, accepted["zero"], 100)
}
