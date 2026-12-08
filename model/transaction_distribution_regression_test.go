package model

import (
	"context"
	"fmt"
	"math/big"
	"math/rand"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCalculateDistributionsPrecise_RecipientAllocations(t *testing.T) {
	tests := []struct {
		name   string
		total  string
		dists  []Distribution
		amount map[string]string
	}{
		{
			name: "repeated fixed recipient accumulates without changing another recipient", total: "10000",
			dists:  []Distribution{{Identifier: "a", Distribution: "10"}, {Identifier: "a", Distribution: "20"}, {Identifier: "b", Distribution: "70"}},
			amount: map[string]string{"a": "3000", "b": "7000"},
		},
		{
			name: "repeated percentage recipient accumulates", total: "10000",
			dists:  []Distribution{{Identifier: "a", Distribution: "10%"}, {Identifier: "a", Distribution: "20%"}, {Identifier: "b", Distribution: "70%"}},
			amount: map[string]string{"a": "3000", "b": "7000"},
		},
		{
			name: "fixed and percentage for the same recipient accumulate", total: "10000",
			dists:  []Distribution{{Identifier: "a", Distribution: "10"}, {Identifier: "a", Distribution: "20%"}, {Identifier: "b", Distribution: "70%"}},
			amount: map[string]string{"a": "3000", "b": "7000"},
		},
		{
			name: "fractional entries combine before rounding", total: "2",
			dists:  []Distribution{{Identifier: "a", Distribution: "25%"}, {Identifier: "a", Distribution: "25%"}, {Identifier: "b", Distribution: "left"}},
			amount: map[string]string{"a": "1", "b": "1"},
		},
		{
			name: "all fractional shares use largest remainder", total: "2",
			dists:  []Distribution{{Identifier: "a", Distribution: "33%"}, {Identifier: "b", Distribution: "33%"}, {Identifier: "c", Distribution: "34%"}},
			amount: map[string]string{"a": "1", "b": "0", "c": "1"},
		},
		{
			name: "largest remainder keeps every share within one unit", total: "10",
			dists:  []Distribution{{Identifier: "a", Distribution: "14%"}, {Identifier: "b", Distribution: "14%"}, {Identifier: "c", Distribution: "17%"}, {Identifier: "d", Distribution: "55%"}},
			amount: map[string]string{"a": "1", "b": "1", "c": "2", "d": "6"},
		},
		{
			name: "exact fixed share is never adjusted", total: "1001",
			dists:  []Distribution{{Identifier: "a", Distribution: "5"}, {Identifier: "b", Distribution: "50%"}, {Identifier: "c", Distribution: "left"}},
			amount: map[string]string{"a": "500", "b": "501", "c": "0"},
		},
		{
			name: "one unit respects a zero percent recipient", total: "1",
			dists:  []Distribution{{Identifier: "a", Distribution: "0%"}, {Identifier: "b", Distribution: "100%"}},
			amount: map[string]string{"a": "0", "b": "1"},
		},
		{
			name: "one unit respects a fixed zero recipient", total: "1",
			dists:  []Distribution{{Identifier: "a", Distribution: "0"}, {Identifier: "b", Distribution: "left"}},
			amount: map[string]string{"a": "0", "b": "1"},
		},
		{
			name: "equal shares use input order for the residual", total: "101",
			dists:  []Distribution{{Identifier: "z", Distribution: "50%"}, {Identifier: "a", Distribution: "50%"}},
			amount: map[string]string{"z": "51", "a": "50"},
		},
		{
			name: "fixed string retains digits beyond float precision", total: "9007199254740993",
			dists:  []Distribution{{Identifier: "a", Distribution: "90071992547409.93"}, {Identifier: "b", Distribution: "left"}},
			amount: map[string]string{"a": "9007199254740993", "b": "0"},
		},
		{
			name: "percentage string retains digits beyond float precision", total: "1000000000000000000",
			dists:  []Distribution{{Identifier: "a", Distribution: "50.0000000000000001%"}, {Identifier: "b", Distribution: "left"}},
			amount: map[string]string{"a": "500000000000000001", "b": "499999999999999999"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			total, ok := new(big.Int).SetString(tt.total, 10)
			require.True(t, ok)
			for repeat := 0; repeat < 25; repeat++ {
				got, err := CalculateDistributionsPrecise(context.Background(), total, tt.dists, 100)
				require.NoError(t, err)
				require.Len(t, got, len(tt.amount))
				sum := new(big.Int)
				for id, want := range tt.amount {
					require.Contains(t, got, id)
					assert.Equal(t, want, got[id].String(), "recipient %s", id)
					assert.GreaterOrEqual(t, got[id].Sign(), 0)
					sum.Add(sum, got[id])
				}
				assert.Equal(t, tt.total, sum.String())
				assert.Equal(t, tt.total, total.String(), "input amount must remain unchanged")
			}
		})
	}
}

func TestCalculateDistributionsPrecise_RejectsInvalidAllocations(t *testing.T) {
	tests := []struct {
		name  string
		total *big.Int
		dists []Distribution
	}{
		{"mixed fixed and percentage exceed total", big.NewInt(10000), []Distribution{{Identifier: "a", Distribution: "80"}, {Identifier: "b", Distribution: "80%"}, {Identifier: "c", Distribution: "left"}}},
		{"combined excess without left", big.NewInt(10000), []Distribution{{Identifier: "a", Distribution: "80"}, {Identifier: "b", Distribution: "80%"}}},
		{"combined excess with repeated recipient", big.NewInt(10000), []Distribution{{Identifier: "a", Distribution: "80"}, {Identifier: "a", Distribution: "80%"}}},
		{"one unit still validates over-allocation", big.NewInt(1), []Distribution{{Identifier: "a", Distribution: "101%"}}},
		{"one unit still validates negative shares", big.NewInt(1), []Distribution{{Identifier: "a", Distribution: "-1%"}, {Identifier: "b", Distribution: "left"}}},
		{"fixed share below one minor unit", big.NewInt(200), []Distribution{{Identifier: "a", Distribution: "0.005"}, {Identifier: "b", Distribution: "left"}}},
		{"fixed share with a fractional minor unit", big.NewInt(200), []Distribution{{Identifier: "a", Distribution: "1.005"}, {Identifier: "b", Distribution: "left"}}},
		{"multiple left recipients", big.NewInt(100), []Distribution{{Identifier: "a", Distribution: "left"}, {Identifier: "b", Distribution: "left"}}},
		{"no positive recipient", big.NewInt(100), []Distribution{{Identifier: "a", Distribution: "0%"}, {Identifier: "b", Distribution: "0"}}},
		{"no recipients", big.NewInt(100), nil},
		{"nil total", nil, []Distribution{{Identifier: "a", Distribution: "100%"}}},
		{"negative total", big.NewInt(-1), []Distribution{{Identifier: "a", Distribution: "100%"}}},
	}
	for _, value := range []string{"NaN", "Inf", "+Inf", "-Inf", "Infinity", "NaN%", "Inf%", "+Inf%", "-Inf%", "Infinity%"} {
		for _, total := range []int64{0, 1, 10000} {
			tests = append(tests, struct {
				name  string
				total *big.Int
				dists []Distribution
			}{fmt.Sprintf("nonfinite %s at total %d", value, total), big.NewInt(total), []Distribution{{Identifier: "a", Distribution: value}, {Identifier: "b", Distribution: "left"}}})
		}
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got map[string]*big.Int
			var err error
			require.NotPanics(t, func() {
				got, err = CalculateDistributionsPrecise(context.Background(), tt.total, tt.dists, 100)
			})
			require.Error(t, err)
			assert.Nil(t, got, "invalid requests must not return allocations")
		})
	}
}

// Replacing a recipient's percentage with two entries totaling that percentage
// must preserve attribution, including when every share is below one minor unit.
func TestCalculateDistributionsPrecise_SeededAllocationInvariants(t *testing.T) {
	rng := rand.New(rand.NewSource(20261204))
	for sample := 0; sample < 512; sample++ {
		total := big.NewInt(rng.Int63n(1000000) + 1)
		if sample%2 == 0 {
			total.SetInt64(int64(sample%7 + 1))
		}
		if sample%5 == 0 {
			total.Lsh(total, 64)
		}
		dists := make([]Distribution, 4)
		expanded := make([]Distribution, 0, 8)
		remaining := 100
		for i := range dists {
			share := remaining
			if i < len(dists)-1 {
				share = rng.Intn(remaining + 1)
			}
			remaining -= share
			id := fmt.Sprintf("recipient-%d", i)
			dists[i] = Distribution{Identifier: id, Distribution: fmt.Sprintf("%d%%", share)}
			first := rng.Intn(share + 1)
			expanded = append(expanded, Distribution{Identifier: id, Distribution: fmt.Sprintf("%d%%", first)}, Distribution{Identifier: id, Distribution: fmt.Sprintf("%d%%", share-first)})
		}
		got, err := CalculateDistributionsPrecise(context.Background(), total, dists, 100)
		require.NoError(t, err, "sample %d", sample)
		repeated, err := CalculateDistributionsPrecise(context.Background(), total, expanded, 100)
		require.NoError(t, err, "sample %d", sample)
		sum := new(big.Int)
		for _, dist := range dists {
			amount := got[dist.Identifier]
			require.NotNil(t, amount)
			require.GreaterOrEqual(t, amount.Sign(), 0, "sample %d", sample)
			assert.Equal(t, amount.String(), repeated[dist.Identifier].String(), "duplicate attribution in sample %d", sample)
			if dist.Distribution == "0%" {
				assert.Zero(t, amount.Sign(), "zero percent recipient in sample %d", sample)
			}
			sum.Add(sum, amount)
		}
		assert.Equal(t, total.String(), sum.String(), "conservation in sample %d", sample)
	}
}
