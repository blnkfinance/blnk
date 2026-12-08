package blnk

import (
	"fmt"
	"math/big"
	"math/rand"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestProportionalLineageConservesRoundingRemainder(t *testing.T) {
	for _, tc := range []struct {
		name     string
		balances []int64
		amount   int64
	}{
		{"three single units", []int64{1, 1, 1}, 2},
		{"empty last provider", []int64{1, 1, 0}, 1},
		{"small last provider", []int64{10, 10, 10, 1}, 3},
		{"all available", []int64{1, 1, 1}, 3},
		{"more than available", []int64{1, 1, 1}, 4},
		{"nothing available", []int64{0, 0}, 2},
		{"zero requested", []int64{1, 1}, 0},
		{"negative requested", []int64{1, 1}, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sources := make([]LineageSource, len(tc.balances))
			for i, amount := range tc.balances {
				sources[i] = LineageSource{BalanceID: fmt.Sprint(i), Balance: big.NewInt(amount)}
			}
			assertProportionalConservation(t, sources, big.NewInt(tc.amount))
		})
	}
}

func TestProportionalLineageConservationAcrossPrecisions(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	for sample := 0; sample < 1000; sample++ {
		sources := make([]LineageSource, 2+rng.Intn(20))
		// Include values beyond int64 to catch accidental float conversions.
		scale := new(big.Int).Lsh(big.NewInt(1), uint(sample%128))
		for i := range sources {
			sources[i] = LineageSource{BalanceID: fmt.Sprint(i), Balance: new(big.Int).Mul(big.NewInt(rng.Int63n(50)), scale)}
		}
		amount := new(big.Int).Mul(big.NewInt(rng.Int63n(50)), scale)
		assertProportionalConservation(t, sources, amount)
	}
}

func FuzzProportionalLineageConservation(f *testing.F) {
	f.Add([]byte{1, 1, 1}, uint64(2), uint8(0))
	f.Add([]byte{10, 10, 10, 1}, uint64(3), uint8(0))
	f.Add([]byte{1, 1, 0}, uint64(1), uint8(100))
	f.Fuzz(func(t *testing.T, balances []byte, requested uint64, shift uint8) {
		if len(balances) > 64 {
			balances = balances[:64]
		}
		sources := make([]LineageSource, len(balances))
		var total uint64
		for i, capacity := range balances {
			sources[i] = LineageSource{BalanceID: fmt.Sprint(i), Balance: new(big.Int).Lsh(big.NewInt(int64(capacity)), uint(shift))}
			total += uint64(capacity)
		}
		// Focus on satisfiable transfers, including zero and full exhaustion.
		amount := new(big.Int).Lsh(new(big.Int).SetUint64(requested%(total+1)), uint(shift))
		assertProportionalConservation(t, sources, amount)
	})
}

func assertProportionalConservation(t *testing.T, sources []LineageSource, amount *big.Int) {
	t.Helper()
	total := new(big.Int)
	capacities := make(map[string]string, len(sources))
	for _, source := range sources {
		total.Add(total, source.Balance)
		capacities[source.BalanceID] = source.Balance.String()
	}
	want := new(big.Int).Set(amount)
	if want.Sign() < 0 {
		want.SetInt64(0)
	}
	if want.Cmp(total) > 0 {
		want.Set(total)
	}
	before := amount.String()
	b := &Blnk{}
	allocations := b.proportionalAllocation(sources, amount)
	got := new(big.Int)
	seen := make(map[string]bool)
	for _, allocation := range allocations {
		require.False(t, seen[allocation.BalanceID], "each provider must have one release")
		seen[allocation.BalanceID] = true
		capacity, ok := new(big.Int).SetString(capacities[allocation.BalanceID], 10)
		require.True(t, ok)
		require.Positive(t, allocation.Amount.Sign())
		require.LessOrEqual(t, allocation.Amount.Cmp(capacity), 0)
		got.Add(got, allocation.Amount)
	}
	require.Equal(t, want.String(), got.String(), "sources=%v requested=%s", capacities, before)
	require.Equal(t, before, amount.String(), "caller amount must be unchanged")
	for _, source := range sources {
		require.Equal(t, capacities[source.BalanceID], source.Balance.String())
	}
	require.Equal(t, allocations, b.proportionalAllocation(sources, amount), "allocation must be deterministic")
}

func TestLineageSequentialAllocationPreservesSingleUnitRemainder(t *testing.T) {
	// Both funded providers can cover 2^80 units. One additional unit
	// must come from the other provider, despite the empty one in between.
	capacity := new(big.Int).Lsh(big.NewInt(1), 80)
	for _, tc := range []struct{ strategy, first, second string }{
		{AllocationFIFO, "oldest", "newest"},
		{AllocationLIFO, "newest", "oldest"},
	} {
		t.Run(tc.strategy, func(t *testing.T) {
			sources := []LineageSource{
				{BalanceID: "newest", Balance: new(big.Int).Set(capacity), CreatedAt: time.Unix(3, 0)},
				{BalanceID: "oldest", Balance: new(big.Int).Set(capacity), CreatedAt: time.Unix(1, 0)},
				{BalanceID: "empty", Balance: new(big.Int), CreatedAt: time.Unix(2, 0)},
			}
			requested := new(big.Int).Add(capacity, big.NewInt(1))
			got := (&Blnk{}).calculateAllocation(sources, requested, tc.strategy)
			require.Equal(t, []Allocation{
				{BalanceID: tc.first, Amount: capacity},
				{BalanceID: tc.second, Amount: big.NewInt(1)},
			}, got)
		})
	}
}

func TestLineageProportionalAllocationRedistributesAcrossProviders(t *testing.T) {
	// With four equal providers and three units requested, every share
	// rounds down to zero. No single provider can absorb all three units.
	sources := []LineageSource{
		{BalanceID: "a", Balance: big.NewInt(1)},
		{BalanceID: "b", Balance: big.NewInt(1)},
		{BalanceID: "c", Balance: big.NewInt(1)},
		{BalanceID: "d", Balance: big.NewInt(1)},
	}
	got := (&Blnk{}).calculateAllocation(sources, big.NewInt(3), AllocationProp)
	require.Equal(t, []Allocation{
		{BalanceID: "b", Amount: big.NewInt(1)},
		{BalanceID: "c", Amount: big.NewInt(1)},
		{BalanceID: "d", Amount: big.NewInt(1)},
	}, got)
}
