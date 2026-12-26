package model

import (
	"context"
	"fmt"
	"math/big"
	"testing"

	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
)

// Both scales round-trip through JSON and lib/pq as the decimal integers below.
// Their nearest binary floats are respectively 28 units higher and 44 lower.
func TestLargePrecisionUsesPersistedScale(t *testing.T) {
	for _, units := range []int64{1_000_000_000_000_000_100, 1_000_000_000_000_000_300} {
		scale := float64(units)
		t.Run(fmt.Sprintf("posting/%d", units), func(t *testing.T) {
			source, destination := &Balance{}, &Balance{}
			txn := &Transaction{Amount: 1, Precision: scale, AllowOverdraft: true, OverdraftLimit: 1}
			require.NoError(t, UpdateBalances(txn, source, destination))
			require.Equal(t, big.NewInt(units), txn.PreciseAmount)
			require.Equal(t, "1", txn.AmountString)
			require.Equal(t, big.NewInt(-units), source.Balance)
			require.Equal(t, big.NewInt(units), destination.Balance)
		})
		t.Run(fmt.Sprintf("monitor/%d", units), func(t *testing.T) {
			require.Equal(t, big.NewInt(units), MonitorPreciseValue(1, scale))
		})
		t.Run(fmt.Sprintf("split/%d", units), func(t *testing.T) {
			txn := &Transaction{
				PreciseAmount: big.NewInt(units + 1), Precision: scale,
				Destinations: []Distribution{
					{Identifier: "fixed", Distribution: "1"},
					{Identifier: "remainder", Distribution: "left"},
				},
			}
			legs, err := txn.SplitTransactionPrecise(context.Background())
			require.NoError(t, err)
			require.Len(t, legs, 2)
			require.Equal(t, big.NewInt(units), legs[0].PreciseAmount)
			require.Equal(t, big.NewInt(1), legs[1].PreciseAmount)
		})
	}
}

func TestOverdraftLimitBeyondInt64PreservesExactBoundary(t *testing.T) {
	for _, scale := range []float64{100, 1e18} {
		for _, inflight := range []bool{false, true} {
			limit := decimal.NewFromFloat(1e18).Mul(decimal.NewFromFloat(scale)).BigInt()
			for _, excess := range []int64{0, 1} {
				t.Run(fmt.Sprintf("precision=%g/inflight=%t/excess=%d", scale, inflight, excess), func(t *testing.T) {
					source, destination := &Balance{}, &Balance{}
					source.InitializeBalanceFields()
					destination.InitializeBalanceFields()
					// Include booked and queued reservations in the exact limit.
					source.CreditBalance.SetInt64(100)
					source.Balance.SetInt64(100)
					source.InflightDebitBalance.SetInt64(30)
					source.InflightBalance.SetInt64(-30)
					source.QueuedDebitBalance = big.NewInt(20)
					amount := new(big.Int).Add(limit, big.NewInt(50+excess))
					txn := &Transaction{PreciseAmount: amount, Precision: scale, OverdraftLimit: 1e18, AllowOverdraft: true, Inflight: inflight}
					beforeSource, beforeDestination := source.Clone(), destination.Clone()
					err := UpdateBalances(txn, source, destination)
					if excess > 0 {
						require.ErrorIs(t, err, ErrOverdraftLimitExceeded)
						require.Equal(t, beforeSource, source, "overdraft rejection must not alter the source")
						require.Equal(t, beforeDestination, destination)
						return
					}
					require.NoError(t, err, "the exact configured limit must be available at any integer size")
					available := new(big.Int).Sub(source.Balance, source.InflightDebitBalance)
					available.Sub(available, source.QueuedDebitBalance)
					require.Equal(t, new(big.Int).Neg(limit).String(), available.String())
					if inflight {
						require.Equal(t, amount.String(), destination.InflightCreditBalance.String())
					} else {
						require.Equal(t, amount.String(), destination.CreditBalance.String())
					}
				})
			}
		}
	}
}

func TestPreciseAmountsRetainMinorUnitsBeyondSixteenDecimals(t *testing.T) {
	for _, scale := range []float64{1e18, 3e18, 1e100, 1e308} {
		for _, amount := range []int64{1, 123456789, 9007199254740993} {
			t.Run(fmt.Sprintf("precision=%g/amount=%d", scale, amount), func(t *testing.T) {
				txn := &Transaction{PreciseAmount: big.NewInt(amount), Precision: scale}
				ApplyPrecision(txn)
				stored, err := decimal.NewFromString(txn.AmountString)
				require.NoError(t, err)
				require.True(t, stored.IsPositive(), "a positive minor-unit amount cannot be persisted as zero")
				got := stored.Mul(decimal.NewFromFloat(scale)).Round(0).BigInt()
				require.Equal(t, txn.PreciseAmount.String(), got.String(), "the stored major-unit amount must recover the precise amount")
				if scale == 1e18 && amount == 1 {
					require.Equal(t, "0.000000000000000001", txn.AmountString)
				}
			})
		}
	}
}

func TestOverdraftLimitBetweenMinorUnits(t *testing.T) {
	for _, tc := range []struct {
		name    string
		limit   float64
		units   int64
		allowed bool
	}{
		{"last cent below ceiling", 1.239, 123, true},
		{"next cent exceeds ceiling", 1.239, 124, false},
		{"half cent cannot cover one cent", 0.005, 1, false},
	} {
		for _, inflight := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/inflight=%t", tc.name, inflight), func(t *testing.T) {
				source, destination := &Balance{}, &Balance{}
				source.InitializeBalanceFields()
				destination.InitializeBalanceFields()
				beforeSource, beforeDestination := source.Clone(), destination.Clone()
				txn := &Transaction{PreciseAmount: big.NewInt(tc.units), Precision: 100, AllowOverdraft: true, OverdraftLimit: tc.limit, Inflight: inflight}
				err := UpdateBalances(txn, source, destination)
				if tc.allowed {
					require.NoError(t, err)
					return
				}
				require.ErrorIs(t, err, ErrOverdraftLimitExceeded)
				require.Equal(t, beforeSource, source)
				require.Equal(t, beforeDestination, destination)
			})
		}
	}
}
