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

package model

import (
	"math/big"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCheckAmountPrecision(t *testing.T) {
	cases := []struct {
		name              string
		amount, precision float64
		exact             bool
	}{
		{"whole amount, precision omitted", 10, 0, true},
		{"fraction, precision omitted", 10.50, 0, false},
		{"fraction at precision 1", 10.50, 1, false},
		{"cents", 10.50, 100, true},
		{"finer than cents", 10.125, 100, false},
		{"three-decimal currency", 10.125, 1000, true},
		{"binary-float product is not whole", 0.29, 100, true},
		{"one satoshi", 0.00000001, 1e8, true},
		{"below one satoshi", 0.000000001, 1e8, false},
		{"one wei", 1e-18, 1e18, true},
		{"large with cents", 9999999999999.99, 100, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := CheckAmountPrecision(tc.amount, tc.precision)
			if tc.exact {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, ErrInexactAmount)
		})
	}

	// A precise amount is already in minor units; amount is only its display.
	require.NoError(t, (&Transaction{PreciseAmount: big.NewInt(1), Amount: 1.0 / 3, Precision: 3}).ValidateAmountPrecision())
}

func TestUpdateBalancesSetsPrecisionOnlyWhenApplied(t *testing.T) {
	source, destination := &Balance{}, &Balance{}
	txn := &Transaction{Amount: 10, Precision: 100}

	require.Error(t, UpdateBalances(txn, source, destination), "no funds")
	assert.Zero(t, source.Precision)
	assert.Zero(t, destination.Precision)

	txn.AllowOverdraft = true
	require.NoError(t, UpdateBalances(txn, source, destination))
	assert.Equal(t, 100.0, source.Precision)
	assert.Equal(t, 100.0, destination.Precision)

	err := CheckPrecisionMatch(1000, &Balance{}, destination)
	require.ErrorIs(t, err, ErrPrecisionMismatch)
	assert.ErrorContains(t, err, "transaction is 1000 but destination balance")
	require.ErrorIs(t, CheckPrecisionMatch(0, source, nil), ErrPrecisionMismatch, "omitted means 1")
	require.NoError(t, CheckPrecisionMatch(100, source, destination))
}
