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
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCurrenciesMatch(t *testing.T) {
	tests := []struct {
		name string
		a, b string
		want bool
	}{
		{"same", "USD", "USD", true},
		{"case is ignored", "usd", "USD", true},
		{"different", "USD", "NGN", false},
		{"empty transaction currency", "", "USD", false},
		{"empty balance currency", "USD", "", false},
		{"both empty", "", "", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, CurrenciesMatch(tt.a, tt.b))
		})
	}
}

func TestCheckCurrencyMatch(t *testing.T) {
	usd := &Balance{BalanceID: "bln_usd", Currency: "USD"}
	ngn := &Balance{BalanceID: "bln_ngn", Currency: "NGN"}

	t.Run("both match", func(t *testing.T) {
		assert.NoError(t, CheckCurrencyMatch("USD", usd, &Balance{BalanceID: "bln_usd2", Currency: "USD"}))
	})

	t.Run("source mismatch", func(t *testing.T) {
		err := CheckCurrencyMatch("USD", ngn, usd)
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrCurrencyMismatch)

		var mismatch *CurrencyMismatchError
		require.True(t, errors.As(err, &mismatch))
		assert.Equal(t, PreviewRoleSource, mismatch.Role)
		assert.Equal(t, "bln_ngn", mismatch.BalanceID)
		assert.Equal(t, "NGN", mismatch.BalanceCurrency)
		assert.Equal(t, "USD", mismatch.TransactionCurrency)
		assert.Equal(t, "currency mismatch: transaction is USD but source balance bln_ngn is NGN", err.Error())
	})

	t.Run("destination mismatch", func(t *testing.T) {
		err := CheckCurrencyMatch("USD", usd, ngn)
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrCurrencyMismatch)

		var mismatch *CurrencyMismatchError
		require.True(t, errors.As(err, &mismatch))
		assert.Equal(t, PreviewRoleDestination, mismatch.Role)
		assert.Equal(t, "bln_ngn", mismatch.BalanceID)
	})

	t.Run("source is reported first when both mismatch", func(t *testing.T) {
		err := CheckCurrencyMatch("EUR", usd, ngn)
		var mismatch *CurrencyMismatchError
		require.True(t, errors.As(err, &mismatch))
		assert.Equal(t, PreviewRoleSource, mismatch.Role)
	})

	t.Run("nil balances are skipped", func(t *testing.T) {
		assert.NoError(t, CheckCurrencyMatch("USD", nil, nil))
		assert.NoError(t, CheckCurrencyMatch("USD", usd, nil))
	})

	t.Run("still matches when wrapped", func(t *testing.T) {
		err := fmt.Errorf("failed to apply: %w", CheckCurrencyMatch("USD", usd, ngn))
		assert.ErrorIs(t, err, ErrCurrencyMismatch)
	})

	t.Run("a different error does not match", func(t *testing.T) {
		assert.False(t, errors.Is(errors.New("currency mismatch"), ErrCurrencyMismatch))
	})
}
