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
	"strings"
)

// ErrCurrencyMismatch is returned when a transaction's currency differs from
// the currency of its source or destination balance. Callers match it with
// errors.Is.
var ErrCurrencyMismatch = errors.New("currency mismatch")

// CurrencyMismatchError says which balance a transaction's currency does not
// match. It matches ErrCurrencyMismatch under errors.Is.
type CurrencyMismatchError struct {
	TransactionCurrency string
	Role                string // PreviewRoleSource or PreviewRoleDestination
	BalanceID           string
	BalanceCurrency     string
}

func (e *CurrencyMismatchError) Error() string {
	return fmt.Sprintf(
		"currency mismatch: transaction is %s but %s balance %s is %s",
		e.TransactionCurrency, e.Role, e.BalanceID, e.BalanceCurrency,
	)
}

// Is reports whether target is ErrCurrencyMismatch.
func (e *CurrencyMismatchError) Is(target error) bool {
	return target == ErrCurrencyMismatch
}

// CurrenciesMatch reports whether two currency codes name the same currency.
// Codes are compared without regard to case, so "usd" matches "USD".
func CurrenciesMatch(a, b string) bool {
	return a != "" && strings.EqualFold(a, b)
}

// CheckCurrencyMatch returns a *CurrencyMismatchError when the transaction's
// currency differs from the source or destination balance currency. The
// source is checked first. Nil balances are skipped.
func CheckCurrencyMatch(transactionCurrency string, source, destination *Balance) error {
	if source != nil && !CurrenciesMatch(transactionCurrency, source.Currency) {
		return &CurrencyMismatchError{
			TransactionCurrency: transactionCurrency,
			Role:                PreviewRoleSource,
			BalanceID:           source.BalanceID,
			BalanceCurrency:     source.Currency,
		}
	}
	if destination != nil && !CurrenciesMatch(transactionCurrency, destination.Currency) {
		return &CurrencyMismatchError{
			TransactionCurrency: transactionCurrency,
			Role:                PreviewRoleDestination,
			BalanceID:           destination.BalanceID,
			BalanceCurrency:     destination.Currency,
		}
	}
	return nil
}
