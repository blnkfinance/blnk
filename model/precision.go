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
	"math"
	"strconv"

	"github.com/shopspring/decimal"
)

// ErrPrecisionMismatch is returned when a transaction's precision differs from
// the precision its source or destination balance is held in. Applying it
// would add amounts in different minor units together.
var ErrPrecisionMismatch = errors.New("precision mismatch")

// ErrInexactAmount is returned when an amount is not a whole number of minor
// units at its precision, so recording it would round money.
var ErrInexactAmount = errors.New("amount cannot be represented exactly")

// CheckPrecisionMatch returns an error matching ErrPrecisionMismatch when the
// transaction's precision differs from the source or destination balance's. A
// nil balance, and one not posted to yet (precision 0), accepts any precision.
func CheckPrecisionMatch(precision float64, source, destination *Balance) error {
	if precision == 0 {
		precision = 1
	}
	check := func(role string, balance *Balance) error {
		if balance == nil || balance.Precision == 0 || balance.Precision == precision {
			return nil
		}
		return fmt.Errorf("%w: transaction is %s but %s balance %s is %s", ErrPrecisionMismatch,
			formatPrecision(precision), role, balance.BalanceID, formatPrecision(balance.Precision))
	}
	if err := check(PreviewRoleSource, source); err != nil {
		return err
	}
	return check(PreviewRoleDestination, destination)
}

// CheckAmountPrecision returns an error matching ErrInexactAmount when amount
// has more decimal places than precision can hold. A missing precision means 1.
func CheckAmountPrecision(amount, precision float64) error {
	if amount == math.Trunc(amount) {
		return nil
	}
	if precision == 0 {
		precision = 1
	}
	if decimal.NewFromFloat(amount).Mul(decimal.NewFromFloat(precision)).IsInteger() {
		return nil
	}
	return fmt.Errorf("%w: %s is not a whole number of minor units at precision %s", ErrInexactAmount,
		strconv.FormatFloat(amount, 'f', -1, 64), formatPrecision(precision))
}

// ValidateAmountPrecision applies CheckAmountPrecision unless the transaction
// carries a precise amount, which is already in minor units. It must run
// before ApplyPrecision, which replaces Amount with the rounded value.
func (transaction *Transaction) ValidateAmountPrecision() error {
	if transaction.PreciseAmount != nil && transaction.PreciseAmount.Sign() > 0 {
		return nil
	}
	return CheckAmountPrecision(transaction.Amount, transaction.Precision)
}

func formatPrecision(precision float64) string {
	return strconv.FormatFloat(precision, 'f', -1, 64)
}
