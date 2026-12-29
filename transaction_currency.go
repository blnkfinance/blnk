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
	"strings"

	"github.com/blnkfinance/blnk/model"
)

// peekBalanceForUnitsCheck returns the balance an identifier names without
// creating anything, for the currency and precision check that runs before
// @indicators are resolved. getOrCreateBalanceByIndicator inserts a missing indicator
// balance, so checking only after it runs would leave a new indicator balance
// behind a rejected request.
//
// An @indicator is looked up by (indicator, transaction currency). When none
// exists yet, the post would create one in the transaction currency, so a
// stand-in with that currency is returned. A nil result means the balance
// could not be read; the normal path then reports it as it always has.
func (l *Blnk) peekBalanceForUnitsCheck(identifier, currency string) *model.Balance {
	if identifier == "" {
		return nil
	}
	if strings.HasPrefix(identifier, "@") {
		balance, err := l.datasource.GetBalanceByIndicator(identifier, currency)
		if err != nil {
			return &model.Balance{BalanceID: identifier, Indicator: identifier, Currency: currency}
		}
		return balance
	}
	balance, err := l.datasource.GetBalanceByIDLite(identifier)
	if err != nil {
		return nil
	}
	return balance
}

// checkTransactionUnitsBeforeResolving rejects a currency or precision mismatch
// before the source or destination @indicator is resolved, so a rejected request
// creates no balance.
func (l *Blnk) checkTransactionUnitsBeforeResolving(transaction *model.Transaction) error {
	if transaction.Status == StatusVoid {
		return nil
	}
	if !strings.HasPrefix(transaction.Source, "@") && !strings.HasPrefix(transaction.Destination, "@") {
		// No indicator can be created, so the check after loading is enough.
		return nil
	}
	return checkTransactionUnits(transaction,
		l.peekBalanceForUnitsCheck(transaction.Source, transaction.Currency),
		l.peekBalanceForUnitsCheck(transaction.Destination, transaction.Currency),
	)
}

// checkTransactionUnits rejects a transaction whose currency or precision
// differs from that of its source or destination balance, so money never moves
// between balances held in different units.
//
// A void is exempt. It only releases an inflight hold that was already placed
// on each balance, and moves nothing from one unit into another, so
// blocking it would leave a hold on a balance stuck.
//
// It returns an error that matches model.ErrCurrencyMismatch or
// model.ErrPrecisionMismatch.
func checkTransactionUnits(transaction *model.Transaction, source, destination *model.Balance) error {
	if transaction.Status == StatusVoid {
		return nil
	}
	if err := model.CheckCurrencyMatch(transaction.Currency, source, destination); err != nil {
		return err
	}
	return model.CheckPrecisionMatch(transaction.Precision, source, destination)
}

// unitsCheckPairs lists the (source, destination) balance identifiers a
// transaction touches. A split transaction touches one pair per distribution
// entry.
func unitsCheckPairs(transaction *model.Transaction) [][2]string {
	switch {
	case len(transaction.Sources) > 0:
		pairs := make([][2]string, 0, len(transaction.Sources))
		for _, d := range transaction.Sources {
			pairs = append(pairs, [2]string{d.Identifier, transaction.Destination})
		}
		return pairs
	case len(transaction.Destinations) > 0:
		pairs := make([][2]string, 0, len(transaction.Destinations))
		for _, d := range transaction.Destinations {
			pairs = append(pairs, [2]string{transaction.Source, d.Identifier})
		}
		return pairs
	default:
		return [][2]string{{transaction.Source, transaction.Destination}}
	}
}

// validateTransactionUnits checks every balance the given transactions name
// against the transaction's currency and precision before anything is persisted
// or queued. It lets a split or an atomic bulk request be refused as a whole
// instead of partway through.
//
// Nothing is created: a missing @indicator matches any transaction. An ID that
// cannot be read is skipped here; the normal processing path reports it as it
// always has.
func (l *Blnk) validateTransactionUnits(ctx context.Context, transactions ...*model.Transaction) error {
	_, span := tracer.Start(ctx, "ValidateTransactionUnits")
	defer span.End()

	// nil marks an ID that could not be read, so it is not looked up twice.
	balances := make(map[string]*model.Balance)
	lookup := func(identifier, currency string) *model.Balance {
		key := acceptIndicatorKey(identifier, currency)
		balance, seen := balances[key]
		if !seen {
			balance = l.peekBalanceForUnitsCheck(identifier, currency)
			balances[key] = balance
		}
		return balance
	}

	for i, transaction := range transactions {
		if transaction == nil {
			continue
		}
		for _, pair := range unitsCheckPairs(transaction) {
			if err := checkTransactionUnits(transaction, lookup(pair[0], transaction.Currency), lookup(pair[1], transaction.Currency)); err != nil {
				span.RecordError(err)
				if len(transactions) > 1 {
					return fmt.Errorf("transactions[%d]: %w", i, err)
				}
				return err
			}
		}
	}
	return nil
}
