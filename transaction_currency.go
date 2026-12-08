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

// checkTransactionCurrency rejects a transaction whose currency differs from
// the currency of its source or destination balance, so money never moves
// between balances held in different currencies.
//
// A void is exempt. It only releases an inflight hold that was already placed
// on each balance, and moves nothing from one currency into another, so
// blocking it would leave a hold on a balance stuck.
//
// It returns an error that matches model.ErrCurrencyMismatch.
func checkTransactionCurrency(transaction *model.Transaction, source, destination *model.Balance) error {
	if transaction.Status == StatusVoid {
		return nil
	}
	return model.CheckCurrencyMatch(transaction.Currency, source, destination)
}

// currencyCheckPairs lists the (source, destination) balance identifiers a
// transaction touches. A split transaction touches one pair per distribution
// entry.
func currencyCheckPairs(transaction *model.Transaction) [][2]string {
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

// validateTransactionCurrencies checks every balance the given transactions
// name against the transaction currency before anything is persisted or
// queued. It lets a split or an atomic bulk request be refused as a whole
// instead of partway through.
//
// Only balances addressed by ID are looked up. An @indicator resolves per
// currency, so it is always found or created in the transaction's currency.
// An ID that cannot be read is skipped here; the normal processing path
// reports it as it always has.
func (l *Blnk) validateTransactionCurrencies(ctx context.Context, transactions ...*model.Transaction) error {
	_, span := tracer.Start(ctx, "ValidateTransactionCurrencies")
	defer span.End()

	// nil marks an ID that could not be read, so it is not looked up twice.
	balances := make(map[string]*model.Balance)
	lookup := func(identifier string) *model.Balance {
		if identifier == "" || strings.HasPrefix(identifier, "@") {
			return nil
		}
		if balance, seen := balances[identifier]; seen {
			return balance
		}
		balance, err := l.datasource.GetBalanceByIDLite(identifier)
		if err != nil {
			balance = nil
		}
		balances[identifier] = balance
		return balance
	}

	for i, transaction := range transactions {
		if transaction == nil {
			continue
		}
		for _, pair := range currencyCheckPairs(transaction) {
			if err := checkTransactionCurrency(transaction, lookup(pair[0]), lookup(pair[1])); err != nil {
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
