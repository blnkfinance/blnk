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
	"math/big"
	"strings"

	"github.com/blnkfinance/blnk/model"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

func (l *Blnk) processLineageCredit(ctx context.Context, txn *model.Transaction, destBalance *model.Balance, provider string) error {
	ctx, span := tracer.Start(ctx, "ProcessLineageCredit")
	defer span.End()

	if destBalance.IdentityID == "" {
		return fmt.Errorf("destination balance %s has no identity_id for lineage tracking", destBalance.BalanceID)
	}

	// Get or create the shadow and aggregate balances first (before locking)
	mapping, err := l.creditLineageMapping(ctx, destBalance, provider)
	if err != nil {
		return err
	}

	// Use MultiLocker to lock both shadow and aggregate balances
	locker, err := l.acquireLineageLocks(ctx, []string{mapping.ShadowBalanceID, mapping.AggregateBalanceID})
	if err != nil {
		span.RecordError(err)
		return err
	}
	defer l.releaseLock(ctx, locker)

	if err := l.queueShadowCreditTransaction(ctx, txn, destBalance, mapping); err != nil {
		return err
	}

	if err := l.datasource.UpsertLineageMapping(ctx, mapping); err != nil {
		span.RecordError(err)
		// Debits discover their providers through this mapping. Keep the outbox
		// retryable until it exists, even if the shadow credit already committed.
		return fmt.Errorf("failed to upsert lineage mapping: %w", err)
	}

	span.AddEvent("Lineage credit processed", trace.WithAttributes(
		attribute.String("provider", provider),
		attribute.String("shadow_balance", mapping.ShadowBalanceID),
	))
	return nil
}

func (l *Blnk) creditLineageMapping(ctx context.Context, destination *model.Balance, provider string) (model.LineageMapping, error) {
	mappings, err := l.datasource.GetLineageMappings(ctx, destination.BalanceID)
	if err != nil {
		return model.LineageMapping{}, fmt.Errorf("failed to read destination lineage mappings: %w", err)
	}
	return l.resolveDestinationMapping(ctx, destination, provider, mappings)
}

// Existing mappings own their funds even after an identity rename changes the
// generated indicators. New providers join the balance's original aggregate.
func (l *Blnk) resolveDestinationMapping(ctx context.Context, destination *model.Balance, provider string, mappings []model.LineageMapping) (model.LineageMapping, error) {
	for _, mapping := range mappings {
		if mapping.Provider == provider {
			return mapping, nil
		}
	}
	mapping := model.LineageMapping{
		BalanceID:  destination.BalanceID,
		IdentityID: destination.IdentityID,
		Provider:   provider,
	}
	var aggregateIndicator string
	if len(mappings) > 0 {
		aggregate, err := l.datasource.GetBalanceByIDLite(mappings[0].AggregateBalanceID)
		if err != nil {
			return model.LineageMapping{}, fmt.Errorf("failed to read existing lineage aggregate: %w", err)
		}
		mapping.AggregateBalanceID = aggregate.BalanceID
		aggregateIndicator = aggregate.Indicator
		// A custom aggregate without an indicator still has a stable ID.
		if aggregateIndicator == "" {
			aggregateIndicator = aggregate.BalanceID
		}
	} else {
		identity, err := l.datasource.GetIdentityByID(destination.IdentityID)
		if err != nil {
			return model.LineageMapping{}, fmt.Errorf("failed to get identity %s: %w", destination.IdentityID, err)
		}
		aggregateIndicator = fmt.Sprintf("@%s_lineage", l.getIdentityIdentifier(identity))
	}
	shadowIndicator := fmt.Sprintf("@%s_%s", provider, strings.TrimPrefix(aggregateIndicator, "@"))
	shadow, err := l.getOrCreateBalanceByIndicator(ctx, shadowIndicator, destination.Currency)
	if err != nil {
		return model.LineageMapping{}, fmt.Errorf("failed to get/create shadow balance: %w", err)
	}
	mapping.ShadowBalanceID = shadow.BalanceID
	if mapping.AggregateBalanceID == "" {
		aggregate, err := l.getOrCreateBalanceByIndicator(ctx, aggregateIndicator, destination.Currency)
		if err != nil {
			return model.LineageMapping{}, fmt.Errorf("failed to get/create aggregate balance: %w", err)
		}
		mapping.AggregateBalanceID = aggregate.BalanceID
	}
	return mapping, nil
}

// queueShadowCreditTransaction queues a shadow transaction to track credited funds from a provider.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - txn *model.Transaction: The original credit transaction.
// - destBalance *model.Balance: The destination balance.
// - mapping model.LineageMapping: The recorded provider endpoints.
//
// Returns:
// - error: An error if the shadow transaction could not be queued.
func (l *Blnk) queueShadowCreditTransaction(ctx context.Context, txn *model.Transaction, destBalance *model.Balance, mapping model.LineageMapping) error {
	shadowTxn := &model.Transaction{
		Source:        mapping.ShadowBalanceID,
		Destination:   mapping.AggregateBalanceID,
		Amount:        txn.Amount,
		PreciseAmount: new(big.Int).Set(txn.PreciseAmount),
		Currency:      destBalance.Currency,
		Precision:     txn.Precision,
		Reference:     fmt.Sprintf("%s_shadow_%s", txn.Reference, mapping.Provider),
		Description:   fmt.Sprintf("Shadow credit from %s", mapping.Provider),
		MetaData: map[string]interface{}{
			"_shadow_for":   txn.TransactionID,
			"_provider":     mapping.Provider,
			"_identity_id":  mapping.IdentityID,
			"_lineage_type": "credit",
			"_main_balance": destBalance.BalanceID,
		},
		AllowOverdraft: true,
		SkipQueue:      true,
		Inflight:       txn.Inflight,
	}

	_, err := l.QueueTransaction(ctx, shadowTxn)
	if IsDuplicateReferenceError(err) {
		prior, readErr := l.datasource.GetTransactionByRef(ctx, shadowTxn.Reference)
		if readErr != nil {
			return fmt.Errorf("failed to load prior shadow credit: %w", readErr)
		}
		wantStatus := StatusApplied
		if txn.Inflight {
			wantStatus = StatusInflight
		}
		// A prior attempt may have committed the shadow before the mapping or
		// outbox acknowledgement failed. Only that exact durable credit makes
		// the retry safe; an unrelated reference collision must remain an error.
		if prior.Source != shadowTxn.Source || prior.Destination != shadowTxn.Destination ||
			prior.Currency != shadowTxn.Currency || prior.PreciseAmount == nil ||
			prior.PreciseAmount.Cmp(shadowTxn.PreciseAmount) != 0 || prior.Status != wantStatus ||
			prior.MetaData["_shadow_for"] != txn.TransactionID || prior.MetaData["_provider"] != mapping.Provider ||
			prior.MetaData["_lineage_type"] != "credit" || prior.MetaData["_main_balance"] != destBalance.BalanceID {
			return fmt.Errorf("prior shadow credit %s does not match lineage credit", shadowTxn.Reference)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("failed to queue shadow credit transaction: %w", err)
	}

	return nil
}

// processLineageDebit processes a debit transaction for fund lineage tracking.
// It allocates funds from shadow balances based on the configured allocation strategy.
// Uses MultiLocker to lock ALL involved shadow balances (source AND destination) atomically,
// preventing both race conditions and deadlocks from nested lock acquisition.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - txn *model.Transaction: The debit transaction being processed.
// - sourceBalance *model.Balance: The source balance being debited.
// - destinationBalance *model.Balance: The destination balance receiving the funds.
//
// Returns:
// - error: An error if the debit processing fails.
