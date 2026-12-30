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
	"encoding/json"
	"fmt"
	"math/big"

	"github.com/blnkfinance/blnk/model"
	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// PrepareLineageOutbox creates a LineageOutbox entry for atomic insertion with the transaction.
// This ensures lineage processing intent is captured in the same database transaction,
// guaranteeing no lineage work is lost even if subsequent async operations fail.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - txn *model.Transaction: The transaction being processed.
// - sourceBalance *model.Balance: The source balance (may be nil).
// - destinationBalance *model.Balance: The destination balance (may be nil).
//
// Returns:
// - *model.LineageOutbox: The outbox entry to insert, or nil if no lineage processing needed.

func (l *Blnk) PrepareLineageOutbox(ctx context.Context, txn *model.Transaction, sourceBalance, destinationBalance *model.Balance) *model.LineageOutbox {
	_, span := tracer.Start(ctx, "PrepareLineageOutbox")
	defer span.End()

	provider := l.getLineageProvider(txn)

	// Determine what type of lineage processing is needed
	needsCredit := provider != "" && destinationBalance != nil && destinationBalance.TrackFundLineage
	needsDebit := sourceBalance != nil && sourceBalance.TrackFundLineage

	refundCandidate := txn.Status == StatusApplied && !txn.Inflight && sourceBalance != nil && !needsDebit &&
		destinationBalance != nil && destinationBalance.TrackFundLineage && lineageRefundCandidate(txn)

	if !needsCredit && !needsDebit && !refundCandidate {
		span.AddEvent("No lineage processing needed")
		return nil
	}

	lineageType := "both"
	if needsCredit && !needsDebit {
		lineageType = "credit"
	} else if needsDebit && !needsCredit {
		lineageType = "debit"
	}

	if refundCandidate {
		lineageType = model.LineageTypeRefundCredit
	}

	// Build the payload with transaction data needed for processing
	payload := LineageOutboxPayload{
		Amount:        txn.Amount,
		PreciseAmount: txn.PreciseAmount.String(),
		Currency:      txn.Currency,
		Precision:     txn.Precision,
		Reference:     txn.Reference,
		SkipQueue:     true,
		Inflight:      txn.Inflight,
	}
	if needsDebit {
		payload.RequestedAllocation = metaJSON(txn.MetaData, LineageFundAllocation)
	}
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		logrus.Errorf("failed to marshal lineage outbox payload: %v", err)
		span.RecordError(err)
		return nil
	}

	var srcID, dstID string
	if sourceBalance != nil {
		srcID = sourceBalance.BalanceID
	}
	if destinationBalance != nil {
		dstID = destinationBalance.BalanceID
	}

	outbox := &model.LineageOutbox{
		TransactionID:        txn.TransactionID,
		SourceBalanceID:      srcID,
		DestinationBalanceID: dstID,
		Provider:             provider,
		LineageType:          lineageType,
		Payload:              payloadBytes,
		MaxAttempts:          5,
		Inflight:             txn.Inflight, // explicit column, don't rely on JSON payload
	}

	span.AddEvent("Lineage outbox entry prepared", trace.WithAttributes(
		attribute.String("transaction_id", txn.TransactionID),
		attribute.String("lineage_type", lineageType),
		attribute.String("provider", provider),
	))

	return outbox
}

// ProcessLineageFromOutbox processes a lineage outbox entry.
// This is called by the outbox worker to perform deferred lineage processing.
//
// Parameters:
// - ctx context.Context: The context for the operation.
// - entry model.LineageOutbox: The outbox entry to process.
//
// Returns:
// - error: An error if processing fails.
func (l *Blnk) ProcessLineageFromOutbox(ctx context.Context, entry model.LineageOutbox) error {
	ctx, span := tracer.Start(ctx, "ProcessLineageFromOutbox")
	defer span.End()

	span.SetAttributes(
		attribute.String("outbox.id", fmt.Sprintf("%d", entry.ID)),
		attribute.String("outbox.transaction_id", entry.TransactionID),
		attribute.String("outbox.lineage_type", entry.LineageType),
	)

	// Handle shadow commit/void operations
	switch entry.LineageType {
	case model.LineageTypeShadowCommit, model.LineageTypeShadowVoid:
		// Extract parent transaction ID from payload
		var payload shadowWorkPayload
		if err := json.Unmarshal(entry.Payload, &payload); err != nil {
			return fmt.Errorf("failed to unmarshal shadow work payload: %w", err)
		}
		// Entries queued before partial commits were handled carry neither
		// per-shadow amounts nor an amount and commit the shadows in full.
		var commitAmount *big.Int
		if payload.Amount != "" {
			var ok bool
			if commitAmount, ok = new(big.Int).SetString(payload.Amount, 10); !ok {
				return fmt.Errorf("invalid amount %q in shadow work payload", payload.Amount)
			}
		}
		var commitAmounts map[string]*big.Int
		if len(payload.Amounts) > 0 {
			commitAmounts = make(map[string]*big.Int, len(payload.Amounts))
			for id, value := range payload.Amounts {
				shadowAmount, ok := new(big.Int).SetString(value, 10)
				if !ok {
					return fmt.Errorf("invalid amount %q for shadow %s in shadow work payload", value, id)
				}
				commitAmounts[id] = shadowAmount
			}
		}
		parentTxnID := payload.ParentTransactionID
		if parentTxnID == "" {
			return fmt.Errorf("parent_transaction_id missing in shadow work payload")
		}
		if err := l.initialLineageReady(ctx, parentTxnID); err != nil {
			return err
		}

		if entry.LineageType == model.LineageTypeShadowCommit {
			span.AddEvent("Processing shadow commit from outbox", trace.WithAttributes(
				attribute.String("parent.transaction_id", parentTxnID),
			))
			if commitAmounts != nil {
				if _, err := l.runShadowCommit(ctx, parentTxnID, payload.CommitID, commitAmount, commitAmounts); err != nil {
					return fmt.Errorf("failed to commit shadow transactions: %w", err)
				}
			} else if _, err := l.commitShadowTransactions(ctx, parentTxnID, payload.CommitID, commitAmount); err != nil {
				return fmt.Errorf("failed to commit shadow transactions: %w", err)
			}
			span.AddEvent("Shadow commit completed from outbox")
		} else {
			span.AddEvent("Processing shadow void from outbox", trace.WithAttributes(
				attribute.String("parent.transaction_id", parentTxnID),
			))
			if err := l.voidShadowTransactions(ctx, parentTxnID); err != nil {
				return fmt.Errorf("failed to void shadow transactions: %w", err)
			}
			span.AddEvent("Shadow void completed from outbox")
		}
		return nil
	}

	// Handle regular lineage processing (credit, debit, both)
	if entry.Inflight && initialShadowKind(entry.LineageType) {
		// Allocation and publication of its immutable manifest share the
		// settlement lock. A completion retry must never allocate new funds
		// that arrived after the original manifest was durably recorded.
		locker, err := l.lockShadowSettlement(ctx, entry.TransactionID)
		if err != nil {
			return err
		}
		defer l.releaseSingleLock(ctx, locker)
		current, err := l.datasource.GetOutboxByTransactionID(ctx, entry.TransactionID)
		if err != nil {
			return err
		}
		if current != nil {
			entry.Payload = current.Payload
			var payload LineageOutboxPayload
			if err := json.Unmarshal(current.Payload, &payload); err != nil {
				return err
			}
			if payload.ShadowHolds != nil {
				_, err := l.loadInitialShadowHolds(ctx, entry.TransactionID, *payload.ShadowHolds)
				return err
			}
			if current.Status == model.OutboxStatusCompleted {
				// Old completed work has no pre-write plan. Reconstruct its
				// existing holds instead of allocating funds deposited later.
				_, err := l.settlementShadows(ctx, entry.TransactionID)
				return err
			}
		}
	}
	// Fetch the transaction
	txn, err := l.GetTransaction(ctx, entry.TransactionID)
	if err != nil {
		return fmt.Errorf("failed to get transaction: %w", err)
	}

	if txn == nil {
		return fmt.Errorf("lineage transaction %s is missing", entry.TransactionID)
	}
	txn.Inflight = entry.Inflight

	// Fetch balances
	var sourceBalance, destinationBalance *model.Balance
	if entry.SourceBalanceID != "" {
		sourceBalance, err = l.datasource.GetBalanceByIDLite(entry.SourceBalanceID)
		if err != nil {
			return fmt.Errorf("failed to get source balance %s for lineage processing: %w", entry.SourceBalanceID, err)
		}
	}
	if entry.DestinationBalanceID != "" {
		destinationBalance, err = l.datasource.GetBalanceByIDLite(entry.DestinationBalanceID)
		if err != nil {
			return fmt.Errorf("failed to get destination balance %s for lineage processing: %w", entry.DestinationBalanceID, err)
		}
	}

	if entry.LineageType == model.LineageTypeRefundCredit {
		handled, err := l.processRefundLineage(ctx, txn, sourceBalance, destinationBalance)
		if err != nil || handled {
			return err
		}
	}

	if entry.Inflight && initialShadowKind(entry.LineageType) {
		if err := l.processInitialLineage(ctx, entry, txn, sourceBalance, destinationBalance); err != nil {
			return err
		}
	} else if err := l.processLineage(ctx, txn, sourceBalance, destinationBalance); err != nil {
		return err
	}
	if err := l.saveInitialShadowHolds(ctx, entry, txn, sourceBalance, destinationBalance); err != nil {
		return fmt.Errorf("failed to persist initial shadow holds: %w", err)
	}

	span.AddEvent("Lineage processing completed from outbox")
	return nil
}
