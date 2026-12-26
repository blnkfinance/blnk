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
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/internal/hotpairs"
	"github.com/blnkfinance/blnk/internal/metrics"
	"github.com/blnkfinance/blnk/model"
	"go.opentelemetry.io/otel/attribute"
	otelmetric "go.opentelemetry.io/otel/metric"
)

// recordSplit accepts queued legs or posts direct legs in a single write.
// Missing indicators first get provisional IDs. Only the transaction that
// commits the legs can publish those balances or trigger their notifications.
func (l *Blnk) recordSplit(ctx context.Context, legs []*model.Transaction, direct bool) ([]*model.Transaction, error) {
	if direct {
		_, existing, err := l.getQueuedBatchExistingReferences(ctx, legs)
		if err != nil {
			return nil, err
		}
		for _, leg := range legs {
			if _, used := existing[leg.Reference]; used {
				return nil, newDuplicateReferenceError(leg.Reference)
			}
		}
	}

	for attempt := 0; ; attempt++ {
		prepared, indicators, err := l.prepareSplitLegs(ctx, legs, direct)
		if err != nil {
			return nil, err
		}
		var saved []*model.Transaction
		if direct {
			// Use the input identifiers and enqueue pre-hooks only once,
			// even if another request creates an indicator before our write.
			if attempt == 0 && l.Hooks != nil {
				for _, leg := range legs {
					if err := l.Hooks.ExecutePreHooks(ctx, leg.TransactionID, leg); err != nil {
						return nil, err
					}
				}
			}
			saved, err = l.postSplit(ctx, prepared, indicators)
		} else {
			saved, err = l.persistSplit(ctx, prepared, nil, nil, indicators)
		}
		if err == nil {
			if !direct {
				for i, txn := range saved {
					saved[i] = createQueueCopy(txn, txn.Reference)
				}
			}
			return saved, nil
		}

		// The other writer's ID must replace ours everywhere, including
		// queue lanes and outboxes. Never retry a potentially committed write.
		stale := !direct && !l.acceptBalanceCacheDisabled() && isMissingBalanceError(err)
		if attempt > 0 || (!stale && !errors.Is(err, database.ErrSplitIndicatorConflict)) {
			return nil, fmt.Errorf("failed to persist split transactions: %w", err)
		}
		for _, leg := range prepared {
			l.acceptBalances.forget(leg.Source, leg.Destination)
		}
	}
}

func (l *Blnk) prepareSplitLegs(ctx context.Context, legs []*model.Transaction, direct bool) ([]*model.Transaction, []*model.Balance, error) {
	var indicators []*model.Balance
	resolved := make(map[string]*model.Balance)
	// All legs of a split share the parent currency.
	resolve := func(id, currency string, discard bool) (*model.Balance, error) {
		if b := resolved[id]; b != nil {
			return b, nil
		}
		if !direct && !l.acceptBalanceCacheDisabled() {
			if b, ok := l.acceptBalances.get(id, currency); ok {
				return b, nil
			}
		}
		var b *model.Balance
		var err error
		if strings.HasPrefix(id, "@") {
			b, err = l.lookupIndicator(id, currency)
			if b == nil && err == nil {
				if discard {
					// A rounded-away leg needs no new row. Leave the key
					// unresolved in case another leg does need this indicator.
					return &model.Balance{Currency: currency}, nil
				}
				b = database.NewIndicatorBalance(database.IndicatorKey{Indicator: id, Currency: currency}, GeneralLedgerID)
				indicators = append(indicators, b)
			}
		} else {
			b, err = l.datasource.GetBalanceByIDLite(id)
		}
		if err == nil {
			resolved[id] = b
		}
		return b, err
	}

	prepared := make([]*model.Transaction, 0, len(legs))
	for i, leg := range legs {
		// A split leg names the split as its parent. A settlement must
		// instead identify the specific hold that it commits or voids.
		if leg.Status == StatusCommit || leg.Status == StatusVoid {
			return nil, nil, errors.New("a split cannot commit or void a hold")
		}
		txn := leg.Clone()
		discard := direct && isZeroPreciseAmount(txn)
		source, err := resolve(txn.Source, txn.Currency, discard)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to prepare split transaction %d source: %w", i, err)
		}
		destination, err := resolve(txn.Destination, txn.Currency, discard)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to prepare split transaction %d destination: %w", i, err)
		}
		if err := checkTransactionCurrency(txn, source, destination); err != nil {
			return nil, nil, err
		}
		// Even a zero-rounded direct leg must name valid balances.
		if discard {
			continue
		}
		txn.Source, txn.Destination = source.BalanceID, destination.BalanceID
		if txn.Source == txn.Destination {
			return nil, nil, fmt.Errorf("split transaction %d has the same source and destination", i)
		}
		if direct {
			txn.Hash = txn.HashTxn()
		} else {
			setTransactionStatus(txn)
			setTransactionMetadata(txn)
			if err := hotpairs.AssignQueueLane(ctx, l.hotPairs, l.datasource, txn); err != nil {
				return nil, nil, err
			}
		}
		prepared = append(prepared, txn)
	}
	return prepared, indicators, nil
}

func (l *Blnk) persistSplit(ctx context.Context, legs []*model.Transaction, balances []*model.Balance, outboxes []*model.LineageOutbox, indicators []*model.Balance) ([]*model.Transaction, error) {
	if len(indicators) == 0 {
		return l.datasource.RecordTransactionsWithBalanceSetAndOutboxes(ctx, legs, balances, outboxes)
	}
	// Keep the public IDataSource contract compatible with custom backends.
	writer, ok := l.datasource.(interface {
		RecordSplitWithIndicators(context.Context, []*model.Transaction, []*model.Balance, []*model.LineageOutbox, []*model.Balance) ([]*model.Transaction, error)
	})
	if !ok {
		return nil, errors.New("datasource does not support atomic split indicator creation")
	}
	saved, err := writer.RecordSplitWithIndicators(ctx, legs, balances, outboxes, indicators)
	if err != nil {
		return nil, err
	}
	for _, b := range indicators {
		l.acceptBalances.put(b.Indicator, b)
		l.balanceCreatedOnAccept(b)
	}
	return saved, nil
}

// postSplit shares one locked snapshot across legs, so successive debits
// see earlier legs' effects. The bulk caller handles any outer rollback.
func (l *Blnk) postSplit(ctx context.Context, legs []*model.Transaction, indicators []*model.Balance) ([]*model.Transaction, error) {
	ctx, span := tracer.Start(ctx, "PostSplit")
	defer span.End()
	start := time.Now()
	ids := collectQueuedCoalescingBalanceIDs(legs)
	locker, err := l.acquireBalanceSetLock(ctx, ids)
	if err != nil {
		return nil, fmt.Errorf("failed to acquire lock: %w", err)
	}
	defer l.releaseLock(ctx, locker)

	byID := make(map[string]*model.Balance, len(ids))
	for _, b := range indicators {
		byID[b.BalanceID] = b
	}
	balances := make([]*model.Balance, 0, len(ids))
	for _, id := range ids {
		// Refresh each existing balance under the lock, including metadata
		// for indexing and queued reservations if configured.
		if byID[id] == nil {
			byID[id], err = l.loadPostingBalance(id)
			if err != nil {
				return nil, err
			}
		}
		balances = append(balances, byID[id])
	}

	outboxes := make([]*model.LineageOutbox, 0, len(legs))
	work := make([]queuedBatchPostCommitWork, 0, len(legs))
	for i, txn := range legs {
		source, dest, err := coalescingBalancesForTransaction(byID, txn)
		if err != nil {
			return nil, err
		}
		if err := l.processBalances(ctx, txn, source, dest); err != nil {
			return nil, fmt.Errorf("failed to record split transaction %d: %w", i, err)
		}
		item, skip := l.buildTransactionExecutionWork(ctx, txn, source, dest)
		if skip {
			return nil, fmt.Errorf("unexpected zero amount after applying split transaction %d", i)
		}
		legs[i] = item.transaction
		work = append(work, item)
		if item.outbox != nil {
			outboxes = append(outboxes, item.outbox)
		}
	}
	saved, err := l.persistSplit(ctx, legs, balances, outboxes, indicators)
	if err != nil {
		return nil, err
	}
	for _, txn := range saved {
		metrics.TransactionDuration.Record(ctx, time.Since(start).Seconds(), otelmetric.WithAttributes(attribute.String("status", txn.Status)))
		metrics.TransactionTotal.Add(ctx, 1, otelmetric.WithAttributes(attribute.String("status", txn.Status), attribute.String("currency", txn.Currency)))
	}
	l.runTransactionPostCommitWork(ctx, span, balances, work)
	return saved, nil
}
