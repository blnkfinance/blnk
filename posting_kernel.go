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
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/blnkfinance/blnk/internal/apierror"
	blnkhooks "github.com/blnkfinance/blnk/internal/hooks"
	"github.com/blnkfinance/blnk/internal/hotpairs"
	redlock "github.com/blnkfinance/blnk/internal/lock"
	"github.com/blnkfinance/blnk/internal/metrics"
	"github.com/blnkfinance/blnk/model"
	"go.opentelemetry.io/otel/attribute"
	otelmetric "go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// ErrZeroAmount refuses a queued leg that moves nothing. A direct leg that
// rounds down to zero is skipped instead: it was never queued, so nothing is
// waiting for its outcome (issues #142 and #334).
var ErrZeroAmount = errors.New("zero amount")

// posting is a set of legs that apply together or not at all. Every path that
// moves money ends here: a direct transaction or a queued one is one leg, a
// split has one leg per distribution, and an atomic bulk request or a
// coalesced worker batch has the legs of all its items.
type posting struct {
	legs []*model.Transaction
	// queued legs were saved as QUEUED first: they release the queued
	// reservation of their original, and may not be zero.
	queued bool
	// recheck, when set, may drop legs once the balances are locked.
	recheck func(ctx context.Context, span trace.Span, legs []*model.Transaction) ([]*model.Transaction, error)
	// committed, when set, runs as soon as the legs are durable, before hooks,
	// webhooks and monitors.
	committed func(ctx context.Context, span trace.Span, recorded []*model.Transaction)
}

// postingError says which leg stopped a posting. It reads as the leg's error.
type postingError struct {
	leg int
	err error
}

func (e *postingError) Error() string { return e.err.Error() }

func (e *postingError) Unwrap() error { return e.err }

// failedLeg returns the leg that stopped a posting, or false when it failed as
// a whole (a lock, a lookup shared by every leg, or the commit). The index
// counts the legs recheck kept, so it only names an input leg without one.
func failedLeg(err error) (int, bool) {
	var legErr *postingError
	if errors.As(err, &legErr) {
		return legErr.leg, true
	}
	return 0, false
}

// postingState is what one attempt at a posting built in memory.
type postingState struct {
	created  []*model.Balance // missing @indicator balances as inserted: empty
	balances []*model.Balance // balances the posting changes, in lock order
	work     []postedLeg
	recorded []*model.Transaction // one per leg; a skipped zero leg is not persisted
}

// applyPosting validates the legs, applies them in order to one in-memory copy
// of their balances, and commits every balance, transaction and lineage outbox
// row in one database transaction. On error nothing was written, not even a
// missing @indicator balance, and the legs name the balances they came with.
func (l *Blnk) applyPosting(ctx context.Context, p posting) ([]*model.Transaction, error) {
	ctx, span := tracer.Start(ctx, "ApplyPosting", trace.WithAttributes(attribute.Int("posting.legs", len(p.legs))))
	defer span.End()
	startTime := time.Now()

	named := make([][2]string, len(p.legs))
	for i, leg := range p.legs {
		named[i] = [2]string{leg.Source, leg.Destination}
	}

	var state *postingState
	var err error
	for attempt := 0; ; attempt++ {
		state, err = l.commitPosting(ctx, span, p, attempt == 0)
		if err == nil {
			break
		}
		for i, leg := range p.legs {
			leg.Source, leg.Destination = named[i][0], named[i][1]
		}
		// Another request can commit a missing @indicator first. Each retry
		// then finds at least one more of them existing.
		if state == nil || len(state.created) == 0 || !isAlreadyExists(err) || attempt >= 2*len(p.legs) {
			span.RecordError(err)
			metrics.TransactionDuration.Record(ctx, time.Since(startTime).Seconds(),
				otelmetric.WithAttributes(attribute.String("status", "error")))
			return nil, err
		}
	}

	for _, txn := range state.recorded {
		metrics.TransactionDuration.Record(ctx, time.Since(startTime).Seconds(),
			otelmetric.WithAttributes(attribute.String("status", txn.Status)))
		metrics.TransactionTotal.Add(ctx, 1, otelmetric.WithAttributes(
			attribute.String("status", txn.Status), attribute.String("currency", txn.Currency)))
	}
	if p.committed != nil {
		p.committed(ctx, span, state.recorded)
	}
	for _, balance := range state.created {
		l.postBalanceActions(ctx, balance)
		metrics.BalanceCreatedTotal.Add(ctx, 1)
	}
	l.runTransactionPostCommitWork(ctx, span, state.balances, state.work)
	return state.recorded, nil
}

// commitPosting makes one attempt at a posting under the lock of every balance
// it touches. It returns the state with the error when only the write failed.
func (l *Blnk) commitPosting(ctx context.Context, span trace.Span, p posting, runPreHooks bool) (*postingState, error) {
	legs := p.legs
	created, err := l.resolvePostingBalances(ctx, legs)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve balance IDs: %w", err)
	}

	// New balances need no lock: nothing else can reach them before the commit.
	locker, err := l.acquireBalanceSetLock(ctx, existingBalanceIDs(legs, created))
	if err != nil {
		hotpairs.RecordContention(ctx, l.hotPairs, legs[0].Source, legs[0].Destination, legs[0].Currency, err)
		metrics.HotpairsContentionTotal.Add(ctx, 1)
		return nil, fmt.Errorf("failed to acquire lock: %w", err)
	}
	defer l.releaseLock(ctx, locker)

	if p.recheck != nil {
		if legs, err = p.recheck(ctx, span, legs); err != nil {
			return nil, err
		}
	}
	parents, err := l.validatePostingLegs(ctx, legs, p.queued, runPreHooks)
	if err != nil {
		return nil, err
	}
	balances, err := l.loadPostingBalances(ctx, legs, created)
	if err != nil {
		return nil, err
	}

	state := &postingState{recorded: make([]*model.Transaction, len(legs))}
	changed := make(map[string]bool, len(balances))
	var txns []*model.Transaction
	var outboxes []*model.LineageOutbox
	for i, leg := range legs {
		source, destination := balances[leg.Source], balances[leg.Destination]
		work, skipped, err := l.applyPostingLeg(ctx, leg, source, destination, p.queued, parents)
		if err != nil {
			return nil, &postingError{leg: i, err: err}
		}
		state.recorded[i] = work.transaction
		if skipped {
			continue
		}
		state.work = append(state.work, work)
		txns = append(txns, work.transaction)
		if work.outbox != nil {
			outboxes = append(outboxes, work.outbox)
		}
		for _, balance := range []*model.Balance{source, destination} {
			if !changed[balance.BalanceID] {
				changed[balance.BalanceID] = true
				state.balances = append(state.balances, balance)
			}
		}
	}
	if len(state.work) == 0 {
		return state, nil
	}

	// One global order for row locks and for the unique (indicator, currency)
	// entries, so two postings wait for each other instead of deadlocking.
	slices.SortFunc(state.balances, func(a, b *model.Balance) int { return strings.Compare(a.BalanceID, b.BalanceID) })
	for _, balance := range created {
		if changed[balance.BalanceID] {
			state.created = append(state.created, balance)
		}
	}
	slices.SortFunc(state.created, func(a, b *model.Balance) int {
		return strings.Compare(a.Indicator+a.Currency, b.Indicator+b.Currency)
	})
	if err := l.datasource.RecordPosting(ctx, txns, state.created, state.balances, outboxes); err != nil {
		return state, l.logAndRecordError(span, "failed to persist transaction with balances", err)
	}
	return state, nil
}

// resolvePostingBalances replaces every @indicator with its balance ID. An
// indicator that has no balance yet gets an empty one in memory, returned for
// the posting to insert.
func (l *Blnk) resolvePostingBalances(ctx context.Context, legs []*model.Transaction) ([]*model.Balance, error) {
	_, span := tracer.Start(ctx, "ResolvePostingBalances")
	defer span.End()

	var created []*model.Balance
	ids := make(map[[2]string]string)
	for i, leg := range legs {
		for _, identifier := range []*string{&leg.Source, &leg.Destination} {
			if !strings.HasPrefix(*identifier, "@") {
				continue
			}
			key := [2]string{*identifier, leg.Currency}
			if _, ok := ids[key]; !ok {
				balance, err := l.datasource.GetBalanceByIndicator(*identifier, leg.Currency)
				if err != nil {
					if !isBalanceIndicatorNotFound(err, *identifier) {
						return nil, &postingError{leg: i, err: err}
					}
					balance = &model.Balance{
						BalanceID: model.GenerateUUIDWithSuffix("bln"), Indicator: *identifier, Currency: leg.Currency,
						LedgerID: GeneralLedgerID, CreatedAt: time.Now(),
						Version:        1,    // The column default, which the first update must match.
						MonitorsLoaded: true, // It has none yet.
					}
					balance.InitializeBalanceFields()
					created = append(created, balance)
				}
				ids[key] = balance.BalanceID
			}
			*identifier = ids[key]
		}
	}
	return created, nil
}

// existingBalanceIDs lists the balances the legs name, except the new ones, in
// lock order.
func existingBalanceIDs(legs []*model.Transaction, created []*model.Balance) []string {
	skip := make(map[string]bool, len(created)+2*len(legs))
	for _, balance := range created {
		skip[balance.BalanceID] = true
	}
	var ids []string
	for _, leg := range legs {
		for _, id := range []string{leg.Source, leg.Destination} {
			if id != "" && !skip[id] {
				skip[id] = true
				ids = append(ids, id)
			}
		}
	}
	slices.Sort(ids)
	return ids
}

func (l *Blnk) acquireBalanceSetLock(ctx context.Context, balanceIDs []string) (*redlock.MultiLocker, error) {
	ctx, span := tracer.Start(ctx, "Acquiring Balance Set Lock")
	defer span.End()

	locker := redlock.NewMultiLocker(l.redis, balanceIDs, model.GenerateUUIDWithSuffix("loc"))
	if err := l.acquireTransactionLocker(ctx, locker); err != nil {
		span.RecordError(err)
		return nil, err
	}

	span.AddEvent("Locks acquired", trace.WithAttributes(
		attribute.StringSlice("locked.keys", locker.Keys()),
	))
	return locker, nil
}

func (l *Blnk) acquireTransactionLocker(ctx context.Context, locker *redlock.MultiLocker) error {
	lockCfg := l.Config().Transaction
	if lockCfg.LockWaitTimeout > 0 {
		return locker.WaitLock(ctx, lockCfg.LockDuration, lockCfg.LockWaitTimeout)
	}
	return locker.Lock(ctx, lockCfg.LockDuration)
}

// postingParentLookup is implemented by PostgreSQL datasources to check
// posting references and fetch queued parent rows in one round trip.
type postingParentLookup interface {
	LookupPostingReferencesAndParents(ctx context.Context, references, parentIDs []string) (map[string]struct{}, map[string]*model.Transaction, error)
}

// validatePostingLegs runs the pre-transaction hooks, refuses a reference that
// is already used, and for queued postings fetches the accepted parent rows in
// the same database round trip when the datasource supports it.
func (l *Blnk) validatePostingLegs(ctx context.Context, legs []*model.Transaction, queued, runPreHooks bool) (map[string]*model.Transaction, error) {
	var preHooks []*blnkhooks.Hook
	if runPreHooks && l.Hooks != nil {
		var err error
		if preHooks, err = l.Hooks.ListHooks(ctx, blnkhooks.PreTransaction); err != nil {
			return nil, fmt.Errorf("failed to list pre-transaction hooks: %w", err)
		}
	}
	checkReference, parents, err := l.referenceAndParentCheck(ctx, legs, queued)
	if err != nil {
		return nil, fmt.Errorf("transaction validation failed: %w", err)
	}
	for i, leg := range legs {
		if runPreHooks && l.Hooks != nil {
			if err := l.Hooks.ExecuteHooks(ctx, preHooks, blnkhooks.PreTransaction, leg.TransactionID, leg); err != nil {
				return nil, &postingError{leg: i, err: err}
			}
		}
		if err := checkReference(ctx, leg); err != nil {
			return nil, &postingError{leg: i, err: fmt.Errorf("transaction validation failed: %w", err)}
		}
	}
	return parents, nil
}

// referenceCheck returns a function that refuses a leg whose reference is
// already used, in the database or by a leg it was given before. The
// references of several legs are looked up together.
func (l *Blnk) referenceCheck(ctx context.Context, legs []*model.Transaction) (func(ctx context.Context, leg *model.Transaction) error, error) {
	check, _, err := l.referenceAndParentCheck(ctx, legs, false)
	return check, err
}

// referenceAndParentCheck builds the reference validator and, for queued
// postings on datasources implementing postingParentLookup, loads parent
// transactions in the same database round trip so delivery verification adds
// no extra round trip inside the balance lock.
func (l *Blnk) referenceAndParentCheck(ctx context.Context, legs []*model.Transaction, queued bool) (func(ctx context.Context, leg *model.Transaction) error, map[string]*model.Transaction, error) {
	var lookedUp, used map[string]struct{}
	var parents map[string]*model.Transaction
	batchRefs := !l.Config().Transaction.DisableBatchReferenceCheck

	if queued {
		if lookup, ok := l.datasource.(postingParentLookup); ok {
			parentSeen := make(map[string]struct{}, len(legs))
			parentIDs := make([]string, 0, len(legs))
			for _, leg := range legs {
				if leg.ParentTransaction != "" {
					if _, seen := parentSeen[leg.ParentTransaction]; !seen {
						parentSeen[leg.ParentTransaction] = struct{}{}
						parentIDs = append(parentIDs, leg.ParentTransaction)
					}
				}
			}
			if len(parentIDs) > 0 {
				var references []string
				if len(legs) == 1 || batchRefs {
					lookedUp = make(map[string]struct{}, len(legs))
					references = make([]string, 0, len(legs))
					for _, leg := range legs {
						if leg.Reference != "" {
							if _, seen := lookedUp[leg.Reference]; !seen {
								lookedUp[leg.Reference] = struct{}{}
								references = append(references, leg.Reference)
							}
						}
					}
				}
				var err error
				used, parents, err = lookup.LookupPostingReferencesAndParents(ctx, references, parentIDs)
				if err != nil {
					return nil, nil, err
				}
			}
		}
	}
	if parents == nil && len(legs) > 1 && batchRefs {
		var err error
		if lookedUp, used, err = l.existingReferences(ctx, legs); err != nil {
			return nil, nil, err
		}
	}
	earlier := make(map[string]struct{}, len(legs))
	return func(ctx context.Context, leg *model.Transaction) error {
		if leg.Reference == "" {
			return errors.New("reference is required")
		}
		_, repeated := earlier[leg.Reference]
		_, recorded := used[leg.Reference]
		if repeated || recorded {
			return fmt.Errorf("reference %s has already been used", leg.Reference)
		}
		if _, ok := lookedUp[leg.Reference]; !ok {
			if err := l.validateTxn(ctx, leg); err != nil {
				return err
			}
		}
		earlier[leg.Reference] = struct{}{}
		return nil
	}, parents, nil
}

// existingReferences returns the references of the transactions, and which of
// them are recorded.
func (l *Blnk) existingReferences(ctx context.Context, transactions []*model.Transaction) (lookedUp, recorded map[string]struct{}, err error) {
	lookedUp = make(map[string]struct{}, len(transactions))
	references := make([]string, 0, len(transactions))
	for _, txn := range transactions {
		if _, ok := lookedUp[txn.Reference]; txn.Reference != "" && !ok {
			lookedUp[txn.Reference] = struct{}{}
			references = append(references, txn.Reference)
		}
	}
	recorded, err = l.datasource.GetExistingTransactionReferences(ctx, references)
	return lookedUp, recorded, err
}

// loadPostingBalances returns every balance the legs name, by ID. A balance
// the posting creates starts as a copy, so created keeps what is inserted.
func (l *Blnk) loadPostingBalances(ctx context.Context, legs []*model.Transaction, created []*model.Balance) (balances map[string]*model.Balance, err error) {
	ids := existingBalanceIDs(legs, created)
	if l.Config().Transaction.EnableQueuedChecks {
		balances = make(map[string]*model.Balance, len(ids)+len(created))
		for _, id := range ids {
			if balances[id], err = l.datasource.GetBalanceByID(id, []string{}, true); err != nil {
				break
			}
		}
	} else {
		balances, err = l.datasource.GetBalancesByIDsLite(ctx, ids)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get source and destination balances: %w", err)
	}
	for _, balance := range created {
		balances[balance.BalanceID] = balance.Clone()
	}

	for i, leg := range legs {
		for _, id := range []string{leg.Source, leg.Destination} {
			if balances[id] == nil {
				err := apierror.NewAPIError(apierror.ErrBalNotFound, fmt.Sprintf("Balance with ID '%s' not found", id), sql.ErrNoRows)
				return nil, &postingError{leg: i, err: fmt.Errorf("failed to get source and destination balances: %w", err)}
			}
		}
	}
	return balances, nil
}

// applyPostingLeg applies one leg to its balances in memory and returns what
// to persist for it. A direct zero leg is returned as skipped.
func (l *Blnk) applyPostingLeg(ctx context.Context, leg *model.Transaction, source, destination *model.Balance, queued bool, parents map[string]*model.Transaction) (work postedLeg, skipped bool, err error) {
	txn := *leg
	work = postedLeg{transaction: &txn}
	if isZeroPreciseAmount(&txn) {
		if queued {
			return work, false, ErrZeroAmount
		}
		return work, true, nil
	}
	if queued {
		if err := l.consumeQueuedReservationWithParents(ctx, &txn, source, destination, parents); err != nil {
			return work, false, err
		}
	}
	if err := l.moveBetweenBalances(ctx, &txn, source, destination); err != nil {
		return work, false, err
	}
	work, skipped = l.buildTransactionExecutionWork(ctx, &txn, source, destination)
	if skipped && queued {
		return work, false, ErrZeroAmount
	}
	return work, skipped, nil
}

// moveBetweenBalances applies one leg to a source and destination held in
// memory. Posting and dry run share it, so a preview refuses exactly what a
// posting refuses.
func (l *Blnk) moveBetweenBalances(ctx context.Context, transaction *model.Transaction, source, destination *model.Balance) error {
	// A transfer to itself has always failed as a version conflict. The
	// message is part of the API, so it stays the same.
	if source.BalanceID == destination.BalanceID {
		return apierror.NewAPIError(apierror.ErrConflict, fmt.Sprintf("Optimistic locking failure: balance with ID '%s' may have been updated or deleted by another transaction", source.BalanceID), nil)
	}
	return l.processBalances(ctx, transaction, source, destination)
}
