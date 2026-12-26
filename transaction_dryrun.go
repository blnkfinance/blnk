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
	"math/big"
	"strings"

	redlock "github.com/blnkfinance/blnk/internal/lock"
	"github.com/blnkfinance/blnk/model"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// PreviewTransaction projects the effect of a transaction on its source and
// destination balances and returns the result without applying it.
//
// The projection runs the same arithmetic a real post runs — processBalances,
// and through it UpdateBalances and canProcessTransaction — against deep copies
// of the balances, so a preview cannot drift from enforcement as the posting
// path evolves. Nothing on this path changes ledger state: no transaction row,
// no balance update, no queue entry, no webhook, no hook, and the reference is
// not consumed.
//
// The answer is advisory. It describes the balances as they stand now, and
// another transaction may change them before the caller posts for real. Callers
// that need the funds held should use inflight instead.
func (l *Blnk) PreviewTransaction(ctx context.Context, transaction *model.Transaction) (*model.TransactionPreview, error) {
	ctx, span := tracer.Start(ctx, "PreviewTransaction")
	defer span.End()

	if transaction == nil {
		return nil, fmt.Errorf("transaction is required")
	}

	// The arithmetic below writes PreciseAmount onto the transaction, so work
	// from a copy and leave the caller's object untouched.
	projected := transaction.Clone()
	normalizePreviewStatus(projected)
	projected.PreciseAmount = model.ApplyPrecision(projected)

	if len(projected.Sources) > 0 || len(projected.Destinations) > 0 {
		working := newPreviewBalanceSet(l)
		preview, err := l.previewSplitTransaction(ctx, projected, working, nil)
		if err != nil {
			return nil, err
		}
		if projected.SkipQueue {
			preview.Balances = working.projections()
		}
		return preview, nil
	}

	preview, err := l.previewSingleTransaction(ctx, projected)
	if err != nil {
		span.RecordError(err)
		return nil, err
	}

	span.SetAttributes(attribute.Bool("preview.would_apply", preview.WouldApply))
	preview.Finalize()
	return preview, nil
}

// PreviewRefund projects the reversal of an existing transaction without
// creating it.
//
// It runs the same lookup a real refund runs — GetRefundableTransactionsByParentID,
// batch size 1 — rather than a separate hand-rolled eligibility check. That
// query is a single WHERE clause covering both "does this id exist" and "is
// it in a refundable status"; a real refund can't and doesn't distinguish
// the two; either one comes back as an empty result set, reported as "no
// transaction to refund" (404). A preview with its own, more detailed
// eligibility check would answer a different question than the one the real
// endpoint actually answers, and its rejection code would stop matching what
// a real post returns — the one thing a preview promises. Nothing is
// written: the refund is never queued and the parent is not marked refunded.
func (l *Blnk) PreviewRefund(ctx context.Context, transactionID string) (*model.TransactionPreview, error) {
	ctx, span := tracer.Start(ctx, "PreviewRefund")
	defer span.End()

	refundable, err := l.refundableLegsForPreview(ctx, transactionID)
	if err != nil {
		span.RecordError(err)
		return nil, err
	}
	if len(refundable) == 0 {
		err := fmt.Errorf("transaction %s not found for refund", transactionID)
		span.RecordError(err)
		return nil, err
	}

	// Every refundable leg is projected, not just the first. A refund of a
	// split reverses each of its legs — ProcessTransactionInBatches walks the
	// same query this one does — so projecting a single leg would answer for
	// part of the movement and report a smaller amount than the refund
	// actually moves.
	//
	// Legs are carried forward through one balance set because the real
	// refund runs them on a single worker, one after another, so a later leg
	// does observe an earlier leg's effect.
	working := newPreviewBalanceSet(l)
	total := big.NewInt(0)
	var legErrors []error

	preview := &model.TransactionPreview{DryRun: true, WouldApply: true}

	skippedAlreadyRefunded := 0
	for _, original := range refundable {
		// The same eligibility check each leg passes through on the real
		// path. GetRefundableTransactionsByParentID filters on status alone,
		// so without this a leg that has already been reversed still comes
		// back from the query — its reversal is itself an APPLIED row under
		// the same parent — and would be projected as refundable again, both
		// claiming the refund would apply and counting the reversal into the
		// total. Already-refunded legs are skipped, matching ProcessRefundsInBatches.
		if err := l.validateTransactionForRefund(ctx, original); err != nil {
			if isTransactionAlreadyRefundedError(err) {
				skippedAlreadyRefunded++
				continue
			}
			preview.WouldApply = false
			legErrors = append(legErrors, err)
			continue
		}

		// Same builder the real refund uses: source and destination swapped,
		// overdraft allowed, status reset. SkipQueue only selects which real
		// dispatch path would run; the projection reaches neither.
		refund := prepareRefundTransaction(original, RefundOptions{SkipQueue: true})
		normalizePreviewStatus(refund)
		refund.PreciseAmount = model.ApplyPrecision(refund)

		source, destination, err := working.resolvePair(ctx, refund)
		if err != nil {
			span.RecordError(err)
			return nil, err
		}

		if err := sameBalanceErr(source, destination); err != nil {
			preview.WouldApply = false
			legErrors = append(legErrors, err)
			continue
		}

		if applyErr := l.processBalances(ctx, refund, source.balance, destination.balance); applyErr != nil {
			preview.WouldApply = false
			legErrors = append(legErrors, applyErr)
			continue
		}

		total = new(big.Int).Add(total, refund.PreciseAmount)
		preview.Status = refund.Status
		preview.Currency = refund.Currency
		preview.Precision = refund.Precision
		preview.Reference = refund.Reference

		if len(refundable) > 1 {
			preview.Legs = append(preview.Legs, model.LegProjection{
				Identifier:    original.TransactionID,
				Role:          model.PreviewRoleSource,
				PreciseAmount: preciseString(refund.PreciseAmount),
				Amount:        refund.Amount,
			})
		}
	}

	if len(legErrors) > 0 {
		preview.Rejection = previewRejection(errors.Join(legErrors...))
	} else if total.Sign() == 0 && skippedAlreadyRefunded > 0 {
		preview.WouldApply = false
		preview.Rejection = previewRejection(&errTransactionAlreadyRefunded{transactionID: transactionID})
	}

	preview.PreciseAmount = preciseString(total)
	if preview.Precision > 0 {
		preview.Amount = l.convertPreciseToFloat(total, preview.Precision)
	}
	preview.Balances = working.projections()

	if len(refundable) == 1 {
		preview.AddNote(fmt.Sprintf("projected refund of transaction %s", refundable[0].TransactionID))
	} else {
		preview.AddNote(fmt.Sprintf("projected refund of %d refundable transactions under %s", len(refundable), transactionID))
	}
	preview.Finalize()
	return preview, nil
}

// refundableLegsForPreview collects every transaction a refund of transactionID
// would reverse.
//
// The real refund reaches these through ProcessTransactionInBatches, which
// pages the same query until it is exhausted, so the projection pages it too
// rather than reading a single row and answering for that one.
func (l *Blnk) refundableLegsForPreview(ctx context.Context, transactionID string) ([]*model.Transaction, error) {
	batchSize := l.Config().Transaction.BatchSize
	if batchSize <= 0 {
		batchSize = 100
	}

	var all []*model.Transaction
	for offset := int64(0); ; offset += int64(batchSize) {
		batch, err := l.datasource.GetRefundableTransactionsByParentID(ctx, transactionID, batchSize, offset)
		if err != nil {
			return nil, err
		}
		all = append(all, batch...)
		if len(batch) < batchSize {
			return all, nil
		}
	}
}

// normalizePreviewStatus assigns the status the transaction would carry by the
// time balances are applied.
//
// A real create picks this up from setTransactionStatus and updateTransactionDetails
// as it passes through the queue; a preview bypasses both, so an unset status
// would otherwise reach the apply path empty.
func normalizePreviewStatus(transaction *model.Transaction) {
	switch transaction.Status {
	case StatusCommit, StatusVoid:
		// Inflight settlement statuses select a different apply branch and are
		// set deliberately by the caller.
		return
	}

	if transaction.Inflight {
		transaction.Status = StatusInflight
		return
	}
	transaction.Status = StatusApplied
}

// previewSingleTransaction projects one source-to-destination movement.
func (l *Blnk) previewSingleTransaction(ctx context.Context, transaction *model.Transaction) (*model.TransactionPreview, error) {
	ctx, span := tracer.Start(ctx, "PreviewSingleTransaction")
	defer span.End()

	source, destination, locker, err := l.readLockedPreviewBalances(ctx, transaction)
	if err != nil {
		span.RecordError(err)
		return nil, err
	}
	defer l.releaseLock(ctx, locker)

	preview := newPreviewFor(transaction)
	if err := l.notePreviewCaveats(ctx, preview, transaction); err != nil {
		return nil, err
	}

	// Posting checks the reference before balance arithmetic. Keep that error
	// if present, and publish working copies only after both sides succeed.
	sourceAfter, destinationAfter := source.balance, destination.balance
	if preview.Rejection == nil {
		sourceCopy, destinationCopy := source.balance.Clone(), destination.balance.Clone()
		if err := l.processBalances(ctx, transaction, sourceCopy, destinationCopy); err != nil {
			preview.Rejection = previewRejection(err)
		} else if err := sameBalanceErr(source, destination); err != nil {
			preview.Rejection = previewRejection(err)
		} else {
			preview.WouldApply = true
			sourceAfter, destinationAfter = sourceCopy, destinationCopy
		}
	}

	preview.PreciseAmount = preciseString(transaction.PreciseAmount)
	preview.Amount = transaction.Amount
	preview.Balances = []model.BalanceProjection{
		balanceProjection(model.PreviewRoleSource, source.balance, sourceAfter, source.virtual),
		balanceProjection(model.PreviewRoleDestination, destination.balance, destinationAfter, destination.virtual),
	}

	span.AddEvent("Transaction projected", trace.WithAttributes(
		attribute.Bool("preview.would_apply", preview.WouldApply),
	))
	preview.Finalize()
	return preview, nil
}

// Direct splits publish every leg in one write. Stage only the balances this
// split touches, starting from any effects of earlier successful bulk items.
// A queued split still projects each independently executed leg separately.
func (l *Blnk) previewSplitTransaction(ctx context.Context, transaction *model.Transaction, working *previewBalanceSet, seenRefs map[string]bool) (*model.TransactionPreview, error) {
	ctx, span := tracer.Start(ctx, "PreviewSplitTransaction")
	defer span.End()

	legs, err := l.handleSplitTransactions(ctx, transaction)
	if err != nil {
		span.RecordError(err)
		return nil, err
	}

	preview := newPreviewFor(transaction)
	preview.WouldApply = true
	preview.PreciseAmount = preciseString(transaction.PreciseAmount)
	preview.Amount = transaction.Amount

	direct := transaction.SkipQueue
	if direct {
		// Direct posting checks all numbered references before computing
		// balances. A previous item in the same batch may also own a reference.
		_, existing, err := l.getQueuedBatchExistingReferences(ctx, legs)
		if err != nil {
			return nil, err
		}
		for _, leg := range legs {
			if _, exists := existing[leg.Reference]; exists || seenRefs[leg.Reference] {
				preview.WouldApply = false
				preview.Rejection = duplicateReferenceRejection(leg.Reference)
				preview.Finalize()
				return preview, nil
			}
		}
	} else {
		preview.AddNote("skip_queue is false: legs are queued for independent async processing with no ordering guarantee, so each is projected on its own rather than cumulatively")
	}

	staged := make(map[*previewBalance]*model.Balance)
	stagedBalance := func(entry *previewBalance) *model.Balance {
		if staged[entry] == nil {
			staged[entry] = entry.balance.Clone()
		}
		return staged[entry]
	}
	var references []string
	for _, leg := range legs {
		normalizePreviewStatus(leg)
		leg.PreciseAmount = model.ApplyPrecision(leg)
		set := working
		if !direct {
			set = newPreviewBalanceSet(l)
		}
		source, destination, err := set.resolvePair(ctx, leg)
		if err != nil {
			span.RecordError(err)
			return nil, err
		}
		from, to := source.balance, destination.balance
		if direct {
			// Zero-rounded legs still require valid balances and currency.
			if transaction.PreciseAmount.Sign() > 0 && leg.PreciseAmount.Sign() == 0 {
				if err := checkTransactionCurrency(leg, from, to); err != nil {
					preview.WouldApply = false
					preview.Rejection = previewRejection(err)
					break
				}
				continue
			}
			from, to = stagedBalance(source), stagedBalance(destination)
			references = append(references, leg.Reference)
		}

		err = sameBalanceErr(source, destination)
		if err == nil {
			err = l.processBalances(ctx, leg, from, to)
		}
		if err != nil {
			preview.WouldApply = false
			if preview.Rejection == nil {
				preview.Rejection = previewRejection(err)
			}
			if direct {
				break
			}
		} else {
			role, identifier := model.PreviewRoleDestination, leg.Destination
			if len(transaction.Sources) > 0 {
				role, identifier = model.PreviewRoleSource, leg.Source
			}
			preview.Legs = append(preview.Legs, model.LegProjection{
				Identifier:    identifier,
				Role:          role,
				PreciseAmount: preciseString(leg.PreciseAmount),
				Amount:        leg.Amount,
			})
		}

		if !direct {
			preview.Balances = append(preview.Balances, set.projections()...)
		}
	}

	if direct && !preview.WouldApply {
		preview.Legs = nil
	} else if direct {
		for entry, balance := range staged {
			entry.balance = balance
		}
		if seenRefs != nil {
			for _, ref := range references {
				seenRefs[ref] = true
			}
		}
	}

	preview.Finalize()
	return preview, nil
}

// previewBalance is a balance resolved for projection, along with whether it
// had to be invented because it does not exist yet.
type previewBalance struct {
	balance *model.Balance
	before  *model.Balance
	virtual bool
	role    string
}

// readLockedPreviewBalances resolves identifiers without creating accounts and
// reads the balances under the same physical ID locks as a real posting.
func (l *Blnk) readLockedPreviewBalances(ctx context.Context, transaction *model.Transaction) (*previewBalance, *previewBalance, *redlock.MultiLocker, error) {
	keys := [2]string{transaction.Source, transaction.Destination}
	for i, key := range keys {
		if strings.HasPrefix(key, "@") {
			balance, err := l.lookupIndicator(key, transaction.Currency)
			if err != nil {
				return nil, nil, nil, err
			}
			if balance != nil {
				keys[i] = balance.BalanceID
			}
		}
	}

	for {
		locker, err := l.acquireLock(ctx, keys[0], keys[1])
		if err != nil {
			return nil, nil, nil, fmt.Errorf("failed to acquire lock: %w", err)
		}
		source, err := l.resolveBalanceForPreview(ctx, keys[0], transaction.Currency, model.PreviewRoleSource)
		if err != nil {
			l.releaseLock(ctx, locker)
			return nil, nil, nil, err
		}
		destination, err := l.resolveBalanceForPreview(ctx, keys[1], transaction.Currency, model.PreviewRoleDestination)
		if err != nil {
			l.releaseLock(ctx, locker)
			return nil, nil, nil, err
		}
		resolved := [2]string{source.balance.BalanceID, destination.balance.BalanceID}
		if keys == resolved {
			return source, destination, locker, nil
		}
		// A missing indicator acquired a physical ID before the locked read.
		// Release the alias locks and reread under that ID. Each alias can
		// become physical once.
		l.releaseLock(ctx, locker)
		keys = resolved
	}
}

// lookupIndicator leaves missing indicators unresolved so a split can stage a
// new balance and a preview can use a virtual one without writing to the ledger.
func (l *Blnk) lookupIndicator(identifier, currency string) (*model.Balance, error) {
	balance, err := l.datasource.GetBalanceByIndicator(identifier, currency)
	if err != nil && isBalanceIndicatorNotFound(err, identifier) {
		return nil, nil
	}
	return balance, err
}

func (l *Blnk) resolveBalanceForPreview(ctx context.Context, identifier, currency, role string) (*previewBalance, error) {
	_, span := tracer.Start(ctx, "ResolveBalanceForPreview")
	defer span.End()

	if identifier == "" {
		return nil, fmt.Errorf("%s is required", role)
	}

	if strings.HasPrefix(identifier, "@") {
		balance, err := l.lookupIndicator(identifier, currency)
		if err != nil {
			return nil, err
		}
		if balance == nil {
			// The indicator has no balance yet. A real post would create one
			// and start it at zero, so project against that rather than
			// creating it here.
			return &previewBalance{
				balance: &model.Balance{
					BalanceID: identifier,
					Indicator: identifier,
					Currency:  currency,
					LedgerID:  GeneralLedgerID,
				},
				virtual: true,
				role:    role,
			}, nil
		}
		if l.config == nil || !l.config.Transaction.EnableQueuedChecks {
			return &previewBalance{balance: balance, role: role}, nil
		}
		// Indicator lookups omit queued reservations. Posting reads them by
		// balance ID once the indicator resolves.
		identifier = balance.BalanceID
	}

	balance, err := l.loadPostingBalance(identifier)
	if err != nil {
		span.RecordError(err)
		return nil, err
	}
	return &previewBalance{balance: balance, role: role}, nil
}

// loadPostingBalance reads the balances used for direct split posting and
// previews. When queued checks are enabled both paths must load outstanding
// reservations so they agree on the funds available for the next debit.
func (l *Blnk) loadPostingBalance(balanceID string) (*model.Balance, error) {
	if l.config != nil && l.config.Transaction.EnableQueuedChecks {
		return l.datasource.GetBalanceByID(balanceID, []string{}, true)
	}
	return l.datasource.GetBalanceByIDLite(balanceID)
}

// previewBalanceSet caches balances across the legs of a split so that a
// balance touched more than once accumulates, and so each distinct balance is
// read once.
//
// Unlike previewSingleTransaction, the paths built on this set — splits,
// cumulative bulk items and inflight legs — read without holding the balance
// lock, so the balances behind a multi-leg projection are not guaranteed to
// be read as of one instant. Two reasons, and the trade-off is deliberate:
//
// A leg set spans an arbitrary number of balances. Holding the direct split
// posting lock for a read-only preview would block writers across the entire
// batch. A single preview locks only one fixed pair.
//
// The second reason is that the guarantee is worth little here. A projection
// is advisory by construction: it describes balances as they stand, and any
// transaction may move them between the answer and a real post. A torn read
// across legs widens a window that is already open, so it does not change the
// kind of answer a caller is getting, only its precision within a window they
// were told not to rely on.
type previewBalanceSet struct {
	blnk    *Blnk
	order   []*previewBalance
	entries map[previewBalanceKey]*previewBalance
}

type previewBalanceKey struct {
	identifier string
	currency   string // Only indicators are scoped to a currency.
}

func newPreviewBalanceSet(l *Blnk) *previewBalanceSet {
	return &previewBalanceSet{blnk: l, entries: make(map[previewBalanceKey]*previewBalance)}
}

func (s *previewBalanceSet) resolvePair(ctx context.Context, transaction *model.Transaction) (*previewBalance, *previewBalance, error) {
	source, err := s.resolve(ctx, transaction.Source, transaction.Currency, model.PreviewRoleSource)
	if err != nil {
		return nil, nil, err
	}
	destination, err := s.resolve(ctx, transaction.Destination, transaction.Currency, model.PreviewRoleDestination)
	if err != nil {
		return nil, nil, err
	}
	return source, destination, nil
}

func (s *previewBalanceSet) resolve(ctx context.Context, identifier, currency, role string) (*previewBalance, error) {
	key := previewBalanceKey{identifier: identifier}
	if strings.HasPrefix(identifier, "@") {
		key.currency = currency
	}
	if existing := s.entries[key]; existing != nil {
		return existing, nil
	}

	resolved, err := s.blnk.resolveBalanceForPreview(ctx, identifier, currency, role)
	if err != nil {
		return nil, err
	}
	if !resolved.virtual {
		balance := resolved.balance
		idKey := previewBalanceKey{identifier: balance.BalanceID}
		if existing := s.entries[idKey]; existing != nil {
			s.entries[key] = existing
			return existing, nil
		}
		s.entries[idKey] = resolved
		if balance.Indicator != "" {
			s.entries[previewBalanceKey{identifier: balance.Indicator, currency: balance.Currency}] = resolved
		}
	}
	resolved.before = resolved.balance
	resolved.balance = resolved.before.Clone()
	s.entries[key] = resolved
	s.order = append(s.order, resolved)
	return resolved, nil
}

func (s *previewBalanceSet) projections() []model.BalanceProjection {
	projections := make([]model.BalanceProjection, 0, len(s.order))
	for _, entry := range s.order {
		projections = append(projections, balanceProjection(entry.role, entry.before, entry.balance, entry.virtual))
	}
	return projections
}

// newPreviewFor builds the projection shell shared by every preview shape.
func newPreviewFor(transaction *model.Transaction) *model.TransactionPreview {
	return &model.TransactionPreview{
		DryRun:    true,
		Status:    transaction.Status,
		Reference: transaction.Reference,
		Currency:  transaction.Currency,
		Precision: transaction.Precision,
	}
}

// sameBalanceErr reports the error a real post would fail with when source
// and destination resolve to the same balance row, or nil if they don't.
//
// A real post fetches and updates source and destination as two
// independent balance reads, each guarded by optimistic locking. When
// they're the same row, the first update advances its version and the
// second's WHERE version=<stale> clause matches nothing — a guaranteed
// conflict every single time, not a rare race. In-memory preview
// arithmetic has no such check, so without this a self-transfer would
// always preview as would_apply: true for a transfer that can never
// actually apply.
func sameBalanceErr(source, destination *previewBalance) error {
	if source.balance.BalanceID != destination.balance.BalanceID {
		return nil
	}
	// ST1005 is suppressed rather than satisfied: this string is not written
	// for this call site, it reproduces database.updateBalance's message
	// verbatim so a projected rejection reads identically to the real
	// failure. That message reaches the client through
	// apierror.NewAPIError, whose message field the linter does not inspect,
	// so lower-casing it here would make the preview and the real response
	// disagree on the one field this projection exists to predict.
	//nolint:staticcheck // ST1005: mirrors the real path's message verbatim
	return fmt.Errorf("Optimistic locking failure: balance with ID '%s' may have been updated or deleted by another transaction", source.balance.BalanceID)
}

// notePreviewCaveats checks reference eligibility and records advisory notes.
func (l *Blnk) notePreviewCaveats(ctx context.Context, preview *model.TransactionPreview, transaction *model.Transaction) error {
	if !transaction.ScheduledFor.IsZero() {
		preview.AddNote("scheduled_for is ignored in a dry run; the projection shows the effect as if applied now")
	}

	if transaction.Reference != "" {
		exists, err := l.datasource.TransactionExistsByRef(ctx, transaction.Reference)
		if err != nil {
			return err
		}
		if exists {
			// A duplicate reference is fatal on a real post (transaction
			// validation rejects it before balances are ever touched), so this
			// is a rejection like any other — not a caveat balance projection
			// can still say would_apply: true around.
			preview.WouldApply = false
			preview.Rejection = duplicateReferenceRejection(transaction.Reference)
		}
	}
	return nil
}

func duplicateReferenceRejection(ref string) *model.PreviewRejection {
	return previewRejection(fmt.Errorf("transaction validation failed: reference %s has already been used", ref))
}

// previewRejection converts an apply-path error into the projected rejection,
// reusing the same reason vocabulary a real rejection is recorded under.
//
// Code is left for the API layer to fill in: the message-to-code table lives
// there alongside the classifier every other endpoint uses, and duplicating it
// here would let the two drift.
func previewRejection(err error) *model.PreviewRejection {
	message := err.Error()
	return &model.PreviewRejection{
		Reason:  categorizeRejectionReason(message),
		Message: message,
	}
}

// balanceProjection renders one balance's before and after state.
func balanceProjection(role string, before, after *model.Balance, virtual bool) model.BalanceProjection {
	before, after = before.Clone(), after.Clone()
	before.InitializeBalanceFields()
	after.InitializeBalanceFields()

	return model.BalanceProjection{
		BalanceID: before.BalanceID,
		Role:      role,
		Currency:  before.Currency,
		Virtual:   virtual,

		CurrentBalance:               preciseString(before.Balance),
		CurrentAvailable:             preciseString(availableBalance(before)),
		CurrentCreditBalance:         preciseString(before.CreditBalance),
		CurrentDebitBalance:          preciseString(before.DebitBalance),
		CurrentInflightDebitBalance:  preciseString(before.InflightDebitBalance),
		CurrentInflightCreditBalance: preciseString(before.InflightCreditBalance),

		ResultingBalance:               preciseString(after.Balance),
		ResultingAvailable:             preciseString(availableBalance(after)),
		ResultingCreditBalance:         preciseString(after.CreditBalance),
		ResultingDebitBalance:          preciseString(after.DebitBalance),
		ResultingInflightDebitBalance:  preciseString(after.InflightDebitBalance),
		ResultingInflightCreditBalance: preciseString(after.InflightCreditBalance),
	}
}

// availableBalance computes spendable funds the way canProcessTransaction does,
// so the figure shown matches the one enforcement will use.
func availableBalance(balance *model.Balance) *big.Int {
	available := new(big.Int).Sub(balance.Balance, balance.InflightDebitBalance)
	if balance.QueuedDebitBalance != nil {
		available = new(big.Int).Sub(available, balance.QueuedDebitBalance)
	}
	return available
}

func preciseString(value *big.Int) string {
	if value == nil {
		return "0"
	}
	return value.String()
}
