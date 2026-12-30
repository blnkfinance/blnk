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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/blnkfinance/blnk/internal/apierror"
	redlock "github.com/blnkfinance/blnk/internal/lock"
	"github.com/blnkfinance/blnk/model"
	"github.com/sirupsen/logrus"
)

// Idempotent retries
//
// A transaction reference is the client's idempotency key. When a create
// request repeats a reference that is already recorded and asks for the same
// money movement, the engine answers with the transaction it already recorded
// instead of a duplicate-reference error. When the money movement differs, the
// request is refused with TXN_IDEMPOTENCY_CONFLICT and the fields that differ.
//
// Compared (they decide what money moves, where and when it is booked):
// precise amount, precision, currency, source, destination (an @indicator
// matches the balance it resolved to), inflight, allow_overdraft,
// overdraft_limit, atomic, scheduled_for, effective_date when the request
// sets one, split distributions (each leg is compared with its stored leg)
// and the fund-lineage metadata keys.
//
// Not compared: description, other meta_data keys, skip_queue and dry_run.
// Neither are inflight_expiry_date and inflight_commit_date.
//
// The unique reference index remains the only guard against double booking:
// a request that loses a race on it looks the winner up and replays it.

const (
	// idempotencyWaitTimeout bounds how long a retry waits for the original
	// request to finish recording its split legs.
	idempotencyWaitTimeout = 3 * time.Second
	// idempotencyLockRaceWait bounds how long a create that failed on the
	// balance lock waits for a concurrent identical request to book.
	idempotencyLockRaceWait = time.Second
	// idempotencyPollInterval is the pause between lookups while waiting.
	idempotencyPollInterval = 50 * time.Millisecond
	// bulkIdempotencyWaitTimeout bounds how long a synchronous bulk retry
	// waits for the original batch to finish.
	bulkIdempotencyWaitTimeout = 30 * time.Second
	// bulkIdempotencyClaimTTL is how long a bulk request's claim on its item
	// references is kept in Redis. After it expires, retries are answered
	// from the stored items alone.
	bulkIdempotencyClaimTTL    = time.Hour
	bulkIdempotencyClaimPrefix = "bulk-idempotency:"
)

// idempotencyLineageMetadataKeys are the client-settable metadata keys that
// change how money is tracked, so they take part in payload comparison.
var idempotencyLineageMetadataKeys = []string{LineageProviderKey, LineageFundAllocation}

// IdempotencyDifference names one field whose stored value differs from the
// value a retried request sent.
type IdempotencyDifference struct {
	Field     string `json:"field"`
	Stored    string `json:"stored"`
	Requested string `json:"requested"`
}

// IdempotencyAccess says what a caller may learn about a recorded transaction
// when its request repeats that transaction's reference. A replay hands back
// the recorded transaction and a conflict names its stored values, so either
// is only given to a caller that could read the transaction anyway: one that
// may read every transaction, or the API key that created it. Anyone else
// gets the plain duplicate-reference error, exactly as before.
type IdempotencyAccess struct {
	// Owner is the calling API key's id. A transaction it created carries the
	// same id in meta_data.BLNK_GENERATED_BY.
	Owner string
	// ReadAll is true for a caller that may read every transaction: the
	// master key, a key with transactions:read, or a server without auth.
	ReadAll bool
}

// FullIdempotencyAccess is the access of a caller that may read every
// transaction.
var FullIdempotencyAccess = IdempotencyAccess{ReadAll: true}

// idempotencyOwnerKey is the metadata key the API stores the creating API
// key's id under.
const idempotencyOwnerKey = "BLNK_GENERATED_BY"

// mixedIdempotencyOwner marks split legs created by different API keys. No
// API key id equals it.
const mixedIdempotencyOwner = "mixed owners"

func (a IdempotencyAccess) allows(owner string) bool {
	return a.ReadAll || (a.Owner != "" && owner == a.Owner)
}

func newDuplicateReferenceError(reference string) error {
	return apierror.NewAPIError(apierror.ErrTxnDuplicateReference, fmt.Sprintf("reference %s has already been used", reference), nil)
}

// referenceMatch is what the stored rows say about a request's reference.
type referenceMatch struct {
	// found is true when the reference (or a split leg derived from it) is
	// already recorded.
	found bool
	// diffs lists the money-affecting fields that differ.
	diffs []IdempotencyDifference
	// incomplete explains why the original is only partly recorded.
	incomplete string
	// replay is the response to give a matching retry.
	replay *model.Transaction
	// batchID is the bulk batch the stored transaction belongs to, if known.
	batchID string
	// owner is the API key that created the stored transaction, if recorded.
	owner string
}

func (l *Blnk) idempotentReplayEnabled() bool {
	cfg := l.Config()
	return cfg == nil || !cfg.Transaction.DisableIdempotentReplay
}

// QueueTransactionIdempotent records a transaction like QueueTransaction, but
// a retry of an already recorded reference with the same money movement
// returns the recorded transaction and replayed=true instead of an error. A
// retry whose money movement differs fails with TXN_IDEMPOTENCY_CONFLICT.
//
// Concurrent identical requests produce one transaction: the request that
// loses the race on the unique reference index replays the winner.
//
// access decides whether this caller may be given the recorded transaction;
// see IdempotencyAccess.
func (l *Blnk) QueueTransactionIdempotent(ctx context.Context, transaction *model.Transaction, access IdempotencyAccess) (*model.Transaction, bool, error) {
	ctx, span := tracer.Start(ctx, "QueueTransactionIdempotent")
	defer span.End()

	if transaction == nil || transaction.Reference == "" || !l.idempotentReplayEnabled() {
		queued, err := l.QueueTransaction(ctx, transaction)
		return queued, false, err
	}

	request := cloneIdempotencyRequest(transaction)

	// Refuse an invalid amount the way QueueTransaction does before looking
	// anything up, so a bad request never reads as a payload conflict.
	validated := cloneIdempotencyRequest(transaction)
	setTransactionMetadata(validated)
	if err := validated.ValidateAmount(); err != nil {
		span.RecordError(err)
		return nil, false, err
	}

	if l.canLookUpReferenceAfterCreate(transaction) {
		return l.queueTransactionThenLookUpReference(ctx, transaction, request, access)
	}

	match, err := l.awaitReferenceMatch(ctx, request, false, idempotencyWaitTimeout)
	if err != nil {
		span.RecordError(err)
		return nil, false, err
	}
	if match.found {
		return resolveReferenceMatch(request.Reference, match, access)
	}

	queued, err := l.QueueTransaction(ctx, transaction)
	if err == nil || !isIdempotencyRaceError(err) {
		return queued, false, err
	}

	// Another request with this reference may have won the race. Answer with
	// what it recorded, or with the original error when nothing is there.
	match, matchErr := l.awaitRaceWinner(ctx, request, err)
	if matchErr != nil || !match.found {
		if matchErr != nil {
			logrus.WithError(matchErr).WithField("reference", request.Reference).Warn("idempotency lookup after a reference race failed")
		}
		return nil, false, err
	}
	return resolveReferenceMatch(request.Reference, match, access)
}

// canLookUpReferenceAfterCreate reports whether a create can skip the
// reference lookup it normally makes first. That holds for a plain queued
// transaction whose balances the accept path has already cached: saving it
// reads nothing and creates no balance, so trying the insert first has no
// side effect, and the unique reference index refuses a repeated reference.
func (l *Blnk) canLookUpReferenceAfterCreate(transaction *model.Transaction) bool {
	return !transaction.SkipQueue &&
		len(transaction.Sources) == 0 && len(transaction.Destinations) == 0 &&
		!strings.HasPrefix(transaction.ParentTransaction, "bulk") &&
		l.acceptCacheCovers(transaction)
}

// queueTransactionThenLookUpReference creates the transaction first and only
// looks its reference up when the create fails. A create can only succeed
// when the reference was unused, so the answers are the same as looking up
// first: a recorded reference is replayed, refused as a conflict or refused
// as a duplicate, exactly as resolveReferenceMatch decides.
func (l *Blnk) queueTransactionThenLookUpReference(ctx context.Context, transaction, request *model.Transaction, access IdempotencyAccess) (*model.Transaction, bool, error) {
	queued, err := l.QueueTransaction(ctx, transaction)
	if err == nil {
		return queued, false, nil
	}

	match, matchErr := l.awaitReferenceMatch(ctx, request, false, idempotencyWaitTimeout)
	if matchErr != nil {
		logrus.WithError(matchErr).WithField("reference", request.Reference).Warn("idempotency lookup after a failed create failed")
		return nil, false, err
	}
	if match.found {
		return resolveReferenceMatch(request.Reference, match, access)
	}
	if !isIdempotencyRaceError(err) {
		return nil, false, err
	}
	match, matchErr = l.awaitRaceWinner(ctx, request, err)
	if matchErr != nil || !match.found {
		if matchErr != nil {
			logrus.WithError(matchErr).WithField("reference", request.Reference).Warn("idempotency lookup after a reference race failed")
		}
		return nil, false, err
	}
	return resolveReferenceMatch(request.Reference, match, access)
}

// awaitRaceWinner looks up the request that won a race on the reference. A
// duplicate-reference error means the winner's row is already committed; a
// lock error means the winner may still be booking, so the lookup waits a
// little for its row to appear.
func (l *Blnk) awaitRaceWinner(ctx context.Context, request *model.Transaction, raceErr error) (referenceMatch, error) {
	timeout := idempotencyWaitTimeout
	if !IsDuplicateReferenceError(raceErr) {
		timeout = idempotencyLockRaceWait
	}
	deadline := time.Now().Add(timeout)
	for {
		match, err := l.awaitReferenceMatch(ctx, request, false, time.Until(deadline))
		if err != nil || match.found || !time.Now().Before(deadline) {
			return match, err
		}
		select {
		case <-ctx.Done():
			return match, nil
		case <-time.After(idempotencyPollInterval):
		}
	}
}

// isIdempotencyRaceError reports whether a failed create may have lost a race
// to a concurrent request with the same reference: the unique reference index
// refused it, or the winner held the balance lock.
func isIdempotencyRaceError(err error) bool {
	return IsDuplicateReferenceError(err) || errors.Is(err, redlock.ErrLockHeld) || errors.Is(err, redlock.ErrLockWaitTimeout)
}

func resolveReferenceMatch(reference string, match referenceMatch, access IdempotencyAccess) (*model.Transaction, bool, error) {
	if !access.allows(match.owner) {
		return nil, false, newDuplicateReferenceError(reference)
	}
	if len(match.diffs) > 0 {
		return nil, false, newIdempotencyConflictError(reference, match.diffs)
	}
	if match.incomplete != "" {
		return nil, false, newIdempotencyIncompleteError(reference, match.incomplete)
	}
	return match.replay, true, nil
}

func newIdempotencyConflictError(reference string, diffs []IdempotencyDifference) error {
	parts := make([]string, 0, len(diffs))
	for _, d := range diffs {
		parts = append(parts, fmt.Sprintf("%s (stored %s, sent %s)", d.Field, d.Stored, d.Requested))
	}
	message := fmt.Sprintf("reference %s was already used for a different transaction; these fields differ: %s. Send the original values to get the recorded transaction back, or use a new reference",
		reference, strings.Join(parts, "; "))
	return apierror.NewAPIError(apierror.ErrTxnIdempotencyConflict, message, map[string]interface{}{
		"reference":   reference,
		"differences": diffs,
	})
}

func newIdempotencyIncompleteError(reference, why string) error {
	message := fmt.Sprintf("reference %s belongs to a request that is only partly recorded (%s). It may still be running; retry shortly, or use a new reference",
		reference, why)
	return apierror.NewAPIError(apierror.ErrTxnIdempotencyConflict, message, map[string]interface{}{
		"reference": reference,
		"reason":    why,
	})
}

// awaitReferenceMatch looks the reference up, waiting up to timeout while the
// original request is still recording its split legs.
func (l *Blnk) awaitReferenceMatch(ctx context.Context, request *model.Transaction, inBulk bool, timeout time.Duration) (referenceMatch, error) {
	deadline := time.Now().Add(timeout)
	for {
		match, err := l.matchReference(ctx, request, inBulk)
		if err != nil || match.incomplete == "" || len(match.diffs) > 0 || !time.Now().Before(deadline) {
			return match, err
		}
		select {
		case <-ctx.Done():
			return match, nil
		case <-time.After(idempotencyPollInterval):
		}
	}
}

// matchReference compares a request with whatever is recorded under its
// reference. inBulk says the request is an item of a bulk batch.
func (l *Blnk) matchReference(ctx context.Context, request *model.Transaction, inBulk bool) (referenceMatch, error) {
	want := cloneIdempotencyRequest(request)
	want.PreciseAmount = model.ApplyPrecision(want)

	if len(want.Sources) > 0 || len(want.Destinations) > 0 {
		return l.matchSplitReference(ctx, request, want, inBulk)
	}

	stored, found, err := l.storedTransactionByRef(ctx, want.Reference)
	if err != nil || !found {
		return referenceMatch{}, err
	}

	match := referenceMatch{found: true}
	match.owner, _ = stored.MetaData[idempotencyOwnerKey].(string)
	if diff, ok := referenceOwnerDifference(stored.ParentTransaction, stored.MetaData, inBulk, false); !ok {
		match.diffs = []IdempotencyDifference{diff}
		return match, nil
	}
	if inBulk {
		match.batchID = stored.ParentTransaction
	}

	match.diffs, err = l.compareStoredTransaction(ctx, want, stored, !inBulk, "")
	if err != nil {
		return referenceMatch{}, err
	}
	if len(match.diffs) == 0 {
		match.replay = replayFromStored(request, stored)
	}
	return match, nil
}

// referenceOwnerDifference checks that a stored row is the kind of transaction
// the request would have created: a top-level transaction for a single create
// and an item of a bulk batch for a bulk create. Rows the engine derives from
// other transactions (queue copies, commits, voids, refunds, split legs looked
// up by a plain reference) never match.
func referenceOwnerDifference(parent string, meta map[string]interface{}, inBulk, splitLeg bool) (IdempotencyDifference, bool) {
	requested := "a single transaction"
	if inBulk {
		requested = "an item of a bulk batch"
	}
	batch := parent
	if splitLeg {
		batch, _ = meta["QUEUED_PARENT_TRANSACTION"].(string)
	}
	isBulk := strings.HasPrefix(batch, "bulk_")

	var stored string
	switch {
	case !splitLeg && parent != "" && !isBulk:
		stored = "a transaction derived from " + parent
	case isBulk && !inBulk:
		stored = "an item of bulk batch " + batch
	case !isBulk && inBulk && (!splitLeg || batch != ""):
		stored = "a single transaction"
	default:
		return IdempotencyDifference{}, true
	}
	return IdempotencyDifference{Field: "reference", Stored: "used by " + stored, Requested: requested}, false
}

// storedTransactionByRef returns the full stored transaction for reference.
func (l *Blnk) storedTransactionByRef(ctx context.Context, reference string) (*model.Transaction, bool, error) {
	// Concurrent lookups share one query. Most references are new, so this is
	// usually the only read.
	id, found, ok, err := l.batchedReferenceLookup(ctx, reference)
	if err != nil {
		return nil, false, err
	}
	if ok {
		if !found {
			return nil, false, nil
		}
		stored, err := l.datasource.GetTransaction(ctx, id)
		if err == nil {
			return stored, true, nil
		}
		if !isTransactionLookupNotFound(err, "") {
			return nil, false, err
		}
		// The row went away between the two reads; look it up again below.
	}
	byRef, err := l.datasource.GetTransactionByRef(ctx, reference)
	if err != nil {
		if isTransactionLookupNotFound(err, "") {
			return nil, false, nil
		}
		return nil, false, err
	}
	// GetTransactionByRef leaves out precision and hash.
	stored, err := l.datasource.GetTransaction(ctx, byRef.TransactionID)
	if err != nil {
		return nil, false, err
	}
	return stored, true, nil
}

// matchSplitReference compares a split request with its stored legs. The
// queued path stores legs as <ref>_1, <ref>_2, ...; skip_queue stores them as
// <ref>-1, <ref>-2, .... The request is split again with the same code that
// split the original, and each leg is compared with the stored leg.
func (l *Blnk) matchSplitReference(ctx context.Context, request, want *model.Transaction, inBulk bool) (referenceMatch, error) {
	reference := want.Reference
	if stored, found, err := l.storedTransactionByRef(ctx, reference); err != nil {
		return referenceMatch{}, err
	} else if found {
		owner, _ := stored.MetaData[idempotencyOwnerKey].(string)
		return referenceMatch{found: true, owner: owner, diffs: []IdempotencyDifference{{
			Field: "sources/destinations", Stored: "not a split transaction", Requested: "a split transaction",
		}}}, nil
	}

	splitter := cloneIdempotencyRequest(want)
	if splitter.TransactionID == "" {
		splitter.TransactionID = "txn_idempotency_probe"
	}
	legs, err := splitter.SplitTransactionPrecise(ctx)
	if err != nil {
		// The create path reports an invalid split itself.
		return referenceMatch{}, nil
	}

	queuedRef := func(i int) string { return fmt.Sprintf("%s_%d", reference, i+1) }
	directRef := func(i int) string { return fmt.Sprintf("%s-%d", reference, i+1) }

	candidates := make([]string, 0, 2*len(legs)+2)
	for i := 0; i <= len(legs); i++ {
		candidates = append(candidates, queuedRef(i), directRef(i))
	}
	existing, err := l.datasource.GetExistingTransactionReferences(ctx, candidates)
	if err != nil {
		return referenceMatch{}, err
	}
	if len(existing) == 0 {
		// Leading zero shares may leave no overlap with the suffixes
		// requested by a shorter retry. PostgreSQL can check the full range.
		if lookup, ok := l.datasource.(interface {
			HasDirectSplit(context.Context, string) (bool, error)
		}); ok {
			found, err := lookup.HasDirectSplit(ctx, reference)
			if err != nil {
				return referenceMatch{}, err
			}
			if found {
				return referenceMatch{found: true, diffs: []IdempotencyDifference{{
					Field: "sources/destinations", Stored: "different paid split legs", Requested: strconv.Itoa(len(legs)) + " legs",
				}}}, nil
			}
		}
		return referenceMatch{}, nil
	}

	for _, scheme := range []struct {
		ref    func(int) string
		queued bool
	}{{queuedRef, true}, {directRef, false}} {
		match, ok, err := l.matchSplitLegs(ctx, request, want, legs, existing, scheme.ref, scheme.queued, inBulk)
		if err != nil || ok {
			return match, err
		}
	}
	return referenceMatch{}, nil
}

func (l *Blnk) matchSplitLegs(ctx context.Context, request, want *model.Transaction, legs []*model.Transaction, existing map[string]struct{}, legRef func(int) string, queued, inBulk bool) (referenceMatch, bool, error) {
	seen := false
	for i := 0; i <= len(legs); i++ {
		if _, ok := existing[legRef(i)]; ok {
			seen = true
			break
		}
	}
	if !seen {
		return referenceMatch{}, false, nil
	}

	match := referenceMatch{found: true}
	if _, extra := existing[legRef(len(legs))]; extra {
		match.diffs = append(match.diffs, IdempotencyDifference{
			Field: "sources/destinations", Stored: "more than " + strconv.Itoa(len(legs)) + " legs", Requested: strconv.Itoa(len(legs)) + " legs",
		})
		return match, true, nil
	}

	storedLegs := make([]*model.Transaction, len(legs))
	expected, recorded := 0, 0
	parent := ""
	for i, leg := range legs {
		// Direct posting omits rounded zero legs, and a queued atomic split
		// does the same. If a row does exist, compare it: a retry cannot
		// erase a previously paid leg.
		_, exists := existing[legRef(i)]
		if !exists && isZeroPreciseAmount(leg) && (!queued || want.Atomic) {
			continue
		}
		expected++
		if !exists {
			continue
		}
		stored, found, err := l.storedTransactionByRef(ctx, legRef(i))
		if err != nil {
			return referenceMatch{}, true, err
		}
		if !found {
			continue
		}
		recorded++
		storedLegs[i] = stored
		if owner, _ := stored.MetaData[idempotencyOwnerKey].(string); recorded == 1 {
			match.owner = owner
		} else if owner != match.owner {
			// Legs of one split share one creator; mixed creators mean the
			// references are not one split. Show nothing to a key-bound caller.
			match.owner = mixedIdempotencyOwner
		}

		prefix := "legs[" + strconv.Itoa(i) + "]."
		if stored.ParentTransaction == "" {
			match.diffs = append(match.diffs, IdempotencyDifference{
				Field: prefix + "reference", Stored: "used by a transaction that is not a split leg", Requested: "a split leg",
			})
			continue
		}
		if diff, ok := referenceOwnerDifference(stored.ParentTransaction, stored.MetaData, inBulk, true); !ok {
			diff.Field = prefix + diff.Field
			match.diffs = append(match.diffs, diff)
			continue
		}
		if parent == "" {
			parent = stored.ParentTransaction
		} else if stored.ParentTransaction != parent {
			match.diffs = append(match.diffs, IdempotencyDifference{
				Field: prefix + "parent_transaction", Stored: stored.ParentTransaction, Requested: parent,
			})
		}
		if batch, _ := stored.MetaData["QUEUED_PARENT_TRANSACTION"].(string); inBulk && strings.HasPrefix(batch, "bulk_") {
			match.batchID = batch
		}

		expectedLeg := cloneIdempotencyRequest(leg)
		diffs, err := l.compareStoredTransaction(ctx, expectedLeg, stored, !inBulk, prefix)
		if err != nil {
			return referenceMatch{}, true, err
		}
		match.diffs = append(match.diffs, diffs...)
	}

	if len(match.diffs) > 0 {
		return match, true, nil
	}
	if recorded < expected {
		match.incomplete = fmt.Sprintf("%d of %d split legs recorded", recorded, expected)
		return match, true, nil
	}
	if !queued {
		// A zero share can leave a gap before another paid leg. Checking
		// just the next suffix cannot detect a shortened retry in that case.
		extra, err := l.datasource.GetTransactionsByParent(ctx, parent, 1, int64(recorded))
		if err != nil {
			return referenceMatch{}, true, err
		}
		if len(extra) != 0 {
			match.diffs = append(match.diffs, IdempotencyDifference{
				Field: "sources/destinations", Stored: "more than " + strconv.Itoa(recorded) + " paid legs", Requested: strconv.Itoa(recorded) + " paid legs",
			})
			return match, true, nil
		}
	}
	match.replay = replayFromSplitLegs(request, legs, storedLegs, parent, queued, match.batchID)
	return match, true, nil
}

// compareStoredTransaction lists the money-affecting fields where want and the
// stored transaction differ. Field names are prefixed with prefix.
func (l *Blnk) compareStoredTransaction(ctx context.Context, want, stored *model.Transaction, compareAtomic bool, prefix string) ([]IdempotencyDifference, error) {
	var diffs []IdempotencyDifference
	add := func(field, storedValue, requested string) {
		if storedValue != requested {
			diffs = append(diffs, IdempotencyDifference{Field: prefix + field, Stored: storedValue, Requested: requested})
		}
	}

	add("precise_amount", bigIntString(stored.PreciseAmount), bigIntString(want.PreciseAmount))
	add("precision", formatFloat(stored.Precision), formatFloat(want.Precision))
	add("currency", stored.Currency, want.Currency)

	for _, side := range []struct {
		field, requested, stored string
	}{
		{"source", want.Source, stored.Source},
		{"destination", want.Destination, stored.Destination},
	} {
		same, err := l.sameBalance(side.requested, side.stored, want.Currency)
		if err != nil {
			return nil, err
		}
		if !same {
			diffs = append(diffs, IdempotencyDifference{Field: prefix + side.field, Stored: side.stored, Requested: side.requested})
		}
	}

	storedInflight := metaBool(stored.MetaData, "inflight") || stored.Status == StatusInflight
	add("inflight", strconv.FormatBool(storedInflight), strconv.FormatBool(want.Inflight))
	add("allow_overdraft", strconv.FormatBool(metaBool(stored.MetaData, "allow_overdraft")), strconv.FormatBool(want.AllowOverdraft))
	// A positive limit permits a bounded overdraft on its own. A negative
	// limit with allow_overdraft set must remain distinct from unlimited.
	add("overdraft_limit", formatFloat(metaFloat(stored.MetaData, "overdraft_limit")), formatFloat(want.OverdraftLimit))
	// Direct bulk posts do not persist the batch's atomic flag.
	if compareAtomic || stored.Status == StatusQueued || stored.Status == StatusScheduled {
		add("atomic", strconv.FormatBool(metaBool(stored.MetaData, "atomic")), strconv.FormatBool(want.Atomic))
	}

	add("scheduled_for", idempotencyTime(stored.ScheduledFor), idempotencyTime(want.ScheduledFor))
	if want.EffectiveDate != nil {
		storedDate := "none"
		if stored.EffectiveDate != nil {
			storedDate = idempotencyTime(*stored.EffectiveDate)
		}
		add("effective_date", storedDate, idempotencyTime(*want.EffectiveDate))
	}

	for _, key := range idempotencyLineageMetadataKeys {
		got, requested := metaJSON(stored.MetaData, key), metaJSON(want.MetaData, key)
		if key == LineageFundAllocation && got != "none" {
			original, err := l.originalFundAllocation(ctx, stored.TransactionID, got, requested)
			if err != nil {
				return nil, err
			}
			got = original
		}
		add("meta_data."+key, got, requested)
	}
	return diffs, nil
}

// A debit worker writes the actual allocations back to the transaction.
// Compare the input captured at posting, even after the worker finishes.
func (l *Blnk) originalFundAllocation(ctx context.Context, id, stored, requested string) (string, error) {
	entry, err := l.datasource.GetOutboxByTransactionID(ctx, id)
	if err != nil {
		return "", err
	}
	if entry == nil || (entry.LineageType != model.LineageTypeDebit && entry.LineageType != model.LineageTypeBoth) {
		return stored, nil
	}
	var payload LineageOutboxPayload
	if err := json.Unmarshal(entry.Payload, &payload); err != nil {
		return "", fmt.Errorf("read original lineage allocation: %w", err)
	}
	if payload.RequestedAllocation != "" {
		return payload.RequestedAllocation, nil
	}
	// Completed legacy debits retained only the computed allocation.
	if requested == "none" && entry.Status == model.OutboxStatusCompleted {
		return "none", nil
	}
	return stored, nil
}

// sameBalance reports whether a requested source or destination names the
// stored balance. An @indicator matches the balance it resolves to; it is
// looked up, never created.
func (l *Blnk) sameBalance(requested, storedID, currency string) (bool, error) {
	if requested == storedID {
		return true, nil
	}
	if !strings.HasPrefix(requested, "@") {
		return false, nil
	}
	balance, err := l.datasource.GetBalanceByIndicator(requested, currency)
	if err != nil {
		if isBalanceIndicatorNotFound(err, requested) || isTransactionLookupNotFound(err, "") {
			return false, nil
		}
		return false, err
	}
	return balance != nil && balance.BalanceID == storedID, nil
}

// replayFromStored is the response to a matching retry of a non-split
// transaction: the stored transaction, with the flags the first response
// carried restored from metadata.
func replayFromStored(request, stored *model.Transaction) *model.Transaction {
	replay := *stored
	replay.Inflight = metaBool(stored.MetaData, "inflight") || stored.Status == StatusInflight
	replay.AllowOverdraft = metaBool(stored.MetaData, "allow_overdraft")
	replay.OverdraftLimit = metaFloat(stored.MetaData, "overdraft_limit")
	replay.Atomic = metaBool(stored.MetaData, "atomic")
	replay.SkipQueue = request.SkipQueue
	replay.InflightExpiryDate = request.InflightExpiryDate
	replay.InflightCommitDate = request.InflightCommitDate
	return &replay
}

// replayFromSplitLegs rebuilds the response a split create returned. The
// split itself has no row; its id is the legs' parent and its legs are linked
// from the distributions.
func replayFromSplitLegs(request *model.Transaction, legs, storedLegs []*model.Transaction, parent string, queued bool, batchID string) *model.Transaction {
	replay := cloneIdempotencyRequest(request)
	replay.TransactionID = parent
	setTransactionMetadata(replay)

	var first *model.Transaction
	for _, leg := range storedLegs {
		if leg != nil {
			first = leg
			break
		}
	}
	if first != nil {
		replay.CreatedAt = first.CreatedAt
		replay.ScheduledFor = first.ScheduledFor
		if first.EffectiveDate != nil {
			effective := *first.EffectiveDate
			replay.EffectiveDate = &effective
		}
	}

	switch {
	case queued:
		replay.Status = StatusQueued
		if !replay.ScheduledFor.IsZero() {
			replay.Status = StatusScheduled
		}
		replay.MetaData["QUEUED_PARENT_TRANSACTION"] = parent
		if batchID != "" {
			replay.MetaData["QUEUED_PARENT_TRANSACTION"] = batchID
		}
	case replay.Inflight:
		replay.Status = StatusInflight
	default:
		replay.Status = StatusApplied
	}

	for i, leg := range legs {
		if storedLegs[i] == nil {
			continue
		}
		id := storedLegs[i].TransactionID
		for j := range replay.Sources {
			if replay.Sources[j].Identifier == leg.Source {
				replay.Sources[j].TransactionID = id
			}
		}
		for j := range replay.Destinations {
			if replay.Destinations[j].Identifier == leg.Destination {
				replay.Destinations[j].TransactionID = id
			}
		}
	}
	return replay
}

// cloneIdempotencyRequest deep-copies the parts of a transaction that matching
// and the create path mutate.
func cloneIdempotencyRequest(t *model.Transaction) *model.Transaction {
	return t.Clone()
}

func metaBool(meta map[string]interface{}, key string) bool {
	v, _ := meta[key].(bool)
	return v
}

func metaFloat(meta map[string]interface{}, key string) float64 {
	switch v := meta[key].(type) {
	case float64:
		return v
	case int:
		return float64(v)
	case json.Number:
		f, _ := v.Float64()
		return f
	}
	return 0
}

func metaJSON(meta map[string]interface{}, key string) string {
	v, ok := meta[key]
	if !ok || v == nil {
		return "none"
	}
	encoded, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprint(v)
	}
	return string(encoded)
}

func bigIntString(v *big.Int) string {
	if v == nil {
		return "0"
	}
	return v.String()
}

func formatFloat(v float64) string {
	return strconv.FormatFloat(v, 'f', -1, 64)
}

// PostgreSQL rounds fractional seconds to the nearest microsecond, with
// half-microsecond ties going to the even value. Match that on both paths.
func idempotencyTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	us := math.RoundToEven(float64(t.Nanosecond()) / 1000)
	return t.UTC().Truncate(time.Second).Add(time.Duration(us) * time.Microsecond).Format(time.RFC3339Nano)
}

// Bulk batches
//
// A bulk request has no reference of its own; its items do. A retry is
// recognised by its item references: when every item is recorded with the
// same money movement in one batch, the retry gets that batch back. While the
// first request is still running, a Redis claim on the item references points
// retries at its batch, so two identical requests never start two batches.

type bulkMatchState int

const (
	bulkMatchNone bulkMatchState = iota
	bulkMatchComplete
	bulkMatchPartial
	bulkMatchConflict
)

type bulkMatch struct {
	state   bulkMatchState
	batchID string
	err     error
}

// CreateBulkTransactionsIdempotent creates a batch like CreateBulkTransactions,
// but a retry whose items are already recorded with the same money movement in
// one batch returns that batch and replayed=true. A retry whose items differ
// fails with TXN_IDEMPOTENCY_CONFLICT.
//
// Bulk items do not record the API key that created them, so only a caller
// that may read every transaction gets a bulk replay or conflict detail.
// Others get the plain duplicate-reference error.
func (l *Blnk) CreateBulkTransactionsIdempotent(ctx context.Context, req *model.BulkTransactionRequest, access IdempotencyAccess) (*model.BulkTransactionResult, bool, error) {
	ctx, span := tracer.Start(ctx, "Blnk.CreateBulkTransactionsIdempotent")
	defer span.End()

	// Validate the caller's own references before choosing the replay or
	// write-only path. One reference cannot identify two payments.
	complete, err := validateBulkReferences(req)
	if err != nil {
		return nil, false, err
	}
	if !complete || !access.ReadAll || !l.idempotentReplayEnabled() {
		result, err := l.CreateBulkTransactions(ctx, req)
		return result, false, err
	}

	requests := bulkIdempotencyRequests(req)
	batchID := model.GenerateUUIDWithSuffix("bulk")
	fingerprint := bulkFingerprint(req, requests)
	claimKey := bulkIdempotencyClaimKey(requests)
	claimValue := batchID + "|" + fingerprint

	claimed, existing := l.claimBulkReferences(ctx, claimKey, claimValue)
	if !claimed {
		existingBatch, existingFingerprint, _ := strings.Cut(existing, "|")
		if req.RunAsync && existingFingerprint == fingerprint {
			return l.replayBulk(ctx, req, existingBatch)
		}
		match := l.awaitBulkMatch(ctx, requests, bulkIdempotencyWaitTimeout, claimKey)
		switch match.state {
		case bulkMatchComplete:
			return l.replayBulk(ctx, req, match.batchID)
		case bulkMatchConflict, bulkMatchPartial:
			return nil, false, match.err
		}
		// The claim's request failed before recording anything. Run this one.
		claimed, _ = l.claimBulkReferences(ctx, claimKey, claimValue)
		if !claimed {
			return nil, false, newIdempotencyIncompleteError(requests[0].Reference, "another bulk request with these references is still running")
		}
	}

	match := l.matchBulk(ctx, requests)
	switch match.state {
	case bulkMatchComplete:
		l.releaseBulkClaim(ctx, claimKey, claimValue)
		return l.replayBulk(ctx, req, match.batchID)
	case bulkMatchConflict, bulkMatchPartial:
		l.releaseBulkClaim(ctx, claimKey, claimValue)
		return nil, false, match.err
	}

	result, err := l.createBulkTransactions(ctx, req, batchID, func() {
		l.releaseBulkClaim(context.WithoutCancel(ctx), claimKey, claimValue)
	})
	return result, false, err
}

// validateBulkReferences reports whether every item has an idempotency key.
// Reject repeats before any debit or claim, even for non-atomic batches.
func validateBulkReferences(req *model.BulkTransactionRequest) (bool, error) {
	if req == nil || len(req.Transactions) == 0 {
		return false, nil
	}
	seen := make(map[string]struct{}, len(req.Transactions))
	complete := true
	for _, txn := range req.Transactions {
		if txn == nil || txn.Reference == "" {
			complete = false
			continue
		}
		if _, duplicate := seen[txn.Reference]; duplicate {
			return false, newDuplicateReferenceError(txn.Reference)
		}
		seen[txn.Reference] = struct{}{}
	}
	return complete, nil
}

// bulkIdempotencyRequests copies the items with the batch-level flags the
// batch applies to each of them.
func bulkIdempotencyRequests(req *model.BulkTransactionRequest) []*model.Transaction {
	requests := make([]*model.Transaction, len(req.Transactions))
	for i, txn := range req.Transactions {
		item := cloneIdempotencyRequest(txn)
		item.Inflight = req.Inflight
		item.SkipQueue = req.SkipQueue
		item.Atomic = req.Atomic || item.Atomic
		requests[i] = item
	}
	return requests
}

func (l *Blnk) replayBulk(ctx context.Context, req *model.BulkTransactionRequest, batchID string) (*model.BulkTransactionResult, bool, error) {
	// Acceptance rows and the Redis claim outlive a worker's rejection.
	// A durable rejection means the atomic batch cannot succeed.
	if req.Atomic || slices.ContainsFunc(req.Transactions, func(txn *model.Transaction) bool { return txn.Atomic }) {
		rejected, err := l.datasource.BatchHasRejectedTransaction(ctx, batchID)
		if err != nil {
			return nil, false, err
		}
		if rejected {
			return &model.BulkTransactionResult{BatchID: batchID, Status: "failed", Error: ErrAtomicBatchFailed.Error()}, true, ErrAtomicBatchFailed
		}
	}
	if req.RunAsync {
		return &model.BulkTransactionResult{BatchID: batchID, Status: "processing"}, true, nil
	}
	status := "inflight"
	if !req.Inflight {
		status = "applied"
	}
	return &model.BulkTransactionResult{BatchID: batchID, Status: status, TransactionCount: len(req.Transactions)}, true, nil
}

// bulkIdempotencyClaimKey identifies a bulk request by its item references.
func bulkIdempotencyClaimKey(requests []*model.Transaction) string {
	h := sha256.New()
	for _, item := range requests {
		h.Write([]byte(item.Reference))
		h.Write([]byte{0})
	}
	return bulkIdempotencyClaimPrefix + hex.EncodeToString(h.Sum(nil))
}

// bulkFingerprint hashes the money-affecting fields of a bulk request as sent,
// so a concurrent retry can tell whether it repeats the claimed request.
func bulkFingerprint(req *model.BulkTransactionRequest, requests []*model.Transaction) string {
	type item struct {
		Reference      string               `json:"r"`
		Precise        string               `json:"p"`
		Precision      float64              `json:"pr"`
		Currency       string               `json:"c"`
		Source         string               `json:"s"`
		Destination    string               `json:"d"`
		AllowOverdraft bool                 `json:"o"`
		OverdraftLimit float64              `json:"ol"`
		Atomic         bool                 `json:"atomic,omitempty"`
		Sources        []model.Distribution `json:"ss"`
		Destinations   []model.Distribution `json:"ds"`
		EffectiveDate  string               `json:"e"`
		ScheduledFor   string               `json:"scheduled_for,omitempty"`
		Lineage        []string             `json:"l"`
	}
	items := make([]item, len(requests))
	for i, request := range requests {
		want := cloneIdempotencyRequest(request)
		want.PreciseAmount = model.ApplyPrecision(want)
		it := item{
			Reference: want.Reference, Precise: bigIntString(want.PreciseAmount), Precision: want.Precision,
			Currency: want.Currency, Source: want.Source, Destination: want.Destination,
			AllowOverdraft: want.AllowOverdraft, OverdraftLimit: want.OverdraftLimit,
			Atomic:  want.Atomic,
			Sources: want.Sources, Destinations: want.Destinations,
			ScheduledFor: idempotencyTime(want.ScheduledFor),
		}
		if want.EffectiveDate != nil {
			it.EffectiveDate = idempotencyTime(*want.EffectiveDate)
		}
		for _, key := range idempotencyLineageMetadataKeys {
			it.Lineage = append(it.Lineage, metaJSON(want.MetaData, key))
		}
		items[i] = it
	}
	encoded, _ := json.Marshal(struct {
		Inflight bool   `json:"i"`
		Atomic   bool   `json:"a"`
		Items    []item `json:"t"`
	}{req.Inflight, req.Atomic, items})
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:])
}

// claimBulkReferences records that this request owns its item references.
// It returns false and the current owner's value when another request holds
// the claim. Without Redis it claims nothing and lets the stored items decide.
func (l *Blnk) claimBulkReferences(ctx context.Context, key, value string) (bool, string) {
	if l.redis == nil {
		return true, ""
	}
	ok, err := l.redis.SetNX(ctx, key, value, bulkIdempotencyClaimTTL).Result()
	if err != nil {
		logrus.WithError(err).Warn("failed to claim bulk references; relying on stored items")
		return true, ""
	}
	if ok {
		return true, ""
	}
	existing, err := l.redis.Get(ctx, key).Result()
	if err != nil {
		// The claim expired or was released in between.
		ok, err = l.redis.SetNX(ctx, key, value, bulkIdempotencyClaimTTL).Result()
		if err != nil || ok {
			return true, ""
		}
		existing, _ = l.redis.Get(ctx, key).Result()
	}
	return false, existing
}

// bulkClaimHeld reports whether a request still holds the claim on key.
func (l *Blnk) bulkClaimHeld(ctx context.Context, key string) bool {
	if l.redis == nil {
		return false
	}
	n, err := l.redis.Exists(ctx, key).Result()
	return err != nil || n > 0
}

// releaseBulkClaim drops this request's claim, leaving another request's
// claim alone.
func (l *Blnk) releaseBulkClaim(ctx context.Context, key, value string) {
	if l.redis == nil {
		return
	}
	const script = `if redis.call("GET", KEYS[1]) == ARGV[1] then return redis.call("DEL", KEYS[1]) end return 0`
	if err := l.redis.Eval(ctx, script, []string{key}, value).Err(); err != nil {
		logrus.WithError(err).WithField("key", key).Warn("failed to release bulk idempotency claim")
	}
}

// awaitBulkMatch waits up to timeout for the batch that holds claimKey to
// finish recording its items. It stops early once the claim is released with
// nothing recorded, which means that batch failed.
func (l *Blnk) awaitBulkMatch(ctx context.Context, requests []*model.Transaction, timeout time.Duration, claimKey string) bulkMatch {
	deadline := time.Now().Add(timeout)
	for {
		match := l.matchBulk(ctx, requests)
		if match.state == bulkMatchComplete || match.state == bulkMatchConflict || !time.Now().Before(deadline) {
			return match
		}
		if match.state == bulkMatchNone && !l.bulkClaimHeld(ctx, claimKey) {
			return match
		}
		select {
		case <-ctx.Done():
			return match
		case <-time.After(10 * idempotencyPollInterval):
		}
	}
}

// matchBulk compares the items of a bulk request with what is recorded under
// their references.
func (l *Blnk) matchBulk(ctx context.Context, requests []*model.Transaction) bulkMatch {
	reference := requests[0].Reference

	// One query answers the common case of a first attempt. A split has
	// no parent row and can have any number of leading zero shares, so
	// always use the full split lookup for those items.
	candidates := make([]string, 0, len(requests))
	hasSplit := false
	for _, item := range requests {
		candidates = append(candidates, item.Reference)
		hasSplit = hasSplit || len(item.Sources) > 0 || len(item.Destinations) > 0
	}
	existing, err := l.datasource.GetExistingTransactionReferences(ctx, candidates)
	if err != nil {
		return bulkMatch{state: bulkMatchConflict, err: err}
	}
	if len(existing) == 0 && !hasSplit {
		return bulkMatch{state: bulkMatchNone}
	}

	var diffs []IdempotencyDifference
	found, batchID, incomplete := 0, "", ""
	for i, item := range requests {
		if len(existing) == 0 && len(item.Sources) == 0 && len(item.Destinations) == 0 {
			continue
		}
		match, err := l.matchReference(ctx, item, true)
		if err != nil {
			return bulkMatch{state: bulkMatchConflict, err: err}
		}
		if !match.found {
			continue
		}
		found++
		prefix := "transactions[" + strconv.Itoa(i) + "]."
		for _, d := range match.diffs {
			d.Field = prefix + d.Field
			diffs = append(diffs, d)
		}
		if match.incomplete != "" {
			incomplete = prefix + " " + match.incomplete
		}
		if match.batchID != "" {
			if batchID == "" {
				batchID = match.batchID
			} else if match.batchID != batchID {
				diffs = append(diffs, IdempotencyDifference{Field: prefix + "batch_id", Stored: match.batchID, Requested: batchID})
			}
		}
	}

	switch {
	case found == 0:
		return bulkMatch{state: bulkMatchNone}
	case len(diffs) > 0:
		return bulkMatch{state: bulkMatchConflict, err: newIdempotencyConflictError(reference, diffs)}
	case found < len(requests):
		return bulkMatch{state: bulkMatchPartial, batchID: batchID, err: newIdempotencyIncompleteError(reference,
			fmt.Sprintf("%d of %d bulk items recorded", found, len(requests)))}
	case incomplete != "":
		return bulkMatch{state: bulkMatchPartial, batchID: batchID, err: newIdempotencyIncompleteError(reference, strings.TrimSpace(incomplete))}
	case batchID == "":
		return bulkMatch{state: bulkMatchConflict, err: newIdempotencyConflictError(reference, []IdempotencyDifference{{
			Field: "batch_id", Stored: "unknown", Requested: "one batch",
		}})}
	}
	return bulkMatch{state: bulkMatchComplete, batchID: batchID}
}
