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
	"strings"
	"sync"

	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/internal/apierror"
	"github.com/blnkfinance/blnk/internal/metrics"
	"github.com/blnkfinance/blnk/model"
	"github.com/lib/pq"
	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel/attribute"
	"golang.org/x/sync/semaphore"
)

// The accept path
//
// A queued transaction is saved as QUEUED before the API answers (#425), so
// every round trip on that path adds to the response time, and over a real
// network the round trips, not the database, set the accepted rate. The path
// keeps them few:
//
//   - The balances a request names are resolved through acceptBalanceCache.
//     A balance's id, indicator and currency never change and balances are
//     never deleted, so once seen, a balance needs no read on later requests.
//     The amounts are not cached; the worker reads them when it applies.
//   - Missing @indicator balances are created with one INSERT ... ON CONFLICT
//     DO NOTHING instead of a read, an insert and a second read for each.
//     Concurrent requests share that INSERT (indicatorCreateBatcher).
//   - The QUEUED rows of concurrent requests are saved together by
//     queuedSaveBatcher: one multi-row INSERT and one commit for many
//     requests, each answered only after that commit.

// defaultQueuedSaveConcurrency, defaultQueuedSaveBatchSize and
// defaultQueuedSaveFlushers are used when the configuration leaves the
// matching BLNK_TRANSACTION_QUEUED_SAVE_* setting unset.
const (
	defaultQueuedSaveConcurrency = 100
	defaultQueuedSaveBatchSize   = 200
	defaultQueuedSaveFlushers    = 4
	// acceptBalanceCacheLimit bounds each acceptBalanceCache map. Reaching it
	// clears the map, which only costs a read per balance on later requests.
	acceptBalanceCacheLimit = 200000
)

// queuedSaveSettings returns the accept-path limits from the configuration.
func queuedSaveSettings(cfg *config.Configuration) (concurrency, batchSize, flushers int) {
	concurrency, batchSize, flushers = defaultQueuedSaveConcurrency, defaultQueuedSaveBatchSize, defaultQueuedSaveFlushers
	if cfg == nil {
		return
	}
	if cfg.Transaction.QueuedSaveConcurrency > 0 {
		concurrency = cfg.Transaction.QueuedSaveConcurrency
	}
	if cfg.Transaction.QueuedSaveBatchSize > 0 {
		batchSize = cfg.Transaction.QueuedSaveBatchSize
	}
	if cfg.Transaction.QueuedSaveFlushers > 0 {
		flushers = cfg.Transaction.QueuedSaveFlushers
	}
	return
}

// queuedSaveSemaphore bounds concurrent saves of queued transactions, so a
// burst of requests cannot take the whole connection pool from the rest of
// the server. The QUEUED rows themselves are written by at most
// BLNK_TRANSACTION_QUEUED_SAVE_FLUSHERS statements at a time, so this limit
// mostly sets how many requests can share one batch. BLNK_TRANSACTION_QUEUED_SAVE_CONCURRENCY sets it.
func (l *Blnk) queuedSaveSemaphore() *semaphore.Weighted {
	l.acceptInit.Do(l.initAcceptPath)
	return l.queuedSaveSem
}

func (l *Blnk) initAcceptPath() {
	concurrency, batchSize, flushers := queuedSaveSettings(l.config)
	l.queuedSaveSem = semaphore.NewWeighted(int64(concurrency))
	l.queuedSaves = &queuedSaveBatcher{maxBatch: batchSize, maxFlushers: flushers}
	l.indicatorCreates = &indicatorCreateBatcher{maxBatch: batchSize, maxFlushers: flushers, onCreated: l.balanceCreatedOnAccept}
}

// queuedTransactionBatchRecorder is implemented by a datasource that can
// save many transactions in one statement (database.Datasource).
type queuedTransactionBatchRecorder interface {
	RecordTransactions(ctx context.Context, txns []*model.Transaction) []error
}

// recordQueuedTransaction saves a QUEUED transaction and returns once it is
// committed. Concurrent calls share one INSERT when the datasource supports
// it and batching is on (BLNK_TRANSACTION_QUEUED_SAVE_BATCH_SIZE > 1).
func (l *Blnk) recordQueuedTransaction(ctx context.Context, txn *model.Transaction) (*model.Transaction, error) {
	l.acceptInit.Do(l.initAcceptPath)
	recorder, ok := l.datasource.(queuedTransactionBatchRecorder)
	if !ok || l.queuedSaves.maxBatch <= 1 {
		return l.datasource.RecordTransaction(ctx, txn)
	}
	if err := l.queuedSaves.save(recorder, txn); err != nil {
		return nil, err
	}
	return txn, nil
}

// queuedSaveBatcher is a group commit for QUEUED rows. A caller adds its row
// to pending and waits. Up to maxFlushers goroutines take up to maxBatch
// pending rows at a time and save them with one statement; a flusher exits
// when nothing is pending, so an idle server runs none. There is no timer:
// rows that arrive while a flush is running form the next batch, so a lone
// request is saved at once and batches grow only with load.
type queuedSaveBatcher struct {
	maxBatch    int
	maxFlushers int

	mu       sync.Mutex
	pending  []queuedSaveRequest
	flushers int
}

type queuedSaveRequest struct {
	txn  *model.Transaction
	done chan error
}

func (b *queuedSaveBatcher) save(recorder queuedTransactionBatchRecorder, txn *model.Transaction) error {
	req := queuedSaveRequest{txn: txn, done: make(chan error, 1)}
	b.mu.Lock()
	b.pending = append(b.pending, req)
	startFlusher := b.flushers < b.maxFlushers
	if startFlusher {
		b.flushers++
	}
	b.mu.Unlock()
	if startFlusher {
		go b.flush(recorder)
	}
	return <-req.done
}

func (b *queuedSaveBatcher) flush(recorder queuedTransactionBatchRecorder) {
	for {
		b.mu.Lock()
		if len(b.pending) == 0 {
			b.flushers--
			b.mu.Unlock()
			return
		}
		n := len(b.pending)
		if n > b.maxBatch {
			n = b.maxBatch
		}
		batch := make([]queuedSaveRequest, n)
		copy(batch, b.pending)
		b.pending = append(b.pending[:0], b.pending[n:]...)
		b.mu.Unlock()

		txns := make([]*model.Transaction, n)
		for i, req := range batch {
			txns[i] = req.txn
		}
		ctx, span := tracer.Start(context.Background(), "SaveQueuedTransactionBatch")
		span.SetAttributes(attribute.Int("batch.size", n))
		errs := recorder.RecordTransactions(ctx, txns)
		span.End()
		for i, req := range batch {
			var err error
			if i < len(errs) {
				err = errs[i]
			}
			req.done <- err
		}
	}
}

// indicatorBalanceBatchCreator is implemented by a datasource that can create
// the missing @indicator balances of many requests in one statement
// (database.Datasource).
type indicatorBalanceBatchCreator interface {
	CreateIndicatorBalancesForKeys(ctx context.Context, keys []database.IndicatorKey, ledgerID string) (map[database.IndicatorKey]*model.Balance, error)
}

// indicatorCreateBatcher is a group commit for new @indicator balances, the
// same way queuedSaveBatcher is for QUEUED rows: concurrent requests that
// name new indicators share one INSERT ... ON CONFLICT DO NOTHING and one
// commit, and each caller continues only after that commit.
type indicatorCreateBatcher struct {
	maxBatch    int
	maxFlushers int
	// onCreated runs once for each balance a flush created.
	onCreated func(*model.Balance)

	mu       sync.Mutex
	pending  []indicatorCreateRequest
	flushers int
}

type indicatorCreateRequest struct {
	keys []database.IndicatorKey
	done chan indicatorCreateResult
}

type indicatorCreateResult struct {
	created map[database.IndicatorKey]*model.Balance
	err     error
}

func (b *indicatorCreateBatcher) create(creator indicatorBalanceBatchCreator, keys []database.IndicatorKey) (map[database.IndicatorKey]*model.Balance, error) {
	req := indicatorCreateRequest{keys: keys, done: make(chan indicatorCreateResult, 1)}
	b.mu.Lock()
	b.pending = append(b.pending, req)
	startFlusher := b.flushers < b.maxFlushers
	if startFlusher {
		b.flushers++
	}
	b.mu.Unlock()
	if startFlusher {
		go b.flush(creator)
	}
	res := <-req.done
	return res.created, res.err
}

func (b *indicatorCreateBatcher) flush(creator indicatorBalanceBatchCreator) {
	for {
		b.mu.Lock()
		if len(b.pending) == 0 {
			b.flushers--
			b.mu.Unlock()
			return
		}
		n := len(b.pending)
		if n > b.maxBatch {
			n = b.maxBatch
		}
		batch := make([]indicatorCreateRequest, n)
		copy(batch, b.pending)
		b.pending = append(b.pending[:0], b.pending[n:]...)
		b.mu.Unlock()

		var keys []database.IndicatorKey
		for _, req := range batch {
			keys = append(keys, req.keys...)
		}
		ctx, span := tracer.Start(context.Background(), "CreateIndicatorBalanceBatch")
		span.SetAttributes(attribute.Int("batch.size", n))
		created, err := creator.CreateIndicatorBalancesForKeys(ctx, keys, GeneralLedgerID)
		span.End()
		if err != nil && n > 1 {
			// Retry each request on its own, so one bad request gets its own
			// error and the others are not failed with it.
			for _, req := range batch {
				own, ownErr := creator.CreateIndicatorBalancesForKeys(context.Background(), req.keys, GeneralLedgerID)
				b.created(own)
				req.done <- indicatorCreateResult{created: own, err: ownErr}
			}
			continue
		}
		b.created(created)
		for _, req := range batch {
			req.done <- indicatorCreateResult{created: created, err: err}
		}
	}
}

func (b *indicatorCreateBatcher) created(created map[database.IndicatorKey]*model.Balance) {
	if b.onCreated == nil {
		return
	}
	for _, balance := range created {
		b.onCreated(balance)
	}
}

// acceptBalanceCache remembers balances the accept path has already resolved:
// @indicator+currency to balance, and balance id to balance. Only the id,
// indicator, currency and ledger are kept, which never change.
type acceptBalanceCache struct {
	mu          sync.RWMutex
	byIndicator map[string]model.Balance
	byID        map[string]model.Balance
}

func acceptIndicatorKey(indicator, currency string) string {
	return indicator + "\x00" + currency
}

func (c *acceptBalanceCache) get(identifier, currency string) (*model.Balance, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var (
		b  model.Balance
		ok bool
	)
	if strings.HasPrefix(identifier, "@") {
		b, ok = c.byIndicator[acceptIndicatorKey(identifier, currency)]
	} else {
		b, ok = c.byID[identifier]
	}
	if !ok {
		return nil, false
	}
	return &b, true
}

func (c *acceptBalanceCache) put(identifier string, balance *model.Balance) {
	if balance == nil || balance.BalanceID == "" {
		return
	}
	entry := model.Balance{BalanceID: balance.BalanceID, Indicator: balance.Indicator, Currency: balance.Currency, LedgerID: balance.LedgerID}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.byIndicator == nil || len(c.byIndicator) >= acceptBalanceCacheLimit {
		c.byIndicator = make(map[string]model.Balance)
	}
	if c.byID == nil || len(c.byID) >= acceptBalanceCacheLimit {
		c.byID = make(map[string]model.Balance)
	}
	if strings.HasPrefix(identifier, "@") {
		c.byIndicator[acceptIndicatorKey(identifier, balance.Currency)] = entry
	}
	c.byID[balance.BalanceID] = entry
}

func (c *acceptBalanceCache) forget(ids ...string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, id := range ids {
		delete(c.byID, id)
		for k, b := range c.byIndicator {
			if b.BalanceID == id {
				delete(c.byIndicator, k)
			}
		}
	}
}

// acceptCacheCovers reports whether both balances of a plain transaction are
// already cached, so accepting it reads nothing and creates no balance.
func (l *Blnk) acceptCacheCovers(transaction *model.Transaction) bool {
	if transaction == nil || l.acceptBalanceCacheDisabled() || transaction.Source == "" || transaction.Destination == "" {
		return false
	}
	if _, ok := l.acceptBalances.get(transaction.Source, transaction.Currency); !ok {
		return false
	}
	_, ok := l.acceptBalances.get(transaction.Destination, transaction.Currency)
	return ok
}

// acceptBalanceCacheDisabled is true when queued checks are on: those need
// the queued amounts of each balance, read fresh on every request.
func (l *Blnk) acceptBalanceCacheDisabled() bool {
	return l.config != nil && l.config.Transaction.EnableQueuedChecks
}

// resolveQueuedSourceAndDestination resolves the source and destination of a
// transaction that is about to be saved as QUEUED. It gives the same answers
// and errors as getSourceAndDestination, but reads each balance at most once
// per process and creates a missing @indicator balance with one statement.
// Balances named by id are resolved first, so a currency mismatch or an
// unknown id is refused before any @indicator balance is created.
//
// The returned balances carry only id, indicator, currency and ledger.
func (l *Blnk) resolveQueuedSourceAndDestination(ctx context.Context, transaction *model.Transaction) (*model.Balance, *model.Balance, error) {
	if l.acceptBalanceCacheDisabled() {
		return l.getSourceAndDestination(ctx, transaction)
	}
	ctx, span := tracer.Start(ctx, "ResolveQueuedSourceAndDestination")
	defer span.End()

	var source, destination *model.Balance
	var err error
	sourceIsIndicator := strings.HasPrefix(transaction.Source, "@")
	destinationIsIndicator := strings.HasPrefix(transaction.Destination, "@")

	if !sourceIsIndicator {
		if source, err = l.acceptBalanceByID(transaction.Source); err != nil {
			span.RecordError(err)
			logrus.WithError(err).Error("source balance lookup failed")
			return nil, nil, err
		}
	}
	if !destinationIsIndicator {
		if destination, err = l.acceptBalanceByID(transaction.Destination); err != nil {
			span.RecordError(err)
			logrus.WithError(err).Error("destination balance lookup failed")
			return nil, nil, err
		}
	}

	// An @indicator resolves in the transaction's currency, so only balances
	// named by id can mismatch. Check them before creating any indicator.
	if err := checkTransactionCurrency(transaction, source, destination); err != nil {
		span.RecordError(err)
		return nil, nil, err
	}

	var indicators []string
	if sourceIsIndicator {
		indicators = append(indicators, transaction.Source)
	}
	if destinationIsIndicator {
		indicators = append(indicators, transaction.Destination)
	}
	if len(indicators) > 0 {
		resolved, err := l.acceptBalancesByIndicator(ctx, indicators, transaction.Currency)
		if err != nil {
			span.RecordError(err)
			logrus.WithError(err).Error("source/destination balance lookup failed")
			return nil, nil, err
		}
		if sourceIsIndicator {
			source = resolved[transaction.Source]
		}
		if destinationIsIndicator {
			destination = resolved[transaction.Destination]
		}
	}

	if err := checkTransactionCurrency(transaction, source, destination); err != nil {
		span.RecordError(err)
		return nil, nil, err
	}
	return source, destination, nil
}

func (l *Blnk) acceptBalanceByID(id string) (*model.Balance, error) {
	if b, ok := l.acceptBalances.get(id, ""); ok {
		return b, nil
	}
	balance, err := l.datasource.GetBalanceByIDLite(id)
	if err != nil {
		return nil, err
	}
	l.acceptBalances.put(id, balance)
	return balance, nil
}

// acceptBalancesByIndicator resolves @indicator balances in a currency. Cached
// ones cost nothing; the rest are created with INSERT ... ON CONFLICT DO
// NOTHING, shared with concurrent requests through indicatorCreateBatcher,
// and only those that already existed are read.
func (l *Blnk) acceptBalancesByIndicator(ctx context.Context, indicators []string, currency string) (map[string]*model.Balance, error) {
	l.acceptInit.Do(l.initAcceptPath)
	resolved := make(map[string]*model.Balance, len(indicators))
	var missing []database.IndicatorKey
	for _, indicator := range indicators {
		if b, ok := l.acceptBalances.get(indicator, currency); ok {
			resolved[indicator] = b
		} else {
			missing = append(missing, database.IndicatorKey{Indicator: indicator, Currency: currency})
		}
	}
	if len(missing) == 0 {
		return resolved, nil
	}

	creator, ok := l.datasource.(indicatorBalanceBatchCreator)
	if !ok {
		for _, key := range missing {
			balance, err := l.getOrCreateBalanceByIndicator(ctx, key.Indicator, currency)
			if err != nil {
				return nil, err
			}
			l.acceptBalances.put(key.Indicator, balance)
			resolved[key.Indicator] = balance
		}
		return resolved, nil
	}

	var created map[database.IndicatorKey]*model.Balance
	var err error
	if l.indicatorCreates.maxBatch > 1 {
		created, err = l.indicatorCreates.create(creator, missing)
	} else {
		created, err = creator.CreateIndicatorBalancesForKeys(ctx, missing, GeneralLedgerID)
		for _, balance := range created {
			l.balanceCreatedOnAccept(balance)
		}
	}
	if err != nil {
		return nil, err
	}
	for _, key := range missing {
		if _, done := resolved[key.Indicator]; done {
			continue
		}
		balance, ok := created[key]
		if !ok {
			if balance, err = l.datasource.GetBalanceByIndicator(key.Indicator, currency); err != nil {
				return nil, err
			}
		}
		l.acceptBalances.put(key.Indicator, balance)
		resolved[key.Indicator] = balance
	}
	return resolved, nil
}

// balanceCreatedOnAccept runs the usual follow-up of a new balance (search
// indexing, the balance.created webhook, the metric).
func (l *Blnk) balanceCreatedOnAccept(balance *model.Balance) {
	ctx := context.Background()
	l.postBalanceActions(ctx, balance)
	metrics.BalanceCreatedTotal.Add(ctx, 1)
}

// isMissingBalanceError reports whether saving a transaction failed because
// its source or destination balance row does not exist (a foreign key
// violation). The accept path then drops those balances from its cache and
// resolves them again, in case a cached balance was removed.
func isMissingBalanceError(err error) bool {
	var pqErr *pq.Error
	if errors.As(err, &pqErr) {
		return pqErr.Code == "23503"
	}
	var apiErr apierror.APIError
	if errors.As(err, &apiErr) {
		if inner, ok := apiErr.Details.(error); ok && errors.As(inner, &pqErr) {
			return pqErr.Code == "23503"
		}
	}
	var apiErrPtr *apierror.APIError
	if errors.As(err, &apiErrPtr) && apiErrPtr != nil {
		if inner, ok := apiErrPtr.Details.(error); ok && errors.As(inner, &pqErr) {
			return pqErr.Code == "23503"
		}
	}
	return false
}

// saveQueuedTransaction prepares a transaction (resolving its balances) and
// saves it as QUEUED. When the save fails because a cached balance no longer
// exists, it forgets those balances and tries once more with fresh reads.
func (l *Blnk) saveQueuedTransaction(ctx context.Context, transaction *model.Transaction) (*model.Transaction, error) {
	source, destination := transaction.Source, transaction.Destination
	prepared, err := l.prepareTransactionForQueue(ctx, transaction)
	if err != nil {
		return nil, err
	}
	persisted, err := l.recordQueuedTransaction(ctx, prepared)
	if err == nil || !isMissingBalanceError(err) || l.acceptBalanceCacheDisabled() {
		return persisted, err
	}
	l.acceptBalances.forget(prepared.Source, prepared.Destination)
	prepared.Source, prepared.Destination = source, destination
	if prepared, err = l.prepareTransactionForQueue(ctx, prepared); err != nil {
		return nil, err
	}
	return l.recordQueuedTransaction(ctx, prepared)
}
