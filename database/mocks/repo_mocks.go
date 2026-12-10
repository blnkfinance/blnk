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
package mocks

import (
	"context"
	"database/sql"
	"math/big"
	"time"

	"github.com/blnkfinance/blnk/internal/filter"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/mock"
)

// MockDataSource is a mock implementation of the IDataSource interface
type MockDataSource struct {
	mock.Mock
}

// Transaction methods

func (m *MockDataSource) RecordTransaction(ctx context.Context, txn *model.Transaction) (*model.Transaction, error) {
	args := m.Called(ctx, txn)
	return args.Get(0).(*model.Transaction), args.Error(1)
}

func (m *MockDataSource) RecordTransactionWithBalances(ctx context.Context, txn *model.Transaction, sourceBalance, destinationBalance *model.Balance) (*model.Transaction, error) {
	args := m.Called(ctx, txn, sourceBalance, destinationBalance)
	return args.Get(0).(*model.Transaction), args.Error(1)
}

func (m *MockDataSource) RecordTransactionWithBalancesAndOutbox(ctx context.Context, txn *model.Transaction, sourceBalance, destinationBalance *model.Balance, outbox *model.LineageOutbox) (*model.Transaction, error) {
	args := m.Called(ctx, txn, sourceBalance, destinationBalance, outbox)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*model.Transaction), args.Error(1)
}

func (m *MockDataSource) RecordTransactionsWithBalancesAndOutboxes(ctx context.Context, txns []*model.Transaction, sourceBalance, destinationBalance *model.Balance, outboxes []*model.LineageOutbox) ([]*model.Transaction, error) {
	args := m.Called(ctx, txns, sourceBalance, destinationBalance, outboxes)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]*model.Transaction), args.Error(1)
}

func (m *MockDataSource) RecordTransactionsWithBalanceSetAndOutboxes(ctx context.Context, txns []*model.Transaction, balances []*model.Balance, outboxes []*model.LineageOutbox) ([]*model.Transaction, error) {
	args := m.Called(ctx, txns, balances, outboxes)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]*model.Transaction), args.Error(1)
}

func (m *MockDataSource) GetTransaction(ctx context.Context, id string) (*model.Transaction, error) {
	args := m.Called(ctx, id)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*model.Transaction), args.Error(1)
}

func (m *MockDataSource) GetPendingAtomicBatchTransaction(ctx context.Context, batchID string) (*model.Transaction, error) {
	args := m.Called(ctx, batchID)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*model.Transaction), args.Error(1)
}

func (m *MockDataSource) IsParentTransactionVoid(ctx context.Context, parentID string) (bool, error) {
	args := m.Called(ctx, parentID)
	return args.Bool(0), args.Error(1)
}

func (m *MockDataSource) GetTransactionByRef(ctx context.Context, reference string) (model.Transaction, error) {
	args := m.Called(ctx, reference)
	return args.Get(0).(model.Transaction), args.Error(1)
}

func (m *MockDataSource) TransactionExistsByRef(ctx context.Context, reference string) (bool, error) {
	args := m.Called(ctx, reference)
	return args.Bool(0), args.Error(1)
}

func (m *MockDataSource) RefundAttemptOutcome(ctx context.Context, reference string) (bool, bool, error) {
	args := m.Called(ctx, reference)
	return args.Bool(0), args.Bool(1), args.Error(2)
}

func (m *MockDataSource) GetExistingTransactionReferences(ctx context.Context, references []string) (map[string]struct{}, error) {
	args := m.Called(ctx, references)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(map[string]struct{}), args.Error(1)
}

func (m *MockDataSource) GetAllTransactions(ctx context.Context, limit, offset int) ([]model.Transaction, error) {
	args := m.Called(limit, offset)
	return args.Get(0).([]model.Transaction), args.Error(1)
}

func (m *MockDataSource) GetAllTransactionsWithFilter(ctx context.Context, filters *filter.QueryFilterSet, limit, offset int) ([]model.Transaction, error) {
	args := m.Called(ctx, filters, limit, offset)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]model.Transaction), args.Error(1)
}

func (m *MockDataSource) GetAllTransactionsWithFilterAndOptions(ctx context.Context, filters *filter.QueryFilterSet, opts *filter.QueryOptions, limit, offset int) ([]model.Transaction, *int64, error) {
	args := m.Called(ctx, filters, opts, limit, offset)
	if args.Get(0) == nil {
		return nil, nil, args.Error(2)
	}
	var count *int64
	if args.Get(1) != nil {
		count = args.Get(1).(*int64)
	}
	return args.Get(0).([]model.Transaction), count, args.Error(2)
}

func (m *MockDataSource) GetTotalCommittedTransactions(ctx context.Context, parentID string) (*big.Int, error) {
	args := m.Called(ctx, parentID)
	return args.Get(0).(*big.Int), args.Error(1)
}

func (m *MockDataSource) GetTransactionsPaginated(ctx context.Context, id string, batchSize int, offset int64) ([]*model.Transaction, error) {
	args := m.Called(ctx, id, batchSize, offset)
	return args.Get(0).([]*model.Transaction), args.Error(1)
}

func (m *MockDataSource) GetInflightTransactionsByParentID(ctx context.Context, parentTransactionID string, batchSize int, offset int64) ([]*model.Transaction, error) {
	args := m.Called(ctx, parentTransactionID, batchSize, offset)
	return args.Get(0).([]*model.Transaction), args.Error(1)
}

func (m *MockDataSource) GetRefundableTransactionsByParentID(ctx context.Context, parentTransactionID string, batchSize int, offset int64) ([]*model.Transaction, error) {
	args := m.Called(ctx, parentTransactionID, batchSize, offset)
	return args.Get(0).([]*model.Transaction), args.Error(1)
}

func (m *MockDataSource) GroupTransactions(ctx context.Context, groupCriteria string, batchSize int, offset int64) (map[string][]*model.Transaction, error) {
	args := m.Called(ctx, groupCriteria, batchSize, offset)
	return args.Get(0).(map[string][]*model.Transaction), args.Error(1)
}

func (m *MockDataSource) GetTransactionsByParent(ctx context.Context, parentID string, limit int, offset int64) ([]*model.Transaction, error) {
	args := m.Called(ctx, parentID, limit, offset)
	return args.Get(0).([]*model.Transaction), args.Error(1)
}

func (m *MockDataSource) GetTransactionsByShadowFor(ctx context.Context, parentTransactionID string) ([]model.Transaction, error) {
	args := m.Called(ctx, parentTransactionID)
	return args.Get(0).([]model.Transaction), args.Error(1)
}

func (m *MockDataSource) GetStuckQueuedTransactions(ctx context.Context, threshold time.Duration, batchSize int) ([]*model.Transaction, error) {
	args := m.Called(ctx, threshold, batchSize)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]*model.Transaction), args.Error(1)
}

func (m *MockDataSource) BatchHasRejectedTransaction(ctx context.Context, batchID string) (bool, error) {
	args := m.Called(ctx, batchID)
	return args.Bool(0), args.Error(1)
}

func (m *MockDataSource) GetQueuedTransactionsForCoalescing(ctx context.Context, source, destination, currency, excludeTransactionID string, createdAtOrAfter time.Time, limit int) ([]*model.Transaction, error) {
	args := m.Called(ctx, source, destination, currency, excludeTransactionID, createdAtOrAfter, limit)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]*model.Transaction), args.Error(1)
}

func (m *MockDataSource) GetQueuedCoalescingState(ctx context.Context, parentID, source, destination, currency string, createdAtOrAfter time.Time) (bool, bool, error) {
	args := m.Called(ctx, parentID, source, destination, currency, createdAtOrAfter)
	return args.Bool(0), args.Bool(1), args.Error(2)
}

func (m *MockDataSource) GetAppliedQueuedParents(ctx context.Context, parentIDs []string) (map[string]struct{}, error) {
	args := m.Called(ctx, parentIDs)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(map[string]struct{}), args.Error(1)
}

func (m *MockDataSource) QueuedTransactionHasChild(ctx context.Context, transactionID string) (bool, error) {
	args := m.Called(ctx, transactionID)
	return args.Bool(0), args.Error(1)
}

func (m *MockDataSource) GetQueuedTransactionsForSourceCoalescing(ctx context.Context, source, currency, excludeTransactionID string, createdAtOrAfter time.Time, limit int) ([]*model.Transaction, error) {
	args := m.Called(ctx, source, currency, excludeTransactionID, createdAtOrAfter, limit)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]*model.Transaction), args.Error(1)
}

func (m *MockDataSource) GetQueuedTransactionsForDestinationCoalescing(ctx context.Context, destination, currency, excludeTransactionID string, createdAtOrAfter time.Time, limit int) ([]*model.Transaction, error) {
	args := m.Called(ctx, destination, currency, excludeTransactionID, createdAtOrAfter, limit)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]*model.Transaction), args.Error(1)
}

func (m *MockDataSource) CountQueuedTransactionsForPairLane(ctx context.Context, source, destination, currency, lane string) (int, error) {
	args := m.Called(ctx, source, destination, currency, lane)
	return args.Int(0), args.Error(1)
}

// Ledger methods

func (m *MockDataSource) CreateLedger(ledger model.Ledger) (model.Ledger, error) {
	args := m.Called(ledger)
	return args.Get(0).(model.Ledger), args.Error(1)
}

func (m *MockDataSource) GetAllLedgers(limit, offset int) ([]model.Ledger, error) {
	args := m.Called(limit, offset)
	return args.Get(0).([]model.Ledger), args.Error(1)
}

func (m *MockDataSource) GetAllLedgersWithFilter(ctx context.Context, filters *filter.QueryFilterSet, limit, offset int) ([]model.Ledger, error) {
	args := m.Called(ctx, filters, limit, offset)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]model.Ledger), args.Error(1)
}

func (m *MockDataSource) GetAllLedgersWithFilterAndOptions(ctx context.Context, filters *filter.QueryFilterSet, opts *filter.QueryOptions, limit, offset int) ([]model.Ledger, *int64, error) {
	args := m.Called(ctx, filters, opts, limit, offset)
	if args.Get(0) == nil {
		return nil, nil, args.Error(2)
	}
	var count *int64
	if args.Get(1) != nil {
		count = args.Get(1).(*int64)
	}
	return args.Get(0).([]model.Ledger), count, args.Error(2)
}

func (m *MockDataSource) GetLedgerByID(id string) (*model.Ledger, error) {
	args := m.Called(id)
	return args.Get(0).(*model.Ledger), args.Error(1)
}

func (m *MockDataSource) UpdateLedger(id, name string) (*model.Ledger, error) {
	args := m.Called(id, name)
	return args.Get(0).(*model.Ledger), args.Error(1)
}

// Metadata update methods
func (m *MockDataSource) UpdateLedgerMetadata(id string, metadata map[string]interface{}) (map[string]interface{}, error) {
	args := m.Called(id, metadata)
	if fn, ok := args.Get(0).(func(string, map[string]interface{}) (map[string]interface{}, error)); ok {
		return fn(id, metadata)
	}
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(map[string]interface{}), args.Error(1)
}

func (m *MockDataSource) UpdateTransactionMetadata(ctx context.Context, id string, metadata map[string]interface{}) error {
	args := m.Called(ctx, id, metadata)
	return args.Error(0)
}

func (m *MockDataSource) ListTransactionsByMetadataScope(ctx context.Context, scopeID string, limit int, offset int64) ([]*model.Transaction, error) {
	args := m.Called(ctx, scopeID, limit, offset)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]*model.Transaction), args.Error(1)
}

func (m *MockDataSource) UpdateBalanceMetadata(ctx context.Context, id string, metadata map[string]interface{}) error {
	args := m.Called(ctx, id, metadata)
	return args.Error(0)
}

func (m *MockDataSource) UpdateIdentityMetadata(id string, metadata map[string]interface{}) (map[string]interface{}, error) {
	args := m.Called(id, metadata)
	if fn, ok := args.Get(0).(func(string, map[string]interface{}) (map[string]interface{}, error)); ok {
		return fn(id, metadata)
	}
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(map[string]interface{}), args.Error(1)
}

// Balance methods

func (m *MockDataSource) CreateBalance(balance model.Balance) (model.Balance, error) {
	args := m.Called(balance)
	return args.Get(0).(model.Balance), args.Error(1)
}

func (m *MockDataSource) GetBalanceByID(id string, include []string, withQueued bool) (*model.Balance, error) {
	args := m.Called(id, include, withQueued)
	return args.Get(0).(*model.Balance), args.Error(1)
}

func (m *MockDataSource) GetBalanceByIDLite(id string) (*model.Balance, error) {
	args := m.Called(id)
	return args.Get(0).(*model.Balance), args.Error(1)
}

// GetBalancePairLite behaves like two GetBalanceByIDLite calls, source first,
// so tests that set up GetBalanceByIDLite expectations keep working.
func (m *MockDataSource) GetBalancePairLite(ctx context.Context, sourceID, destinationID string) (*model.Balance, *model.Balance, error) {
	source, err := m.GetBalanceByIDLite(sourceID)
	if err != nil {
		return nil, nil, err
	}
	destination, err := m.GetBalanceByIDLite(destinationID)
	if err != nil {
		return nil, nil, err
	}
	return source, destination, nil
}

func (m *MockDataSource) GetBalancesByIDsLite(ctx context.Context, ids []string) (map[string]*model.Balance, error) {
	args := m.Called(ctx, ids)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(map[string]*model.Balance), args.Error(1)
}

func (m *MockDataSource) GetAllBalances(limit, offset int) ([]model.Balance, error) {
	args := m.Called(limit, offset)
	return args.Get(0).([]model.Balance), args.Error(1)
}

func (m *MockDataSource) GetAllBalancesWithFilter(ctx context.Context, filters *filter.QueryFilterSet, limit, offset int) ([]model.Balance, error) {
	args := m.Called(ctx, filters, limit, offset)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]model.Balance), args.Error(1)
}

func (m *MockDataSource) GetAllBalancesWithFilterAndOptions(ctx context.Context, filters *filter.QueryFilterSet, opts *filter.QueryOptions, limit, offset int) ([]model.Balance, *int64, error) {
	args := m.Called(ctx, filters, opts, limit, offset)
	if args.Get(0) == nil {
		return nil, nil, args.Error(2)
	}
	var count *int64
	if args.Get(1) != nil {
		count = args.Get(1).(*int64)
	}
	return args.Get(0).([]model.Balance), count, args.Error(2)
}

func (m *MockDataSource) UpdateBalance(balance *model.Balance) error {
	args := m.Called(balance)
	return args.Error(0)
}

func (m *MockDataSource) GetBalanceByIndicator(indicator, currency string) (*model.Balance, error) {
	args := m.Called(indicator, currency)
	return args.Get(0).(*model.Balance), args.Error(1)
}

func (m *MockDataSource) UpdateBalances(ctx context.Context, sourceBalance, destinationBalance *model.Balance) error {
	args := m.Called(ctx, sourceBalance, destinationBalance)
	return args.Error(0)
}

func (m *MockDataSource) GetSourceDestination(sourceId, destinationId string) ([]*model.Balance, error) {
	args := m.Called(sourceId, destinationId)
	return args.Get(0).([]*model.Balance), args.Error(1)
}

func (m *MockDataSource) GetBalanceAtTime(ctx context.Context, balanceID string, targetTime time.Time, fromSource bool) (*model.Balance, error) {
	args := m.Called(ctx, balanceID, targetTime, fromSource)
	return args.Get(0).(*model.Balance), args.Error(1)
}

// Account methods

func (m *MockDataSource) CreateAccount(account model.Account) (model.Account, error) {
	args := m.Called(account)
	return args.Get(0).(model.Account), args.Error(1)
}

func (m *MockDataSource) GetAccountByID(id string, include []string) (*model.Account, error) {
	args := m.Called(id, include)
	return args.Get(0).(*model.Account), args.Error(1)
}

func (m *MockDataSource) GetAllAccounts() ([]model.Account, error) {
	args := m.Called()
	return args.Get(0).([]model.Account), args.Error(1)
}

func (m *MockDataSource) GetAllAccountsWithFilter(ctx context.Context, filters *filter.QueryFilterSet, limit, offset int) ([]model.Account, error) {
	args := m.Called(ctx, filters, limit, offset)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]model.Account), args.Error(1)
}

func (m *MockDataSource) GetAllAccountsWithFilterAndOptions(ctx context.Context, filters *filter.QueryFilterSet, opts *filter.QueryOptions, limit, offset int) ([]model.Account, *int64, error) {
	args := m.Called(ctx, filters, opts, limit, offset)
	if args.Get(0) == nil {
		return nil, nil, args.Error(2)
	}
	var count *int64
	if args.Get(1) != nil {
		count = args.Get(1).(*int64)
	}
	return args.Get(0).([]model.Account), count, args.Error(2)
}

func (m *MockDataSource) GetAccountByNumber(number string) (*model.Account, error) {
	args := m.Called(number)
	return args.Get(0).(*model.Account), args.Error(1)
}

func (m *MockDataSource) UpdateAccount(account *model.Account) error {
	args := m.Called(account)
	return args.Error(0)
}

func (m *MockDataSource) DeleteAccount(id string) error {
	args := m.Called(id)
	return args.Error(0)
}

// BalanceMonitor methods

func (m *MockDataSource) CreateMonitor(monitor model.BalanceMonitor) (model.BalanceMonitor, error) {
	args := m.Called(monitor)
	return args.Get(0).(model.BalanceMonitor), args.Error(1)
}

func (m *MockDataSource) GetMonitorByID(id string) (*model.BalanceMonitor, error) {
	args := m.Called(id)
	return args.Get(0).(*model.BalanceMonitor), args.Error(1)
}

func (m *MockDataSource) GetAllMonitors() ([]model.BalanceMonitor, error) {
	args := m.Called()
	return args.Get(0).([]model.BalanceMonitor), args.Error(1)
}

func (m *MockDataSource) GetBalanceMonitors(balanceID string) ([]model.BalanceMonitor, error) {
	args := m.Called(balanceID)
	return args.Get(0).([]model.BalanceMonitor), args.Error(1)
}

func (m *MockDataSource) UpdateMonitor(monitor *model.BalanceMonitor) error {
	args := m.Called(monitor)
	return args.Error(0)
}

func (m *MockDataSource) DeleteMonitor(id string) error {
	args := m.Called(id)
	return args.Error(0)
}

func (m *MockDataSource) TransitionMonitorState(ctx context.Context, monitorID, balanceID string, conditionMet bool, balanceVersion int64) (bool, error) {
	args := m.Called(ctx, monitorID, balanceID, conditionMet, balanceVersion)
	return args.Bool(0), args.Error(1)
}

func (m *MockDataSource) ReleaseMonitorState(ctx context.Context, monitorID, balanceID string, balanceVersion int64) error {
	args := m.Called(ctx, monitorID, balanceID, balanceVersion)
	return args.Error(0)
}

// Identity methods

func (m *MockDataSource) CreateIdentity(identity model.Identity) (model.Identity, error) {
	args := m.Called(identity)
	return args.Get(0).(model.Identity), args.Error(1)
}

func (m *MockDataSource) GetIdentityByID(id string) (*model.Identity, error) {
	args := m.Called(id)
	return args.Get(0).(*model.Identity), args.Error(1)
}

func (m *MockDataSource) GetAllIdentities() ([]model.Identity, error) {
	args := m.Called()
	return args.Get(0).([]model.Identity), args.Error(1)
}

func (m *MockDataSource) GetAllIdentitiesPaginated(limit, offset int) ([]model.Identity, error) {
	args := m.Called(limit, offset)
	return args.Get(0).([]model.Identity), args.Error(1)
}

func (m *MockDataSource) GetAllIdentitiesWithFilter(ctx context.Context, filters *filter.QueryFilterSet, limit, offset int) ([]model.Identity, error) {
	args := m.Called(ctx, filters, limit, offset)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]model.Identity), args.Error(1)
}

func (m *MockDataSource) GetAllIdentitiesWithFilterAndOptions(ctx context.Context, filters *filter.QueryFilterSet, opts *filter.QueryOptions, limit, offset int) ([]model.Identity, *int64, error) {
	args := m.Called(ctx, filters, opts, limit, offset)
	if args.Get(0) == nil {
		return nil, nil, args.Error(2)
	}
	var count *int64
	if args.Get(1) != nil {
		count = args.Get(1).(*int64)
	}
	return args.Get(0).([]model.Identity), count, args.Error(2)
}

func (m *MockDataSource) UpdateIdentity(identity *model.Identity) error {
	args := m.Called(identity)
	return args.Error(0)
}

func (m *MockDataSource) DeleteIdentity(id string) error {
	args := m.Called(id)
	return args.Error(0)
}

// Reconciliation methods

func (m *MockDataSource) RecordReconciliation(ctx context.Context, rec *model.Reconciliation) error {
	args := m.Called(ctx, rec)
	return args.Error(0)
}

func (m *MockDataSource) ListUnmatchedExternal(ctx context.Context, id string, after int64, limit int) ([]model.UnmatchedExternalTransaction, error) {
	args := m.Called(ctx, id, after, limit)
	items, _ := args.Get(0).([]model.UnmatchedExternalTransaction)
	return items, args.Error(1)
}

func (m *MockDataSource) GetReconciliation(ctx context.Context, id string) (*model.Reconciliation, error) {
	args := m.Called(ctx, id)
	return args.Get(0).(*model.Reconciliation), args.Error(1)
}

func (m *MockDataSource) CompleteReconciliationResults(ctx context.Context, id string, matchedCount, unmatchedCount int) error {
	return m.Called(ctx, id, matchedCount, unmatchedCount).Error(0)
}

func (m *MockDataSource) UpdateReconciliationStatus(ctx context.Context, id string, status string, matchedCount, unmatchedCount int) error {
	args := m.Called(ctx, id, status, matchedCount, unmatchedCount)
	return args.Error(0)
}

func (m *MockDataSource) GetReconciliationsByUploadID(ctx context.Context, uploadID string) ([]*model.Reconciliation, error) {
	args := m.Called(ctx, uploadID)
	return args.Get(0).([]*model.Reconciliation), args.Error(1)
}

func (m *MockDataSource) RecordMatch(ctx context.Context, match *model.Match) error {
	args := m.Called(ctx, match)
	return args.Error(0)
}

func (m *MockDataSource) RecordMatches(ctx context.Context, reconciliationID string, match []model.Match) error {
	args := m.Called(ctx, reconciliationID, match)
	return args.Error(0)
}

func (m *MockDataSource) RecordUnmatched(ctx context.Context, reconciliationID string, unmatched []string) error {
	args := m.Called(ctx, reconciliationID, unmatched)
	return args.Error(0)
}

func (m *MockDataSource) GetMatchesByReconciliationID(ctx context.Context, reconciliationID string) ([]*model.Match, error) {
	args := m.Called(ctx, reconciliationID)
	return args.Get(0).([]*model.Match), args.Error(1)
}

func (m *MockDataSource) GetExternalTransactionsPaginated(ctx context.Context, uploadID string, batchSize int, offset int64) ([]*model.ExternalTransaction, error) {
	args := m.Called(ctx, uploadID, batchSize, offset)
	return args.Get(0).([]*model.ExternalTransaction), args.Error(1)
}

func (m *MockDataSource) RecordExternalTransaction(ctx context.Context, tx *model.ExternalTransaction, reconciliationID string) error {
	args := m.Called(ctx, tx, reconciliationID)
	return args.Error(0)
}

func (m *MockDataSource) RecordMatchingRule(ctx context.Context, rule *model.MatchingRule) error {
	args := m.Called(ctx, rule)
	return args.Error(0)
}

func (m *MockDataSource) GetMatchingRules(ctx context.Context) ([]*model.MatchingRule, error) {
	args := m.Called(ctx)
	return args.Get(0).([]*model.MatchingRule), args.Error(1)
}

func (m *MockDataSource) GetMatchingRule(ctx context.Context, id string) (*model.MatchingRule, error) {
	args := m.Called(ctx, id)
	return args.Get(0).(*model.MatchingRule), args.Error(1)
}

func (m *MockDataSource) UpdateMatchingRule(ctx context.Context, rule *model.MatchingRule) error {
	args := m.Called(ctx, rule)
	return args.Error(0)
}

func (m *MockDataSource) DeleteMatchingRule(ctx context.Context, id string) error {
	args := m.Called(ctx, id)
	return args.Error(0)
}

func (m *MockDataSource) SaveReconciliationProgress(ctx context.Context, reconciliationID string, progress model.ReconciliationProgress) error {
	args := m.Called(ctx, reconciliationID, progress)
	return args.Error(0)
}

func (m *MockDataSource) LoadReconciliationProgress(ctx context.Context, reconciliationID string) (model.ReconciliationProgress, error) {
	args := m.Called(ctx, reconciliationID)
	return args.Get(0).(model.ReconciliationProgress), args.Error(1)
}

func (m *MockDataSource) FetchAndGroupExternalTransactions(ctx context.Context, uploadID string, groupCriteria string, batchSize int, offset int64) (map[string][]*model.Transaction, error) {
	args := m.Called(ctx, uploadID, groupCriteria, batchSize, offset)
	return args.Get(0).(map[string][]*model.Transaction), args.Error(1)
}

func (m *MockDataSource) TakeBalanceSnapshots(ctx context.Context, batchSize int) (int, error) {
	args := m.Called(ctx, batchSize)
	return args.Get(0).(int), args.Error(1)
}

func (m *MockDataSource) CreateAPIKey(ctx context.Context, name, ownerID string, scopes []string, expiresAt time.Time) (*model.APIKey, error) {
	args := m.Called(ctx, name, ownerID, scopes, expiresAt)
	return args.Get(0).(*model.APIKey), args.Error(1)
}

func (m *MockDataSource) ListAPIKeys(ctx context.Context, ownerID string) ([]*model.APIKey, error) {
	args := m.Called(ctx, ownerID)
	return args.Get(0).([]*model.APIKey), args.Error(1)
}

func (m *MockDataSource) RevokeAPIKey(ctx context.Context, id, ownerID string) error {
	args := m.Called(ctx, id, ownerID)
	return args.Error(0)
}

func (m *MockDataSource) GetAPIKey(ctx context.Context, id string) (*model.APIKey, error) {
	args := m.Called(ctx, id)
	return args.Get(0).(*model.APIKey), args.Error(1)
}

func (m *MockDataSource) UpdateLastUsed(ctx context.Context, id string) error {
	args := m.Called(ctx, id)
	return args.Error(0)
}

func (m *MockDataSource) TransactionExistsByIDOrParentID(ctx context.Context, id string) (bool, error) {
	args := m.Called(ctx, id)
	return args.Bool(0), args.Error(1)
}

func (m *MockDataSource) IsTransactionRefunded(ctx context.Context, transaction *model.Transaction) (bool, error) {
	args := m.Called(ctx, transaction)
	return args.Bool(0), args.Error(1)
}

func (m *MockDataSource) UpdateBalanceIdentity(balanceID string, identityID string) error {
	args := m.Called(balanceID, identityID)
	return args.Error(0)
}

func (m *MockDataSource) GetTransactionsByCriteria(ctx context.Context, minAmount, maxAmount *float64, currency *string, minDate, maxDate *time.Time, limit int, offset int64) ([]*model.Transaction, error) {
	args := m.Called(ctx, minAmount, maxAmount, currency, minDate, maxDate, limit, offset)
	return args.Get(0).([]*model.Transaction), args.Error(1)
}

// Lineage methods

func (m *MockDataSource) UpsertLineageMapping(ctx context.Context, mapping model.LineageMapping) error {
	args := m.Called(ctx, mapping)
	return args.Error(0)
}

func (m *MockDataSource) GetLineageMappings(ctx context.Context, balanceID string) ([]model.LineageMapping, error) {
	args := m.Called(ctx, balanceID)
	return args.Get(0).([]model.LineageMapping), args.Error(1)
}

func (m *MockDataSource) GetLineageMappingByProvider(ctx context.Context, balanceID, provider string) (*model.LineageMapping, error) {
	args := m.Called(ctx, balanceID, provider)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*model.LineageMapping), args.Error(1)
}

func (m *MockDataSource) DeleteLineageMapping(ctx context.Context, id int64) error {
	args := m.Called(ctx, id)
	return args.Error(0)
}

// Lineage Outbox methods

func (m *MockDataSource) InsertLineageOutboxInTx(ctx context.Context, tx *sql.Tx, outbox *model.LineageOutbox) error {
	args := m.Called(ctx, tx, outbox)
	return args.Error(0)
}

func (m *MockDataSource) InsertLineageOutbox(ctx context.Context, outbox *model.LineageOutbox) error {
	args := m.Called(ctx, outbox)
	return args.Error(0)
}

func (m *MockDataSource) UpdateLineageOutboxPayload(ctx context.Context, transactionID string, payload []byte) error {
	args := m.Called(ctx, transactionID, payload)
	return args.Error(0)
}

func (m *MockDataSource) SaveInitialLineagePlan(ctx context.Context, transactionID string, plan []byte) ([]byte, error) {
	args := m.Called(ctx, transactionID, plan)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]byte), args.Error(1)
}

func (m *MockDataSource) EnsureInitialLineageMapping(ctx context.Context, mapping model.LineageMapping) error {
	args := m.Called(ctx, mapping)
	return args.Error(0)
}

func (m *MockDataSource) ClaimPendingOutboxEntries(ctx context.Context, batchSize int, lockDuration time.Duration) ([]model.LineageOutbox, error) {
	args := m.Called(ctx, batchSize, lockDuration)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]model.LineageOutbox), args.Error(1)
}

func (m *MockDataSource) MarkOutboxCompleted(ctx context.Context, id int64) error {
	args := m.Called(ctx, id)
	return args.Error(0)
}

func (m *MockDataSource) MarkOutboxFailed(ctx context.Context, id int64, errMsg string) error {
	args := m.Called(ctx, id, errMsg)
	return args.Error(0)
}

func (m *MockDataSource) GetOutboxByTransactionID(ctx context.Context, transactionID string) (*model.LineageOutbox, error) {
	args := m.Called(ctx, transactionID)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*model.LineageOutbox), args.Error(1)
}

func (m *MockDataSource) GetPendingShadowCommitOutbox(ctx context.Context, parentTransactionID string) ([]model.LineageOutbox, error) {
	args := m.Called(ctx, parentTransactionID)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]model.LineageOutbox), args.Error(1)
}

func (m *MockDataSource) HasPendingCreditOutbox(ctx context.Context, balanceID string) (bool, error) {
	args := m.Called(ctx, balanceID)
	return args.Bool(0), args.Error(1)
}

func (m *MockDataSource) ChainPendingTransactions(ctx context.Context, cutoff time.Time, batchSize int) (int, error) {
	args := m.Called(ctx, cutoff, batchSize)
	return args.Int(0), args.Error(1)
}

func (m *MockDataSource) GetChainState(ctx context.Context) (*model.ChainState, error) {
	args := m.Called(ctx)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*model.ChainState), args.Error(1)
}

func (m *MockDataSource) GetChainedTransactionsAfter(ctx context.Context, afterSeq int64, limit int) ([]model.ChainedTransaction, error) {
	args := m.Called(ctx, afterSeq, limit)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]model.ChainedTransaction), args.Error(1)
}

func (m *MockDataSource) CountUnchainedTransactions(ctx context.Context, cutoff time.Time) (int64, error) {
	args := m.Called(ctx, cutoff)
	return args.Get(0).(int64), args.Error(1)
}

func (m *MockDataSource) RecordQueuedReferenceConflictRejection(ctx context.Context, rejection *model.Transaction) (*model.Transaction, bool, error) {
	args := m.Called(ctx, rejection)
	var transaction *model.Transaction
	if args.Get(0) != nil {
		transaction = args.Get(0).(*model.Transaction)
	}
	return transaction, args.Bool(1), args.Error(2)
}
