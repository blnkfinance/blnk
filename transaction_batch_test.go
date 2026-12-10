package blnk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/database/mocks"
	"github.com/blnkfinance/blnk/model"
	"github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
)

func TestTryRecordQueuedTransactionBatchSkipsWithoutSiblingTransactions(t *testing.T) {
	config.MockConfig(&config.Configuration{
		Queue: config.QueueConfig{NumberOfQueues: 1},
	})

	ds := &mocks.MockDataSource{}
	createdAt := time.Now().UTC()
	ds.On("GetQueuedCoalescingState", mock.Anything, "txn_parent", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(false, true, nil).Once()
	ds.On(
		"GetQueuedTransactionsForCoalescing",
		mock.Anything,
		"bln_income",
		"bln_fee",
		"NGN",
		"txn_parent",
		createdAt,
		9,
	).Return([]*model.Transaction{}, nil).Once()
	ds.On(
		"GetQueuedTransactionsForSourceCoalescing",
		mock.Anything,
		"bln_income",
		"NGN",
		"txn_parent",
		createdAt,
		9,
	).Return([]*model.Transaction{}, nil).Once()
	ds.On(
		"GetQueuedTransactionsForDestinationCoalescing",
		mock.Anything,
		"bln_fee",
		"NGN",
		"txn_parent",
		createdAt,
		9,
	).Return([]*model.Transaction{}, nil).Once()

	blnkInstance := &Blnk{
		datasource: ds,
		config: &config.Configuration{
			Transaction: config.TransactionConfig{EnableCoalescing: true, BatchSize: 10},
		},
	}

	handled, err := blnkInstance.TryRecordQueuedTransactionBatch(context.Background(), &model.Transaction{
		TransactionID:     "txn_current_q",
		ParentTransaction: "txn_parent",
		Source:            "bln_income",
		Destination:       "bln_fee",
		Currency:          "NGN",
		Status:            StatusQueued,
		CreatedAt:         createdAt,
	})

	assert.NoError(t, err)
	assert.False(t, handled)
	ds.AssertExpectations(t)
}

func TestTryRecordQueuedTransactionBatchFailsOpenOnDiscoveryError(t *testing.T) {
	config.MockConfig(&config.Configuration{
		Queue: config.QueueConfig{NumberOfQueues: 1},
	})

	ds := &mocks.MockDataSource{}
	createdAt := time.Now().UTC()
	ds.On("GetQueuedCoalescingState", mock.Anything, "txn_parent", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(false, true, nil).Once()
	ds.On(
		"GetQueuedTransactionsForCoalescing",
		mock.Anything,
		"bln_income",
		"bln_fee",
		"NGN",
		"txn_parent",
		createdAt,
		9,
	).Return(nil, assert.AnError).Once()

	blnkInstance := &Blnk{
		datasource: ds,
		config: &config.Configuration{
			Transaction: config.TransactionConfig{EnableCoalescing: true, BatchSize: 10},
		},
	}

	handled, err := blnkInstance.TryRecordQueuedTransactionBatch(context.Background(), &model.Transaction{
		TransactionID:     "txn_current_q",
		ParentTransaction: "txn_parent",
		Source:            "bln_income",
		Destination:       "bln_fee",
		Currency:          "NGN",
		Status:            StatusQueued,
		CreatedAt:         createdAt,
	})

	assert.NoError(t, err)
	assert.False(t, handled)
	ds.AssertExpectations(t)
}

func TestBuildQueuedCoalescingBatchFallsBackToSourceScope(t *testing.T) {
	ds := &mocks.MockDataSource{}
	createdAt := time.Now().UTC()
	leader := &model.Transaction{
		TransactionID:     "txn_current_q",
		ParentTransaction: "txn_parent",
		Source:            "bln_income",
		Destination:       "bln_fee",
		Currency:          "NGN",
		Status:            StatusQueued,
		CreatedAt:         createdAt,
		Reference:         "ref_current_q",
	}

	ds.On(
		"GetQueuedTransactionsForCoalescing",
		mock.Anything,
		"bln_income",
		"bln_fee",
		"NGN",
		"txn_parent",
		createdAt,
		9,
	).Return([]*model.Transaction{}, nil).Once()
	ds.On(
		"GetQueuedTransactionsForSourceCoalescing",
		mock.Anything,
		"bln_income",
		"NGN",
		"txn_parent",
		createdAt,
		9,
	).Return([]*model.Transaction{
		{
			TransactionID:     "txn_sibling",
			ParentTransaction: "txn_sibling_parent",
			Source:            "bln_income",
			Destination:       "bln_tax",
			Currency:          "NGN",
			Status:            StatusQueued,
			Reference:         "ref_sibling",
		},
	}, nil).Once()

	blnkInstance := &Blnk{
		datasource: ds,
		config: &config.Configuration{
			Transaction: config.TransactionConfig{EnableCoalescing: true, BatchSize: 10},
		},
	}

	batch, scope, err := blnkInstance.buildQueuedCoalescingBatch(context.Background(), leader, 10)
	assert.NoError(t, err)
	assert.Equal(t, queuedCoalescingScopeSource, scope)
	assert.Len(t, batch, 2)
	assert.Equal(t, "ref_sibling_q", batch[1].Reference)
	ds.AssertExpectations(t)
}

func TestBuildQueuedCoalescingBatchFallsBackToDestinationScope(t *testing.T) {
	ds := &mocks.MockDataSource{}
	createdAt := time.Now().UTC()
	leader := &model.Transaction{
		TransactionID:     "txn_current_q",
		ParentTransaction: "txn_parent",
		Source:            "bln_income",
		Destination:       "bln_fee",
		Currency:          "NGN",
		Status:            StatusQueued,
		CreatedAt:         createdAt,
		Reference:         "ref_current_q",
	}

	ds.On(
		"GetQueuedTransactionsForCoalescing",
		mock.Anything,
		"bln_income",
		"bln_fee",
		"NGN",
		"txn_parent",
		createdAt,
		9,
	).Return([]*model.Transaction{}, nil).Once()
	ds.On(
		"GetQueuedTransactionsForSourceCoalescing",
		mock.Anything,
		"bln_income",
		"NGN",
		"txn_parent",
		createdAt,
		9,
	).Return([]*model.Transaction{}, nil).Once()
	ds.On(
		"GetQueuedTransactionsForDestinationCoalescing",
		mock.Anything,
		"bln_fee",
		"NGN",
		"txn_parent",
		createdAt,
		9,
	).Return([]*model.Transaction{
		{
			TransactionID:     "txn_sibling",
			ParentTransaction: "txn_sibling_parent",
			Source:            "bln_vat",
			Destination:       "bln_fee",
			Currency:          "NGN",
			Status:            StatusQueued,
			Reference:         "ref_sibling",
		},
	}, nil).Once()

	blnkInstance := &Blnk{
		datasource: ds,
		config: &config.Configuration{
			Transaction: config.TransactionConfig{EnableCoalescing: true, BatchSize: 10},
		},
	}

	batch, scope, err := blnkInstance.buildQueuedCoalescingBatch(context.Background(), leader, 10)
	assert.NoError(t, err)
	assert.Equal(t, queuedCoalescingScopeDestination, scope)
	assert.Len(t, batch, 2)
	assert.Equal(t, "ref_sibling_q", batch[1].Reference)
	ds.AssertExpectations(t)
}

func TestRestoreTransactionFlagsFromMetadata(t *testing.T) {
	txn := &model.Transaction{
		MetaData: map[string]interface{}{
			"inflight":        true,
			"atomic":          true,
			"allow_overdraft": true,
		},
	}

	restoreTransactionFlagsFromMetadata(txn)

	assert.True(t, txn.Inflight)
	assert.True(t, txn.Atomic)
	assert.True(t, txn.AllowOverdraft)
}

func TestOverdraftLimitSurvivesMetadataRoundTrip(t *testing.T) {
	// Coalesced siblings and recovered stuck transactions are read back from
	// the DB, where the overdraft limit only lives in meta_data. Losing it
	// turns a limited overdraft into an unlimited one.
	queued := &model.Transaction{
		Amount:         30,
		Precision:      100,
		Currency:       "USD",
		AllowOverdraft: true,
		OverdraftLimit: 50,
	}
	setTransactionMetadata(queued)

	metaDataJSON, err := json.Marshal(queued.MetaData)
	assert.NoError(t, err)
	fromDB := &model.Transaction{}
	assert.NoError(t, json.Unmarshal(metaDataJSON, &fromDB.MetaData))

	restoreTransactionFlagsFromMetadata(fromDB)

	assert.True(t, fromDB.AllowOverdraft)
	assert.Equal(t, 50.0, fromDB.OverdraftLimit)
}

func TestUnlimitedOverdraftStoresNoLimit(t *testing.T) {
	txn := &model.Transaction{AllowOverdraft: true}
	setTransactionMetadata(txn)

	assert.NotContains(t, txn.MetaData, "overdraft_limit")
}

func TestCallerMetadataCannotSetOverdraftLimit(t *testing.T) {
	// The limit is read back from meta_data, which the caller also controls.
	for _, txn := range []*model.Transaction{
		{AllowOverdraft: false, MetaData: map[string]interface{}{"overdraft_limit": 1000.0}},
		{AllowOverdraft: true, MetaData: map[string]interface{}{"overdraft_limit": 1000.0}},
	} {
		setTransactionMetadata(txn)
		assert.NotContains(t, txn.MetaData, "overdraft_limit")

		fromDB := &model.Transaction{MetaData: txn.MetaData}
		restoreTransactionFlagsFromMetadata(fromDB)
		assert.Equal(t, 0.0, fromDB.OverdraftLimit)
	}

	limited := &model.Transaction{AllowOverdraft: true, OverdraftLimit: 50, MetaData: map[string]interface{}{"overdraft_limit": 1000.0}}
	setTransactionMetadata(limited)
	assert.Equal(t, 50.0, limited.MetaData["overdraft_limit"])
}

func TestValidateQueuedBatchTransactionReferenceUsesPrefetchedSet(t *testing.T) {
	blnkInstance := &Blnk{}
	prefetched := map[string]struct{}{
		"ref_1_q": {},
	}
	existing := map[string]struct{}{}
	batch := make(map[string]struct{})

	err := blnkInstance.validateQueuedBatchTransactionReference(context.Background(), &model.Transaction{
		Reference: "ref_1_q",
	}, prefetched, existing, batch)
	assert.NoError(t, err)
	assert.Contains(t, batch, "ref_1_q")

	err = blnkInstance.validateQueuedBatchTransactionReference(context.Background(), &model.Transaction{
		Reference: "ref_1_q",
	}, prefetched, existing, batch)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "already been used")

	err = blnkInstance.validateQueuedBatchTransactionReference(context.Background(), &model.Transaction{
		Reference: "ref_existing_q",
	}, prefetched, map[string]struct{}{"ref_existing_q": {}}, map[string]struct{}{})
	assert.Error(t, err)
	assert.True(t, IsDuplicateReferenceError(err))
}

func TestIsDuplicateReferenceError(t *testing.T) {
	rawPQErr := &pq.Error{
		Code:       "23505",
		Constraint: "idx_transactions_reference_unique",
		Message:    "duplicate key value violates unique constraint \"idx_transactions_reference_unique\"",
	}

	tests := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "application duplicate message",
			err:  errors.New("reference ref_1 has already been used"),
			want: true,
		},
		{
			name: "raw pq unique violation",
			err:  rawPQErr,
			want: true,
		},
		{
			name: "wrapped pq unique violation",
			err:  fmt.Errorf("failed to persist transaction: %w", rawPQErr),
			want: true,
		},
		{
			name: "wrapped duplicate string without unwrap chain",
			err:  errors.New("INTERNAL_SERVER_ERROR: pq: duplicate key value violates unique constraint \"idx_transactions_reference_unique\""),
			want: true,
		},
		{
			name: "non-reference unique violation",
			err: &pq.Error{
				Code:       "23505",
				Constraint: "transactions_pkey",
				Message:    "duplicate key value violates unique constraint \"transactions_pkey\"",
			},
			want: false,
		},
		{
			name: "nil",
			err:  nil,
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, IsDuplicateReferenceError(tt.err))
		})
	}
}

func TestBatchReferenceCheckEnabled(t *testing.T) {
	blnkInstance := &Blnk{
		config: &config.Configuration{
			Transaction: config.TransactionConfig{
				DisableBatchReferenceCheck: false,
			},
		},
	}
	assert.True(t, blnkInstance.batchReferenceCheckEnabled())

	blnkInstance.config.Transaction.DisableBatchReferenceCheck = true
	assert.False(t, blnkInstance.batchReferenceCheckEnabled())
}
