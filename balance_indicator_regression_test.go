package blnk

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"

	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/database/mocks"
	"github.com/blnkfinance/blnk/internal/apierror"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestIndicatorLookupFailureDoesNotCreateBalance(t *testing.T) {
	previous := config.ConfigStore.Load()
	config.ConfigStore.Store(&config.Configuration{})
	t.Cleanup(func() {
		if previous != nil {
			config.ConfigStore.Store(previous)
		}
	})
	for _, failure := range []error{errors.New("connection reset"), context.DeadlineExceeded, context.Canceled} {
		t.Run(failure.Error(), func(t *testing.T) {
			ds := new(mocks.MockDataSource)
			ds.On("GetBalanceByIndicator", "@source", "USD").Return((*model.Balance)(nil), failure).Once()
			ds.On("CreateBalance", mock.Anything).Return(model.Balance{}, errors.New("unexpected creation")).Maybe()
			b := &Blnk{datasource: ds, config: &config.Configuration{}}
			balance, err := b.getOrCreateBalanceByIndicator(context.Background(), "@source", "USD")
			require.Nil(t, balance)
			require.ErrorIs(t, err, failure)
			ds.AssertNotCalled(t, "CreateBalance", mock.Anything)
			ds.AssertExpectations(t)
		})
	}
}

func TestIndicatorResolutionUsesInstanceQueuedChecks(t *testing.T) {
	previous := config.ConfigStore.Load()
	t.Cleanup(func() {
		if previous != nil {
			config.ConfigStore.Store(previous)
		}
	})
	for _, enabled := range []bool{true, false} {
		t.Run(fmt.Sprint(enabled), func(t *testing.T) {
			config.ConfigStore.Store(&config.Configuration{Transaction: config.TransactionConfig{EnableQueuedChecks: !enabled}})
			cfg := &config.Configuration{Transaction: config.TransactionConfig{EnableQueuedChecks: enabled}}
			ds := new(mocks.MockDataSource)
			plain := &model.Balance{BalanceID: "source", Indicator: "@source"}
			queued := &model.Balance{BalanceID: "source", Indicator: "@source", Currency: "USD"}
			ds.On("GetBalanceByIndicator", "@source", "USD").Return(plain, nil).Once()
			ds.On("GetBalanceByID", "source", []string{}, true).Return(queued, nil).Maybe()
			b := &Blnk{datasource: ds, config: cfg}
			balance, err := b.getOrCreateBalanceByIndicator(context.Background(), "@source", "USD")
			require.NoError(t, err)
			if enabled {
				require.Same(t, queued, balance)
				ds.AssertNumberOfCalls(t, "GetBalanceByID", 1)
			} else {
				require.Same(t, plain, balance)
				ds.AssertNotCalled(t, "GetBalanceByID", mock.Anything, mock.Anything, mock.Anything)
			}
			ds.AssertExpectations(t)
		})
	}
}

func TestIndicatorResolutionConcurrentCreateAndReadFailures(t *testing.T) {
	for _, missing := range []error{sql.ErrNoRows, fmt.Errorf("balance with indicator '@source' not found")} {
		for _, stage := range []string{"create", "refetch", "queued", "success"} {
			t.Run(missing.Error()+"/"+stage, func(t *testing.T) {
				ds := new(mocks.MockDataSource)
				ds.On("GetBalanceByIndicator", "@source", "USD").Return((*model.Balance)(nil), missing).Once()
				var createErr error = apierror.APIError{Code: apierror.ErrConflict}
				if stage == "create" {
					createErr = assertIndicatorFailure
				}
				ds.On("CreateBalance", mock.MatchedBy(func(b model.Balance) bool {
					return b.Indicator == "@source" && b.Currency == "USD" && b.LedgerID == GeneralLedgerID
				})).Return(model.Balance{}, createErr).Once()
				found := &model.Balance{BalanceID: "source"}
				if stage != "create" {
					var lookupErr error
					if stage == "refetch" {
						lookupErr = assertIndicatorFailure
					}
					ds.On("GetBalanceByIndicator", "@source", "USD").Return(found, lookupErr).Once()
				}
				if stage == "queued" || stage == "success" {
					var queuedErr error
					if stage == "queued" {
						queuedErr = assertIndicatorFailure
					}
					ds.On("GetBalanceByID", "source", []string{}, true).Return(found, queuedErr).Once()
				}
				b := &Blnk{datasource: ds, config: &config.Configuration{Transaction: config.TransactionConfig{EnableQueuedChecks: true}}}
				balance, err := b.getOrCreateBalanceByIndicator(context.Background(), "@source", "USD")
				if stage == "success" {
					require.NoError(t, err)
					require.Same(t, found, balance)
				} else {
					require.Nil(t, balance)
					require.ErrorIs(t, err, assertIndicatorFailure)
				}
				ds.AssertExpectations(t)
			})
		}
	}
}

var assertIndicatorFailure = errors.New("indicator resolution failure")
