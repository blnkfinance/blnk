package blnk

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/big"
	"testing"

	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func dryRunProjected(t *testing.T, preview *model.TransactionPreview, id string) model.BalanceProjection {
	t.Helper()
	for _, balance := range preview.Balances {
		if balance.BalanceID == id {
			return balance
		}
	}
	t.Fatalf("missing projection for %s", id)
	return model.BalanceProjection{}
}

func TestDryRunSplitHonorsExecutionOrderAndPreservesInput(t *testing.T) {
	for _, cumulative := range []bool{true, false} {
		t.Run(fmt.Sprintf("cumulative=%v", cumulative), func(t *testing.T) {
			b, ds := newDryRunFailureBlnk(t)
			ds.On("GetBalanceByIDLite", "source").Return(dryRunBalance("source", 70, 0, 0), nil).Once()
			if !cumulative {
				ds.On("GetBalanceByIDLite", "source").Return(dryRunBalance("source", 70, 0, 0), nil).Once()
			}
			for _, id := range []string{"first", "second"} {
				ds.On("GetBalanceByIDLite", id).Return(dryRunBalance(id, 0, 0, 0), nil).Once()
			}
			txn := dryRunTxn("split", "source", "", 100, "")
			txn.SkipQueue = cumulative
			txn.Destinations = []model.Distribution{{Identifier: "first", Distribution: "60%"}, {Identifier: "second", Distribution: "40%"}}
			if cumulative {
				ds.On("GetExistingTransactionReferences", mock.Anything, []string{txn.Reference + "-1", txn.Reference + "-2"}).Return(nil, nil).Once()
			}
			before := txn.Clone()
			preview, err := b.PreviewTransaction(context.Background(), txn)
			require.NoError(t, err)
			assert.Equal(t, before, txn, "splitting a preview must not write leg ids into caller distributions")
			assert.Equal(t, !cumulative, preview.WouldApply)
			if cumulative {
				assert.Empty(t, preview.Legs)
				assert.Equal(t, "70", dryRunProjected(t, preview, "source").ResultingBalance)
				assert.Equal(t, "0", dryRunProjected(t, preview, "first").ResultingBalance)
				assert.Equal(t, "0", dryRunProjected(t, preview, "second").ResultingBalance)
				require.NotNil(t, preview.Rejection)
				assert.Equal(t, "insufficient_funds", preview.Rejection.Reason)
			} else {
				require.Len(t, preview.Legs, 2)
				assert.Equal(t, "10", dryRunProjected(t, preview, "source").ResultingBalance)
				assert.Equal(t, "60", dryRunProjected(t, preview, "first").ResultingBalance)
				assert.Equal(t, "40", dryRunProjected(t, preview, "second").ResultingBalance)
			}
		})
	}
}

func TestDryRunFailedBulkSplitPreservesPriorItem(t *testing.T) {
	for _, inflight := range []bool{false, true} {
		t.Run(fmt.Sprintf("inflight=%t", inflight), func(t *testing.T) {
			b, ds := newDryRunFailureBlnk(t)
			first := dryRunTxn("first", "source", "a", 30, "")
			split := dryRunTxn("split", "source", "", 100, "")
			split.Destinations = []model.Distribution{{Identifier: "a", Distribution: "60%"}, {Identifier: "b", Distribution: "40%"}}
			ds.On("TransactionExistsByRef", mock.Anything, first.Reference).Return(false, nil).Once()
			ds.On("TransactionExistsByRef", mock.Anything, split.Reference).Return(false, nil).Once()
			ds.On("GetExistingTransactionReferences", mock.Anything, []string{split.Reference + "-1", split.Reference + "-2"}).Return(nil, nil).Once()
			ds.On("GetBalanceByIDLite", "source").Return(dryRunBalance("source", 100, 0, 0), nil).Once()
			for _, id := range []string{"a", "b"} {
				ds.On("GetBalanceByIDLite", id).Return(dryRunBalance(id, 0, 0, 0), nil).Once()
			}
			batch, err := b.PreviewBulkTransactions(context.Background(), &model.BulkTransactionRequest{
				SkipQueue: true, Inflight: inflight, Transactions: []*model.Transaction{first, split},
			})
			require.NoError(t, err)
			require.False(t, batch.WouldApply)
			require.Len(t, batch.Results, 2)
			require.True(t, batch.Results[0].WouldApply)
			require.False(t, batch.Results[1].WouldApply)
			require.Empty(t, batch.Results[1].Legs)
			require.NotNil(t, batch.Results[1].Rejection)
			assert.Equal(t, "insufficient_funds", batch.Results[1].Rejection.Reason)
			combined := &model.TransactionPreview{Balances: batch.Balances}
			source, dest := dryRunProjected(t, combined, "source"), dryRunProjected(t, combined, "a")
			assert.Equal(t, "70", source.ResultingAvailable)
			if inflight {
				assert.Equal(t, "30", source.ResultingInflightDebitBalance)
				assert.Equal(t, "30", dest.ResultingInflightCreditBalance)
			} else {
				assert.Equal(t, "70", source.ResultingBalance)
				assert.Equal(t, "30", dest.ResultingBalance)
			}
		})
	}
}

func TestDryRunDirectSplitRejectsOccupiedLegReference(t *testing.T) {
	b, ds := newDryRunFailureBlnk(t)
	txn := dryRunTxn("split", "source", "", 100, "")
	txn.SkipQueue = true
	txn.Destinations = []model.Distribution{{Identifier: "a", Distribution: "60%"}, {Identifier: "b", Distribution: "40%"}}
	refs := []string{txn.Reference + "-1", txn.Reference + "-2"}
	ds.On("GetExistingTransactionReferences", mock.Anything, refs).Return(map[string]struct{}{refs[1]: {}}, nil).Once()
	preview, err := b.PreviewTransaction(context.Background(), txn)
	require.NoError(t, err)
	require.False(t, preview.WouldApply)
	require.Empty(t, preview.Legs)
	require.NotNil(t, preview.Rejection)
	assert.Contains(t, preview.Rejection.Message, refs[1])
	assert.Empty(t, preview.Balances)
}

func TestDryRunBulkChecksReferencesOfSuccessfulSplit(t *testing.T) {
	b, ds := newDryRunFailureBlnk(t)
	split := dryRunTxn("split", "source", "", 50, "")
	split.Destinations = []model.Distribution{{Identifier: "a", Distribution: "60%"}, {Identifier: "b", Distribution: "40%"}}
	second := dryRunTxn("second", "source", "c", 20, "")
	second.Reference = split.Reference + "-2"
	ds.On("TransactionExistsByRef", mock.Anything, split.Reference).Return(false, nil).Once()
	ds.On("GetExistingTransactionReferences", mock.Anything, []string{split.Reference + "-1", second.Reference}).Return(nil, nil).Once()
	ds.On("GetBalanceByIDLite", "source").Return(dryRunBalance("source", 100, 0, 0), nil).Once()
	for _, id := range []string{"a", "b"} {
		ds.On("GetBalanceByIDLite", id).Return(dryRunBalance(id, 0, 0, 0), nil).Once()
	}
	batch, err := b.PreviewBulkTransactions(context.Background(), &model.BulkTransactionRequest{
		SkipQueue: true, Transactions: []*model.Transaction{split, second},
	})
	require.NoError(t, err)
	require.False(t, batch.WouldApply)
	require.Len(t, batch.Results, 2)
	require.True(t, batch.Results[0].WouldApply)
	require.Len(t, batch.Results[0].Legs, 2)
	require.False(t, batch.Results[1].WouldApply)
	require.NotNil(t, batch.Results[1].Rejection)
	assert.Contains(t, batch.Results[1].Rejection.Message, second.Reference)
	assert.Equal(t, "50", dryRunProjected(t, &model.TransactionPreview{Balances: batch.Balances}, "source").ResultingBalance)
}

func TestDryRunSynchronousTinySplitDiscardsZeroLegs(t *testing.T) {
	for _, bulk := range []bool{false, true} {
		t.Run(fmt.Sprintf("bulk=%v", bulk), func(t *testing.T) {
			b, ds := newDryRunFailureBlnk(t)
			ds.On("GetBalanceByIDLite", "source").Return(dryRunBalance("source", 10, 0, 0), nil)
			for _, id := range []string{"a", "b", "c"} {
				ds.On("GetBalanceByIDLite", id).Return(dryRunBalance(id, 0, 0, 0), nil).Maybe()
			}
			txn := dryRunTxn("tiny", "source", "", 2, "")
			txn.SkipQueue = true
			txn.Destinations = []model.Distribution{{Identifier: "a", Distribution: "33%"}, {Identifier: "b", Distribution: "33%"}, {Identifier: "c", Distribution: "34%"}}
			ds.On("GetExistingTransactionReferences", mock.Anything, []string{txn.Reference + "-1", txn.Reference + "-2", txn.Reference + "-3"}).Return(nil, nil).Once()
			var preview *model.TransactionPreview
			if bulk {
				ds.On("TransactionExistsByRef", mock.Anything, txn.Reference).Return(false, nil)
				batch, err := b.PreviewBulkTransactions(context.Background(), &model.BulkTransactionRequest{SkipQueue: true, Transactions: []*model.Transaction{txn}})
				require.NoError(t, err)
				require.Len(t, batch.Results, 1)
				preview = &batch.Results[0]
				preview.Balances = batch.Balances
			} else {
				var err error
				preview, err = b.PreviewTransaction(context.Background(), txn)
				require.NoError(t, err)
			}
			// Largest remainder gives 33/33/34 of 2 units as 1/0/1; the zero leg is discarded.
			require.True(t, preview.WouldApply, "posting this split discards zero legs and applies the rest")
			require.Len(t, preview.Legs, 2)
			assert.Equal(t, "1", preview.Legs[0].PreciseAmount)
			assert.Equal(t, "1", preview.Legs[1].PreciseAmount)
			assert.Equal(t, "8", dryRunProjected(t, preview, "source").ResultingBalance)
			assert.Equal(t, "1", dryRunProjected(t, preview, "a").ResultingBalance)
			assert.Equal(t, "1", dryRunProjected(t, preview, "c").ResultingBalance)
		})
	}
}

func TestDryRunZeroSplitLegStillResolvesItsBalance(t *testing.T) {
	for _, bulk := range []bool{false, true} {
		b, ds := newDryRunFailureBlnk(t)
		txn := dryRunTxn("tiny-missing", "source", "", 1, "")
		txn.SkipQueue = true
		txn.Destinations = []model.Distribution{{Identifier: "missing", Distribution: "0%"}, {Identifier: "recipient", Distribution: "100%"}}
		ds.On("GetBalanceByIDLite", "source").Return(dryRunBalance("source", 10, 0, 0), nil)
		ds.On("GetBalanceByIDLite", "missing").Return((*model.Balance)(nil), sql.ErrNoRows)
		ds.On("GetExistingTransactionReferences", mock.Anything, []string{txn.Reference + "-1", txn.Reference + "-2"}).Return(nil, nil).Once()
		if bulk {
			ds.On("TransactionExistsByRef", mock.Anything, txn.Reference).Return(false, nil)
			preview, err := b.PreviewBulkTransactions(context.Background(), &model.BulkTransactionRequest{SkipQueue: true, Transactions: []*model.Transaction{txn}})
			require.ErrorIs(t, err, sql.ErrNoRows)
			assert.Nil(t, preview)
		} else {
			preview, err := b.PreviewTransaction(context.Background(), txn)
			require.ErrorIs(t, err, sql.ErrNoRows)
			assert.Nil(t, preview)
		}
	}
}

func TestDryRunInfrastructureErrorsAreNotSuccessfulProjections(t *testing.T) {
	for _, operation := range []string{"indicator", "reference", "source", "destination"} {
		t.Run(operation, func(t *testing.T) {
			b, ds := newDryRunFailureBlnk(t)
			failure := errors.New("database connection lost")
			txn := dryRunTxn("transfer", "source", "destination", 10, "")
			switch operation {
			case "indicator":
				txn.Source = "@treasury"
				txn.AllowOverdraft = true
				ds.On("GetBalanceByIndicator", "@treasury", "USD").Return((*model.Balance)(nil), failure)
			case "source":
				ds.On("GetBalanceByIDLite", "source").Return((*model.Balance)(nil), failure)
			default:
				ds.On("GetBalanceByIDLite", "source").Return(dryRunBalance("source", 100, 0, 0), nil)
				if operation == "destination" {
					ds.On("GetBalanceByIDLite", "destination").Return((*model.Balance)(nil), failure)
				} else {
					ds.On("GetBalanceByIDLite", "destination").Return(dryRunBalance("destination", 0, 0, 0), nil)
					ds.On("TransactionExistsByRef", mock.Anything, txn.Reference).Return(false, failure)
				}
			}
			preview, err := b.PreviewTransaction(context.Background(), txn)
			require.ErrorIs(t, err, failure)
			assert.Nil(t, preview)
		})
	}
}

func TestDryRunInflightDestinationFailureDoesNotProjectPartialDebit(t *testing.T) {
	for _, action := range []string{InflightActionCommit, InflightActionVoid} {
		t.Run(action, func(t *testing.T) {
			b, ds := newDryRunFailureBlnk(t)
			hold := dryRunTxn("hold", "source", "destination", 50, StatusInflight)
			ds.On("GetTransaction", mock.Anything, "hold").Return(hold, nil)
			ds.On("IsParentTransactionVoid", mock.Anything, "hold").Return(false, nil)
			ds.On("GetTotalCommittedTransactions", mock.Anything, "hold").Return(big.NewInt(0), nil)
			ds.On("GetBalanceByIDLite", "source").Return(dryRunBalance("source", 100, 50, 0), nil)
			ds.On("GetBalanceByIDLite", "destination").Return(dryRunBalance("destination", 0, 0, 10), nil)
			preview, err := b.PreviewInflightAction(context.Background(), "hold", action, nil)
			require.NoError(t, err)
			require.False(t, preview.WouldApply)
			require.NotNil(t, preview.Rejection)
			assert.Equal(t, "0", preview.PreciseAmount)
			source := dryRunProjected(t, preview, "source")
			assert.Equal(t, "100", source.ResultingBalance, "the real posting rolls back the debit when destination settlement fails")
			assert.Equal(t, "50", source.ResultingInflightDebitBalance)
			assert.Equal(t, "0", source.ResultingDebitBalance)
		})
	}
}

func TestDryRunRefundPaginationAndAlreadyRefundedLegs(t *testing.T) {
	b, ds := newDryRunFailureBlnk(t)
	one := dryRunTxn("one", "source", "recipient-a", 30, StatusApplied)
	two := dryRunTxn("two", "source", "recipient-b", 20, StatusApplied)
	three := dryRunTxn("three", "source", "recipient-c", 50, StatusApplied)
	ds.On("GetRefundableTransactionsByParentID", mock.Anything, "parent", 2, int64(0)).Return([]*model.Transaction{one, two}, nil)
	ds.On("GetRefundableTransactionsByParentID", mock.Anything, "parent", 2, int64(2)).Return([]*model.Transaction{three}, nil)
	ds.On("IsTransactionRefunded", mock.Anything, one).Return(false, nil)
	ds.On("IsTransactionRefunded", mock.Anything, two).Return(true, nil)
	ds.On("IsTransactionRefunded", mock.Anything, three).Return(false, nil)
	ds.On("GetBalanceByIDLite", "source").Return(dryRunBalance("source", 0, 0, 0), nil).Once()
	ds.On("GetBalanceByIDLite", "recipient-a").Return(dryRunBalance("recipient-a", 30, 0, 0), nil)
	ds.On("GetBalanceByIDLite", "recipient-c").Return(dryRunBalance("recipient-c", 50, 0, 0), nil)
	preview, err := b.PreviewRefund(context.Background(), "parent")
	require.NoError(t, err)
	require.True(t, preview.WouldApply)
	assert.Equal(t, "80", preview.PreciseAmount)
	assert.Equal(t, float64(80), preview.Amount)
	require.Len(t, preview.Legs, 2)
	assert.Equal(t, "80", dryRunProjected(t, preview, "source").ResultingBalance)
	assert.Equal(t, "0", dryRunProjected(t, preview, "recipient-a").ResultingBalance)
	assert.Equal(t, "0", dryRunProjected(t, preview, "recipient-c").ResultingBalance)
	assert.Equal(t, StatusApplied, one.Status)
	assert.Equal(t, "30", one.PreciseAmount.String())
}

func TestDryRunRefundFailuresDoNotInventRefundableMoney(t *testing.T) {
	for _, operation := range []string{"lookup", "empty", "already refunded", "eligibility lookup", "source lookup", "same balance"} {
		t.Run(operation, func(t *testing.T) {
			b, ds := newDryRunFailureBlnk(t)
			txn := dryRunTxn("original", "source", "destination", 30, StatusApplied)
			failure := errors.New("read failed")
			switch operation {
			case "lookup":
				ds.On("GetRefundableTransactionsByParentID", mock.Anything, "original", 2, int64(0)).Return([]*model.Transaction(nil), failure)
			case "empty":
				ds.On("GetRefundableTransactionsByParentID", mock.Anything, "original", 2, int64(0)).Return([]*model.Transaction{}, nil)
			default:
				if operation == "same balance" {
					txn.Destination = "source"
				}
				ds.On("GetRefundableTransactionsByParentID", mock.Anything, "original", 2, int64(0)).Return([]*model.Transaction{txn}, nil)
				if operation == "eligibility lookup" {
					ds.On("IsTransactionRefunded", mock.Anything, txn).Return(false, failure)
				} else {
					ds.On("IsTransactionRefunded", mock.Anything, txn).Return(operation == "already refunded", nil)
				}
				if operation == "source lookup" {
					ds.On("GetBalanceByIDLite", "destination").Return((*model.Balance)(nil), failure)
				}
				if operation == "same balance" {
					ds.On("GetBalanceByIDLite", "source").Return(dryRunBalance("source", 30, 0, 0), nil).Once()
				}
			}
			preview, err := b.PreviewRefund(context.Background(), "original")
			switch operation {
			case "lookup", "source lookup":
				require.ErrorIs(t, err, failure)
				assert.Nil(t, preview)
			case "empty":
				require.ErrorContains(t, err, "not found for refund")
			default:
				require.NoError(t, err)
				require.False(t, preview.WouldApply)
				require.NotNil(t, preview.Rejection)
				assert.Equal(t, "0", preview.PreciseAmount)
				for _, balance := range preview.Balances {
					assert.Equal(t, balance.CurrentBalance, balance.ResultingBalance)
				}
			}
		})
	}
}

func TestDryRunMissingIndicatorIsVirtualOnlyForMissingRows(t *testing.T) {
	for _, missing := range []error{sql.ErrNoRows, fmt.Errorf("balance with indicator '@missing' not found")} {
		b, ds := newDryRunFailureBlnk(t)
		ds.On("GetBalanceByIndicator", "@missing", "USD").Return((*model.Balance)(nil), missing)
		resolved, err := b.resolveBalanceForPreview(context.Background(), "@missing", "USD", model.PreviewRoleSource)
		require.NoError(t, err)
		assert.True(t, resolved.virtual)
		assert.Equal(t, "@missing", resolved.balance.BalanceID)
	}
}

func TestDryRunBulkStopsAfterFirstSynchronousFailure(t *testing.T) {
	b, ds := newDryRunFailureBlnk(t)
	first := dryRunTxn("first", "source", "a", 60, "")
	second := dryRunTxn("second", "source", "b", 60, "")
	third := dryRunTxn("third", "source", "c", 10, "")
	for _, txn := range []*model.Transaction{first, second} {
		ds.On("TransactionExistsByRef", mock.Anything, txn.Reference).Return(false, nil)
	}
	ds.On("GetBalanceByIDLite", "source").Return(dryRunBalance("source", 100, 0, 0), nil).Once()
	for _, id := range []string{"a", "b"} {
		ds.On("GetBalanceByIDLite", id).Return(dryRunBalance(id, 0, 0, 0), nil)
	}
	batch, err := b.PreviewBulkTransactions(context.Background(), &model.BulkTransactionRequest{
		SkipQueue: true, Transactions: []*model.Transaction{first, second, third},
	})
	require.NoError(t, err)
	assert.False(t, batch.WouldApply)
	require.Len(t, batch.Results, 2, "a real synchronous batch never executes the third item")
	assert.True(t, batch.Results[0].WouldApply)
	assert.False(t, batch.Results[1].WouldApply)
	assert.Equal(t, "40", dryRunProjected(t, &model.TransactionPreview{Balances: batch.Balances}, "source").ResultingBalance)
}

func TestDryRunInflightParentRejectsVoidedLegWithoutConsumingAnotherHold(t *testing.T) {
	b, ds := newDryRunFailureBlnk(t)
	voided := dryRunTxn("voided", "source", "destination", 50, StatusInflight)
	live := dryRunTxn("live", "source", "destination", 50, StatusInflight)
	ds.On("GetTransaction", mock.Anything, "parent").Return((*model.Transaction)(nil), errors.New("transaction not found"))
	ds.On("GetInflightTransactionsByParentID", mock.Anything, "parent", inflightSnapshotLimit, int64(0)).Return([]*model.Transaction{voided, live}, nil)
	ds.On("IsParentTransactionVoid", mock.Anything, "voided").Return(true, nil)
	ds.On("IsParentTransactionVoid", mock.Anything, "live").Return(false, nil)
	ds.On("GetTotalCommittedTransactions", mock.Anything, "live").Return(big.NewInt(0), nil)
	ds.On("GetBalanceByIDLite", "source").Return(dryRunBalance("source", 100, 50, 0), nil)
	ds.On("GetBalanceByIDLite", "destination").Return(dryRunBalance("destination", 0, 0, 50), nil)
	preview, err := b.PreviewInflightAction(context.Background(), "parent", InflightActionCommit, nil)
	require.NoError(t, err)
	assert.False(t, preview.WouldApply)
	require.NotNil(t, preview.Rejection)
	assert.Contains(t, preview.Rejection.Message, "already been voided")
	assert.Equal(t, "50", preview.PreciseAmount)
	require.Len(t, preview.Legs, 1)
	assert.Equal(t, "live", preview.Legs[0].Identifier)
	assert.Equal(t, "50", dryRunProjected(t, preview, "source").ResultingBalance)
}

func TestDryRunQueuedAvailabilityUsesAllOutstandingReservations(t *testing.T) {
	for _, identifier := range []string{"source", "@treasury"} {
		t.Run(identifier, func(t *testing.T) {
			b, ds := newDryRunFailureBlnk(t)
			b.config.Transaction.EnableQueuedChecks = true
			source := dryRunBalance("source", 100, 30, 0)
			if identifier == "@treasury" {
				ds.On("GetBalanceByIndicator", identifier, "USD").Return(source.Clone(), nil)
			}
			source.QueuedDebitBalance = big.NewInt(40)
			ds.On("GetBalanceByID", "source", []string{}, true).Return(source, nil)
			ds.On("GetBalanceByID", "destination", []string{}, true).Return(dryRunBalance("destination", 0, 0, 0), nil)
			txn := dryRunTxn("new", identifier, "destination", 31, "")
			ds.On("TransactionExistsByRef", mock.Anything, txn.Reference).Return(false, nil)
			preview, err := b.PreviewTransaction(context.Background(), txn)
			require.NoError(t, err)
			assert.False(t, preview.WouldApply)
			assert.Equal(t, "30", dryRunProjected(t, preview, "source").CurrentAvailable)
			assert.Equal(t, "100", dryRunProjected(t, preview, "source").ResultingBalance)
		})
	}
}

func TestDryRunBulkDuplicateReferenceDoesNotConsumeBalances(t *testing.T) {
	for _, existing := range []bool{false, true} {
		t.Run(fmt.Sprintf("existing=%v", existing), func(t *testing.T) {
			b, ds := newDryRunFailureBlnk(t)
			first := dryRunTxn("duplicate", "source", "destination", 60, "")
			second := first.Clone()
			ds.On("TransactionExistsByRef", mock.Anything, first.Reference).Return(existing, nil).Once()
			if !existing {
				ds.On("GetBalanceByIDLite", "source").Return(dryRunBalance("source", 100, 0, 0), nil)
				ds.On("GetBalanceByIDLite", "destination").Return(dryRunBalance("destination", 0, 0, 0), nil)
			}
			preview, err := b.PreviewBulkTransactions(context.Background(), &model.BulkTransactionRequest{SkipQueue: true, Transactions: []*model.Transaction{first, second}})
			require.NoError(t, err)
			assert.False(t, preview.WouldApply)
			if existing {
				require.Len(t, preview.Results, 1)
				assert.Empty(t, preview.Balances)
			} else {
				require.Len(t, preview.Results, 2)
				assert.True(t, preview.Results[0].WouldApply)
				assert.Equal(t, "40", dryRunProjected(t, &model.TransactionPreview{Balances: preview.Balances}, "source").ResultingBalance)
			}
			rejection := preview.Results[len(preview.Results)-1].Rejection
			require.NotNil(t, rejection)
			assert.Contains(t, rejection.Message, "has already been used")
		})
	}
}

func TestDryRunBulkSharesBalanceBetweenIndicatorAndID(t *testing.T) {
	for _, indicatorFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("indicatorFirst=%t", indicatorFirst), func(t *testing.T) {
			b, ds := newDryRunFailureBlnk(t)
			treasury := dryRunBalance("treasury-id", 0, 0, 0)
			treasury.Indicator = "@treasury"
			depositTo, withdrawFrom := treasury.Indicator, treasury.BalanceID
			if !indicatorFirst {
				depositTo, withdrawFrom = withdrawFrom, depositTo
			}
			ds.On("GetBalanceByIndicator", treasury.Indicator, "USD").Return(treasury.Clone(), nil).Maybe()
			ds.On("GetBalanceByIDLite", treasury.BalanceID).Return(treasury.Clone(), nil).Maybe()
			ds.On("GetBalanceByIDLite", "source").Return(dryRunBalance("source", 100, 0, 0), nil)
			ds.On("GetBalanceByIDLite", "recipient").Return(dryRunBalance("recipient", 0, 0, 0), nil)
			ds.On("TransactionExistsByRef", mock.Anything, mock.Anything).Return(false, nil)
			preview, err := b.PreviewBulkTransactions(context.Background(), &model.BulkTransactionRequest{
				SkipQueue: true, Transactions: []*model.Transaction{
					dryRunTxn("deposit", "source", depositTo, 50, ""),
					dryRunTxn("withdraw", withdrawFrom, "recipient", 30, ""),
				},
			})
			require.NoError(t, err)
			require.True(t, preview.WouldApply)
			require.Len(t, preview.Balances, 3)
			assert.Equal(t, "source", preview.Balances[0].BalanceID)
			assert.Equal(t, treasury.BalanceID, preview.Balances[1].BalanceID)
			assert.Equal(t, "0", preview.Balances[1].CurrentBalance)
			assert.Equal(t, "20", preview.Balances[1].ResultingBalance)
			assert.Equal(t, "recipient", preview.Balances[2].BalanceID)
			assert.Equal(t, "30", preview.Balances[2].ResultingBalance)
		})
	}
}

func TestDryRunBulkKeepsIndicatorBalancesSeparateByCurrency(t *testing.T) {
	for _, virtual := range []bool{false, true} {
		t.Run(fmt.Sprintf("virtual=%t", virtual), func(t *testing.T) {
			b, ds := newDryRunFailureBlnk(t)
			ds.On("TransactionExistsByRef", mock.Anything, mock.Anything).Return(false, nil)
			usd := dryRunTxn("deposit-usd", "usd-source", "@treasury", 50, "")
			eur := dryRunTxn("deposit-eur", "eur-source", "@treasury", 30, "")
			eur.Currency = "EUR"
			for _, txn := range []*model.Transaction{usd, eur} {
				source := dryRunBalance(txn.Source, 100, 0, 0)
				source.Currency = txn.Currency
				ds.On("GetBalanceByIDLite", txn.Source).Return(source, nil)
				call := ds.On("GetBalanceByIndicator", "@treasury", txn.Currency)
				if virtual {
					call.Return((*model.Balance)(nil), sql.ErrNoRows)
				} else {
					balance := dryRunBalance("treasury-"+txn.Currency, 0, 0, 0)
					balance.Currency = txn.Currency
					balance.Indicator = "@treasury"
					call.Return(balance, nil)
				}
			}
			preview, err := b.PreviewBulkTransactions(context.Background(), &model.BulkTransactionRequest{
				SkipQueue: true, Transactions: []*model.Transaction{usd, eur},
			})
			require.NoError(t, err)
			require.True(t, preview.WouldApply)
			require.Len(t, preview.Balances, 4)
			for i, txn := range []*model.Transaction{usd, eur} {
				destination := preview.Balances[2*i+1]
				assert.Equal(t, txn.Currency, destination.Currency)
				assert.Equal(t, virtual, destination.Virtual)
				assert.Equal(t, txn.PreciseAmount.String(), destination.ResultingBalance)
			}
		})
	}
}

func TestDryRunSourceSplitConservesRecipientCredit(t *testing.T) {
	b, ds := newDryRunFailureBlnk(t)
	ds.On("GetBalanceByIDLite", "a").Return(dryRunBalance("a", 30, 0, 0), nil)
	ds.On("GetBalanceByIDLite", "b").Return(dryRunBalance("b", 70, 0, 0), nil)
	ds.On("GetBalanceByIDLite", "destination").Return(dryRunBalance("destination", 10, 0, 0), nil).Once()
	txn := dryRunTxn("sources", "", "destination", 100, "")
	txn.SkipQueue = true
	txn.Sources = []model.Distribution{{Identifier: "a", Distribution: "30%"}, {Identifier: "b", Distribution: "70%"}}
	ds.On("GetExistingTransactionReferences", mock.Anything, []string{txn.Reference + "-1", txn.Reference + "-2"}).Return(nil, nil).Once()
	before := txn.Clone()
	preview, err := b.PreviewTransaction(context.Background(), txn)
	require.NoError(t, err)
	assert.True(t, preview.WouldApply)
	assert.Equal(t, before, txn)
	require.Len(t, preview.Legs, 2)
	assert.Equal(t, model.PreviewRoleSource, preview.Legs[0].Role)
	assert.Equal(t, "30", preview.Legs[0].PreciseAmount)
	assert.Equal(t, "70", preview.Legs[1].PreciseAmount)
	assert.Equal(t, "110", dryRunProjected(t, preview, "destination").ResultingBalance)
	assert.Equal(t, "0", dryRunProjected(t, preview, "a").ResultingBalance)
	assert.Equal(t, "0", dryRunProjected(t, preview, "b").ResultingBalance)
}

func TestDryRunInvalidSplitStopsBeforeReadingBalances(t *testing.T) {
	for _, bulk := range []bool{false, true} {
		b, ds := newDryRunFailureBlnk(t)
		txn := dryRunTxn("invalid-split", "source", "", 100, "")
		txn.Destinations = []model.Distribution{{Identifier: "a", Distribution: "80"}, {Identifier: "b", Distribution: "80%"}}
		if bulk {
			ds.On("TransactionExistsByRef", mock.Anything, txn.Reference).Return(false, nil)
			preview, err := b.PreviewBulkTransactions(context.Background(), &model.BulkTransactionRequest{SkipQueue: true, Transactions: []*model.Transaction{txn}})
			require.ErrorContains(t, err, "exceed")
			assert.Nil(t, preview)
		} else {
			preview, err := b.PreviewTransaction(context.Background(), txn)
			require.ErrorContains(t, err, "exceed")
			assert.Nil(t, preview)
		}
	}
}

func TestDryRunInflightPartialSettlementAndVoidUseRemainingAmount(t *testing.T) {
	for _, action := range []string{InflightActionCommit, InflightActionVoid} {
		t.Run(action, func(t *testing.T) {
			b, ds := newDryRunFailureBlnk(t)
			hold := dryRunTxn("hold", "source", "destination", 100, StatusInflight)
			original := hold.Clone()
			ds.On("GetTransaction", mock.Anything, "hold").Return(hold, nil)
			ds.On("IsParentTransactionVoid", mock.Anything, "hold").Return(false, nil)
			ds.On("GetTotalCommittedTransactions", mock.Anything, "hold").Return(big.NewInt(20), nil)
			ds.On("GetBalanceByIDLite", "source").Return(dryRunBalance("source", 500, 80, 0), nil)
			ds.On("GetBalanceByIDLite", "destination").Return(dryRunBalance("destination", 0, 0, 80), nil)
			requested := big.NewInt(30)
			preview, err := b.PreviewInflightAction(context.Background(), "hold", action, requested)
			require.NoError(t, err)
			require.True(t, preview.WouldApply)
			assert.Equal(t, original, hold, "partial projection must not replace the original hold amount")
			assert.Equal(t, "30", requested.String())
			source := dryRunProjected(t, preview, "source")
			destination := dryRunProjected(t, preview, "destination")
			if action == InflightActionCommit {
				assert.Equal(t, "30", preview.PreciseAmount)
				assert.Equal(t, StatusApplied, preview.Status)
				assert.Equal(t, "470", source.ResultingBalance)
				assert.Equal(t, "50", source.ResultingInflightDebitBalance)
				assert.Equal(t, "30", destination.ResultingBalance)
				assert.Equal(t, "50", destination.ResultingInflightCreditBalance)
			} else {
				assert.Equal(t, "80", preview.PreciseAmount)
				assert.Equal(t, StatusVoid, preview.Status)
				assert.Equal(t, "500", source.ResultingBalance)
				assert.Equal(t, "0", source.ResultingInflightDebitBalance)
				assert.Equal(t, "0", destination.ResultingBalance)
				assert.Equal(t, "0", destination.ResultingInflightCreditBalance)
				require.NotEmpty(t, preview.Notes)
				assert.Contains(t, preview.Notes[0], "amount is ignored")
			}
		})
	}
}

func TestDryRunInflightRefusalsNeverReadBalances(t *testing.T) {
	for _, reason := range []string{"unsupported action", "missing", "parent lookup failure", "voided", "queued", "committed", "excess amount", "negative amount", "commit lookup failure"} {
		t.Run(reason, func(t *testing.T) {
			b, ds := newDryRunFailureBlnk(t)
			action := InflightActionCommit
			amount := big.NewInt(0)
			failure := errors.New("read unavailable")
			hold := dryRunTxn("hold", "source", "destination", 100, StatusInflight)
			switch reason {
			case "unsupported action":
				action = "refund"
			case "missing", "parent lookup failure":
				ds.On("GetTransaction", mock.Anything, "hold").Return((*model.Transaction)(nil), errors.New("transaction not found"))
				lookupErr := error(nil)
				if reason == "parent lookup failure" {
					lookupErr = failure
				}
				ds.On("GetInflightTransactionsByParentID", mock.Anything, "hold", inflightSnapshotLimit, int64(0)).Return([]*model.Transaction{}, lookupErr)
			case "queued":
				hold.Status = StatusQueued
				hold.MetaData = map[string]interface{}{"inflight": true}
				ds.On("GetTransaction", mock.Anything, "hold").Return(hold, nil)
				ds.On("GetTransactionByRef", mock.Anything, hold.Reference+"_q").Return(model.Transaction{}, sql.ErrNoRows)
			default:
				ds.On("GetTransaction", mock.Anything, "hold").Return(hold, nil)
				ds.On("IsParentTransactionVoid", mock.Anything, "hold").Return(reason == "voided", nil)
				if reason != "voided" {
					committed, queryErr := big.NewInt(20), error(nil)
					if reason == "committed" {
						committed = big.NewInt(100)
					}
					if reason == "excess amount" {
						amount.SetInt64(81)
					}
					if reason == "negative amount" {
						amount.SetInt64(-1)
					}
					if reason == "commit lookup failure" {
						queryErr = failure
					}
					ds.On("GetTotalCommittedTransactions", mock.Anything, "hold").Return(committed, queryErr)
				}
			}
			preview, err := b.PreviewInflightAction(context.Background(), "hold", action, amount)
			if reason == "unsupported action" || reason == "missing" || reason == "parent lookup failure" {
				require.Error(t, err)
				assert.Nil(t, preview)
			} else {
				require.NoError(t, err)
				assert.False(t, preview.WouldApply)
				require.NotNil(t, preview.Rejection)
				assert.Equal(t, "0", preview.PreciseAmount)
				assert.Empty(t, preview.Balances)
			}
		})
	}
}

func TestDryRunRefundUsesDefaultPageSize(t *testing.T) {
	for _, size := range []int{0, -1} {
		t.Run(fmt.Sprintf("batch_size_%d", size), func(t *testing.T) {
			b, ds := newDryRunFailureBlnk(t)
			b.config.Transaction.BatchSize = size
			ds.On("GetRefundableTransactionsByParentID", mock.Anything, "parent", 100, int64(0)).
				Return([]*model.Transaction{}, nil).Once()

			preview, err := b.PreviewRefund(context.Background(), "parent")
			require.ErrorContains(t, err, "not found for refund")
			require.Nil(t, preview)
		})
	}
}

func TestDryRunRefundLaterPageFailureDiscardsEarlierLegs(t *testing.T) {
	b, ds := newDryRunFailureBlnk(t)
	firstPage := []*model.Transaction{
		dryRunTxn("first", "source", "a", 30, StatusApplied),
		dryRunTxn("second", "source", "b", 20, StatusApplied),
	}
	failure := errors.New("refund page unavailable")
	ds.On("GetRefundableTransactionsByParentID", mock.Anything, "parent", 2, int64(0)).
		Return(firstPage, nil).Once()
	ds.On("GetRefundableTransactionsByParentID", mock.Anything, "parent", 2, int64(2)).
		Return([]*model.Transaction(nil), failure).Once()

	preview, err := b.PreviewRefund(context.Background(), "parent")
	require.ErrorIs(t, err, failure)
	require.Nil(t, preview)
}

func TestDryRunDuplicateReferenceMatchesPostingWithInsufficientFunds(t *testing.T) {
	b, ds, _, _ := newPostingFailureBlnk(t)
	txn := dryRunTxn("duplicate", "source", "destination", 10, "")
	txn.SkipQueue = true
	ds.On("TransactionExistsByRef", mock.Anything, txn.Reference).Return(true, nil).Twice()
	ds.On("GetBalanceByIDLite", "source").Return(dryRunBalance("source", 0, 0, 0), nil).Once()
	ds.On("GetBalanceByIDLite", "destination").Return(dryRunBalance("destination", 0, 0, 0), nil).Once()
	_, postErr := b.RecordTransaction(context.Background(), txn.Clone())
	require.ErrorContains(t, postErr, "has already been used")
	preview, err := b.PreviewTransaction(context.Background(), txn)
	require.NoError(t, err)
	require.False(t, preview.WouldApply)
	require.NotNil(t, preview.Rejection)
	require.Equal(t, postErr.Error(), preview.Rejection.Message)
}

func TestDryRunRepeatedPreviewsPreserveDatasourceBalances(t *testing.T) {
	b, ds := newDryRunFailureBlnk(t)
	txn := dryRunTxn("repeat", "source", "destination", 70, "")
	source := dryRunBalance("source", 100, 0, 0)
	destination := dryRunBalance("destination", 0, 0, 0)
	ds.On("TransactionExistsByRef", mock.Anything, txn.Reference).Return(false, nil).Twice()
	ds.On("GetBalanceByIDLite", "source").Return(source, nil).Twice()
	ds.On("GetBalanceByIDLite", "destination").Return(destination, nil).Twice()
	for i := 0; i < 2; i++ {
		preview, err := b.PreviewTransaction(context.Background(), txn)
		require.NoError(t, err)
		require.True(t, preview.WouldApply)
		require.Equal(t, "30", dryRunProjected(t, preview, "source").ResultingBalance)
		require.Equal(t, "70", dryRunProjected(t, preview, "destination").ResultingBalance)
	}
	require.Equal(t, "100", source.Balance.String())
	require.Equal(t, "0", destination.Balance.String())
}

func TestDryRunSingleReadsBalancesUnderPostingLocks(t *testing.T) {
	for _, identifier := range []string{"source", "@treasury"} {
		t.Run(identifier, func(t *testing.T) {
			b, ds, server, _ := newPostingFailureBlnk(t)
			txn := dryRunTxn("transfer", identifier, "destination", 70, "")
			// A concurrent post spends 80 before the preview gets the pair locks.
			// The unlocked source snapshot is 100; the locked snapshot is 20.
			source := dryRunBalance("source", 100, 0, 0)
			lockedSource := dryRunBalance("source", 20, 0, 0)
			if identifier == "@treasury" {
				ds.On("GetBalanceByIndicator", identifier, "USD").Return(source, nil).Once()
			}
			ds.On("GetBalanceByIDLite", "source").Run(func(mock.Arguments) {
				if !server.Exists("source") || !server.Exists("destination") {
					*lockedSource = *source.Clone()
				}
			}).Return(lockedSource, nil).Maybe()
			ds.On("GetBalanceByIDLite", "destination").Return(dryRunBalance("destination", 80, 0, 0), nil)
			ds.On("TransactionExistsByRef", mock.Anything, txn.Reference).Return(false, nil).Once()
			result, err := b.PreviewTransaction(context.Background(), txn)
			require.NoError(t, err)
			require.False(t, result.WouldApply)
			require.Equal(t, "20", dryRunProjected(t, result, "source").CurrentBalance)
			require.False(t, server.Exists("source"))
			require.False(t, server.Exists("destination"))
		})
	}
}

func TestDryRunRelocksIndicatorCreatedDuringResolution(t *testing.T) {
	b, ds, server, _ := newPostingFailureBlnk(t)
	txn := dryRunTxn("transfer", "@treasury", "destination", 70, "")
	ds.On("GetBalanceByIndicator", "@treasury", "USD").Return((*model.Balance)(nil), sql.ErrNoRows).Once()
	ds.On("GetBalanceByIndicator", "@treasury", "USD").Run(func(mock.Arguments) {
		require.True(t, server.Exists("@treasury"))
	}).Return(dryRunBalance("source", 0, 0, 0), nil).Once()
	ds.On("GetBalanceByIDLite", "source").Run(func(mock.Arguments) {
		require.False(t, server.Exists("@treasury"))
		require.True(t, server.Exists("source"))
		require.True(t, server.Exists("destination"))
	}).Return(dryRunBalance("source", 100, 0, 0), nil).Once()
	ds.On("GetBalanceByIDLite", "destination").Return(dryRunBalance("destination", 0, 0, 0), nil)
	ds.On("TransactionExistsByRef", mock.Anything, txn.Reference).Return(false, nil).Once()

	result, err := b.PreviewTransaction(context.Background(), txn)
	require.NoError(t, err)
	require.True(t, result.WouldApply)
	projection := dryRunProjected(t, result, "source")
	require.False(t, projection.Virtual)
	require.Equal(t, "30", projection.ResultingBalance)
}

func TestDryRunQueuedBulkStopsAtDuplicateAdmission(t *testing.T) {
	b, ds, _ := newSettlementMock(t)
	first := dryRunTxn("duplicate", "source", "destination", 10, "")
	later := dryRunTxn("later", "source", "destination", 10, "")
	ds.On("GetBalanceByIDLite", "source").Return(dryRunBalance("source", 100, 0, 0), nil)
	ds.On("GetBalanceByIDLite", "destination").Return(dryRunBalance("destination", 0, 0, 0), nil)
	duplicate := errors.New("duplicate key value violates unique constraint on reference")
	ds.On("RecordTransaction", mock.Anything, mock.MatchedBy(func(txn *model.Transaction) bool {
		return txn.Reference == first.Reference
	})).Return((*model.Transaction)(nil), duplicate).Once()

	ctx := context.Background()
	result, err := b.CreateBulkTransactions(ctx, &model.BulkTransactionRequest{
		Transactions: []*model.Transaction{first.Clone(), later.Clone()},
	})
	require.ErrorIs(t, err, duplicate)
	require.Equal(t, "failed", result.Status)
	ds.On("TransactionExistsByRef", mock.Anything, first.Reference).Return(true, nil).Once()
	ds.On("TransactionExistsByRef", mock.Anything, later.Reference).Return(false, nil).Maybe()
	preview, err := b.PreviewBulkTransactions(ctx, &model.BulkTransactionRequest{
		Transactions: []*model.Transaction{first, later},
	})
	require.NoError(t, err)
	require.False(t, preview.WouldApply)
	require.Len(t, preview.Results, 1, "queue admission stops before the second item is dispatched")
	require.Contains(t, preview.Results[0].Rejection.Message, first.Reference)
	ds.AssertExpectations(t)
}

func TestDryRunQueuedBulkContinuesAfterProjectedWorkerRejection(t *testing.T) {
	b, ds := newDryRunFailureBlnk(t)
	unfunded := dryRunTxn("unfunded", "source", "destination", 110, "")
	funded := dryRunTxn("funded", "source", "destination", 10, "")
	ds.On("TransactionExistsByRef", mock.Anything, mock.Anything).Return(false, nil)
	ds.On("GetBalanceByIDLite", "source").Return(dryRunBalance("source", 100, 0, 0), nil)
	ds.On("GetBalanceByIDLite", "destination").Return(dryRunBalance("destination", 0, 0, 0), nil)
	preview, err := b.PreviewBulkTransactions(context.Background(), &model.BulkTransactionRequest{
		Transactions: []*model.Transaction{unfunded, funded},
	})
	require.NoError(t, err)
	require.Len(t, preview.Results, 2)
	require.False(t, preview.Results[0].WouldApply)
	require.True(t, preview.Results[1].WouldApply)
}
