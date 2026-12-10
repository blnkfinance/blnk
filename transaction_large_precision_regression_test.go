package blnk

import (
	"context"
	"fmt"
	"math/big"
	"testing"

	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

func TestSingleMinorUnitAtLargePrecisionPersistsNonzeroAmount(t *testing.T) {
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	source, destination := newBalancePair(t, ds)
	posted, err := b.QueueTransaction(ctx, &model.Transaction{
		Source: source.BalanceID, Destination: destination.BalanceID, Currency: "USD",
		Reference: model.GenerateUUIDWithSuffix("tiny_amount"), PreciseAmount: big.NewInt(1), Precision: 1e18,
		AllowOverdraft: true, SkipQueue: true,
	})
	require.NoError(t, err)
	stored, err := ds.GetTransaction(ctx, posted.TransactionID)
	require.NoError(t, err)
	require.Equal(t, "1", stored.PreciseAmount.String())
	require.Equal(t, float64(1e-18), stored.Amount, "the transaction row must agree with its one-unit balance movement")
	require.Equal(t, "-1", balanceOf(t, ds, source.BalanceID))
	require.Equal(t, "1", balanceOf(t, ds, destination.BalanceID))
}

func TestLargeOverdraftBoundaryPersistsAndRejectsNextUnit(t *testing.T) {
	for _, inflight := range []bool{false, true} {
		t.Run(fmt.Sprintf("inflight=%t", inflight), func(t *testing.T) {
			ctx := context.Background()
			b, ds := newCoreTestBlnk(t)
			source, destination := newBalancePair(t, ds)
			amount, ok := new(big.Int).SetString("10000000000000000000", 10)
			require.True(t, ok)
			transaction := &model.Transaction{
				Source: source.BalanceID, Destination: destination.BalanceID, Currency: "USD",
				Reference: model.GenerateUUIDWithSuffix("large_overdraft"), PreciseAmount: amount, Precision: 1e18,
				AllowOverdraft: true, OverdraftLimit: 10, Inflight: inflight, SkipQueue: true,
			}
			posted, err := b.QueueTransaction(ctx, transaction)
			require.NoError(t, err, "exactly ten major units must fit the ten-unit overdraft limit")
			stored, err := ds.GetTransaction(ctx, posted.TransactionID)
			require.NoError(t, err)
			require.Equal(t, amount.String(), stored.PreciseAmount.String())
			sourceBefore, err := ds.GetBalanceByIDLite(source.BalanceID)
			require.NoError(t, err)
			destinationBefore, err := ds.GetBalanceByIDLite(destination.BalanceID)
			require.NoError(t, err)
			if inflight {
				require.Equal(t, amount.String(), sourceBefore.InflightDebitBalance.String())
				require.Equal(t, amount.String(), destinationBefore.InflightCreditBalance.String())
			} else {
				require.Equal(t, new(big.Int).Neg(amount).String(), sourceBefore.Balance.String())
				require.Equal(t, amount.String(), destinationBefore.Balance.String())
			}
			next := &model.Transaction{
				Source: source.BalanceID, Destination: destination.BalanceID, Currency: "USD",
				Reference: model.GenerateUUIDWithSuffix("beyond_limit"), PreciseAmount: big.NewInt(1), Precision: 1e18,
				AllowOverdraft: true, OverdraftLimit: 10, Inflight: inflight, SkipQueue: true,
			}
			_, err = b.QueueTransaction(ctx, next)
			require.ErrorIs(t, err, model.ErrOverdraftLimitExceeded)
			exists, err := ds.TransactionExistsByRef(ctx, next.Reference)
			require.NoError(t, err)
			require.False(t, exists)
			sourceAfter, err := ds.GetBalanceByIDLite(source.BalanceID)
			require.NoError(t, err)
			destinationAfter, err := ds.GetBalanceByIDLite(destination.BalanceID)
			require.NoError(t, err)
			require.Equal(t, sourceBefore, sourceAfter)
			require.Equal(t, destinationBefore, destinationAfter)
		})
	}
}

func TestPostingCannotRoundUpOverdraftCeiling(t *testing.T) {
	b, ds := newCoreTestBlnk(t)
	source, destination := newBalancePair(t, ds)
	ctx := context.Background()
	post := func(units int64, inflight bool) (*model.Transaction, error) {
		return b.QueueTransaction(ctx, &model.Transaction{
			Source: source.BalanceID, Destination: destination.BalanceID, Currency: "USD",
			Reference: model.GenerateUUIDWithSuffix("fractional_limit"), PreciseAmount: big.NewInt(units), Precision: 100,
			AllowOverdraft: true, OverdraftLimit: 1.239, Inflight: inflight, SkipQueue: true,
		})
	}
	_, err := post(123, true)
	require.NoError(t, err)
	_, err = post(1, false)
	require.ErrorIs(t, err, model.ErrOverdraftLimitExceeded)
	for _, id := range []string{source.BalanceID, destination.BalanceID} {
		balance, err := ds.GetBalanceByIDLite(id)
		require.NoError(t, err)
		require.Zero(t, balance.Balance.Sign())
		if id == source.BalanceID {
			require.Equal(t, "123", balance.InflightDebitBalance.String())
		} else {
			require.Equal(t, "123", balance.InflightCreditBalance.String())
		}
	}
}

func TestRecoveredPostingPreservesDirectOverdraftDecision(t *testing.T) {
	for _, tc := range []struct {
		name      string
		allow     bool
		limit     float64
		wantDebit int64
	}{
		{"bounded overdraft without unlimited permission", false, 5, 300},
		{"negative limit cannot become unlimited", true, -1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			b, ds := newCoreTestBlnk(t)
			for _, recoverFromDB := range []bool{false, true} {
				source, destination := newBalancePair(t, ds)
				draft := &model.Transaction{
					Source: source.BalanceID, Destination: destination.BalanceID, Currency: "USD",
					Reference: model.GenerateUUIDWithSuffix("overdraft_decision"), Amount: 3, Precision: 100,
					SkipQueue: !recoverFromDB, AllowOverdraft: tc.allow, OverdraftLimit: tc.limit,
				}
				posted, err := b.QueueTransaction(ctx, draft)
				if recoverFromDB {
					require.NoError(t, err)
					stored, readErr := ds.GetTransaction(ctx, posted.TransactionID)
					require.NoError(t, readErr)
					err = NewQueuedTransactionRecoveryProcessor(b).processStuckTransaction(ctx, stored)
				}
				if tc.wantDebit == 0 {
					require.ErrorContains(t, err, "insufficient funds")
				} else {
					require.NoError(t, err)
				}
				require.Equal(t, big.NewInt(-tc.wantDebit).String(), balanceOf(t, ds, source.BalanceID))
				require.Equal(t, big.NewInt(tc.wantDebit).String(), balanceOf(t, ds, destination.BalanceID))
			}
		})
	}
}
