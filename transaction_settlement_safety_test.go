package blnk

import (
	"context"
	"errors"
	"math/big"
	"testing"

	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestQueuedCommitCannotConsumeAnotherHold(t *testing.T) {
	for _, action := range []string{"commit", "void", "partial_commit"} {
		t.Run(action, func(t *testing.T) {
			ctx := context.Background()
			b, ds := newCoreTestBlnk(t)
			src, dst := newBalancePair(t, ds)
			createHold := func() *model.Transaction {
				hold, err := b.QueueTransaction(ctx, &model.Transaction{
					Reference: model.GenerateUUIDWithSuffix("hold"),
					Source:    src.BalanceID, Destination: dst.BalanceID,
					Amount: 60, Precision: 100, Currency: "USD",
					AllowOverdraft: true, Inflight: true, SkipQueue: true,
				})
				require.NoError(t, err)
				return hold
			}
			hold := createHold()
			unrelated := createHold()
			queued, err := b.CommitInflightTransactionWithQueue(ctx, hold.TransactionID, big.NewInt(6000))
			require.NoError(t, err)
			payload, err := b.queue.GetTransactionFromQueue(queued.TransactionID)
			require.NoError(t, err)
			require.NotNil(t, payload)
			require.Equal(t, StatusCommit, payload.Status)

			var committed int64
			switch action {
			case "void":
				_, err = b.VoidInflightTransaction(ctx, hold.TransactionID)
			case "commit":
				committed = 6000
				_, err = b.CommitInflightTransaction(ctx, hold.TransactionID, big.NewInt(committed))
			case "partial_commit":
				committed = 3000
				_, err = b.CommitInflightTransaction(ctx, hold.TransactionID, big.NewInt(committed))
			}
			require.NoError(t, err)

			// The queue was accepted before the other action. Its worker must
			// recheck this hold, even though aggregate inflight funds suffice.
			_, err = b.ProcessQueuedTransaction(ctx, payload, false)
			require.Error(t, err, "stale queued commitment must not spend a different hold")
			source, err := ds.GetBalanceByIDLite(src.BalanceID)
			require.NoError(t, err)
			destination, err := ds.GetBalanceByIDLite(dst.BalanceID)
			require.NoError(t, err)
			assert.Equal(t, big.NewInt(committed), source.DebitBalance)
			assert.Equal(t, big.NewInt(committed), destination.CreditBalance)
			remaining := int64(6000)
			if action == "partial_commit" {
				remaining += 3000
			}
			assert.Equal(t, big.NewInt(remaining), source.InflightDebitBalance)
			assert.Equal(t, big.NewInt(remaining), destination.InflightCreditBalance)
			unrelatedTotal, err := ds.GetTotalCommittedTransactions(ctx, unrelated.TransactionID)
			require.NoError(t, err)
			assert.Zero(t, unrelatedTotal.Sign())
		})
	}
}

func TestQueuedCommitReplaysWithoutMovingFundsAgain(t *testing.T) {
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	src, dst := newBalancePair(t, ds)
	hold, err := b.QueueTransaction(ctx, &model.Transaction{
		Reference: model.GenerateUUIDWithSuffix("hold"), Source: src.BalanceID, Destination: dst.BalanceID,
		Amount: 60, Precision: 100, Currency: "USD", AllowOverdraft: true, Inflight: true, SkipQueue: true,
	})
	require.NoError(t, err)
	queued, err := b.CommitInflightTransactionWithQueue(ctx, hold.TransactionID, big.NewInt(2000))
	require.NoError(t, err)
	payload, err := b.queue.GetTransactionFromQueue(queued.TransactionID)
	require.NoError(t, err)
	require.NotNil(t, payload)
	applied, err := b.ProcessQueuedTransaction(ctx, payload, false)
	require.NoError(t, err)
	require.Equal(t, queued.TransactionID, applied.TransactionID)
	require.Equal(t, StatusCommit, payload.Status)
	replayed, err := b.ProcessQueuedTransaction(ctx, payload, false)
	require.NoError(t, err)
	assert.Equal(t, applied.TransactionID, replayed.TransactionID)

	// The same reference may neither increase the requested amount nor attach
	// the earlier result to another hold. Both collisions leave funds alone.
	changed := *payload
	changed.PreciseAmount = big.NewInt(3000)
	_, err = b.ProcessQueuedTransaction(ctx, &changed, false)
	require.ErrorContains(t, err, "already been used")
	other, err := b.QueueTransaction(ctx, &model.Transaction{
		Reference: model.GenerateUUIDWithSuffix("other_hold"), Source: src.BalanceID, Destination: dst.BalanceID,
		Amount: 60, Precision: 100, Currency: "USD", AllowOverdraft: true, Inflight: true, SkipQueue: true,
	})
	require.NoError(t, err)
	changed = *payload
	changed.ParentTransaction = other.TransactionID
	_, err = b.ProcessQueuedTransaction(ctx, &changed, false)
	require.ErrorContains(t, err, "already been used")

	remainder, err := b.CommitInflightTransaction(ctx, hold.TransactionID, nil)
	require.NoError(t, err)
	assert.Equal(t, "4000", remainder.PreciseAmount.String())
	// A delivery after the hold fully settled still acknowledges the exact
	// original child instead of failing or consuming the unrelated hold.
	replayed, err = b.ProcessQueuedTransaction(ctx, payload, false)
	require.NoError(t, err)
	assert.Equal(t, applied.TransactionID, replayed.TransactionID)
	source, err := ds.GetBalanceByIDLite(src.BalanceID)
	require.NoError(t, err)
	destination, err := ds.GetBalanceByIDLite(dst.BalanceID)
	require.NoError(t, err)
	assert.Equal(t, "6000", source.DebitBalance.String())
	assert.Equal(t, "6000", destination.CreditBalance.String())
	assert.Equal(t, "6000", source.InflightDebitBalance.String())
	assert.Equal(t, "6000", destination.InflightCreditBalance.String())
}

type settlementWriteFailure struct {
	database.IDataSource
	err error
}

func (d *settlementWriteFailure) RecordTransactionWithBalancesAndOutbox(ctx context.Context, txn *model.Transaction, source, destination *model.Balance, outbox *model.LineageOutbox) (*model.Transaction, error) {
	if d.err != nil {
		err := d.err
		d.err = nil
		return nil, err
	}
	return d.IDataSource.RecordTransactionWithBalancesAndOutbox(ctx, txn, source, destination, outbox)
}

func TestSettlementWriteFailureCanRetryWithoutLosingFunds(t *testing.T) {
	for _, action := range []string{"commit", "queued_commit", "void", "refund"} {
		t.Run(action, func(t *testing.T) {
			ctx := context.Background()
			b, ds := newCoreTestBlnk(t)
			src, dst := newBalancePair(t, ds)
			original, err := b.QueueTransaction(ctx, &model.Transaction{
				Reference: model.GenerateUUIDWithSuffix("original"), Source: src.BalanceID, Destination: dst.BalanceID,
				Amount: 60, Precision: 100, Currency: "USD", AllowOverdraft: true, Inflight: action != "refund", SkipQueue: true,
			})
			require.NoError(t, err)
			ref := model.GenerateUUIDWithSuffix("settlement")
			var payload *model.Transaction
			if action == "queued_commit" {
				queued, err := b.CommitInflightTransactionWithQueue(ctx, original.TransactionID, big.NewInt(0))
				require.NoError(t, err)
				payload, err = b.queue.GetTransactionFromQueue(queued.TransactionID)
				require.NoError(t, err)
				require.NotNil(t, payload)
			}
			settle := func() (*model.Transaction, error) {
				switch action {
				case "commit":
					return b.CommitInflightTransactionWithRef(ctx, original.TransactionID, nil, ref)
				case "queued_commit":
					return b.ProcessQueuedTransaction(ctx, payload, false)
				case "void":
					return b.VoidInflightTransactionWithRef(ctx, original.TransactionID, ref)
				default:
					return b.RefundTransaction(ctx, original.TransactionID, true)
				}
			}
			beforeSource, err := ds.GetBalanceByIDLite(src.BalanceID)
			require.NoError(t, err)
			beforeDestination, err := ds.GetBalanceByIDLite(dst.BalanceID)
			require.NoError(t, err)
			cause := errors.New("settlement persistence unavailable")
			b.datasource = &settlementWriteFailure{IDataSource: ds, err: cause}
			_, err = settle()
			require.ErrorIs(t, err, cause)
			afterSource, err := ds.GetBalanceByIDLite(src.BalanceID)
			require.NoError(t, err)
			afterDestination, err := ds.GetBalanceByIDLite(dst.BalanceID)
			require.NoError(t, err)
			assert.Equal(t, beforeSource.Balance, afterSource.Balance)
			assert.Equal(t, beforeSource.InflightBalance, afterSource.InflightBalance)
			assert.Equal(t, beforeDestination.Balance, afterDestination.Balance)
			assert.Equal(t, beforeDestination.InflightBalance, afterDestination.InflightBalance)
			result, err := settle()
			require.NoError(t, err, "persistence failure must release settlement and balance locks")
			assert.Equal(t, "6000", result.PreciseAmount.String())
			afterSource, err = ds.GetBalanceByIDLite(src.BalanceID)
			require.NoError(t, err)
			afterDestination, err = ds.GetBalanceByIDLite(dst.BalanceID)
			require.NoError(t, err)
			wantBalance := int64(0)
			if action == "commit" || action == "queued_commit" {
				wantBalance = 6000
			}
			assert.Equal(t, big.NewInt(-wantBalance), afterSource.Balance)
			assert.Equal(t, big.NewInt(wantBalance), afterDestination.Balance)
			assert.Zero(t, afterSource.InflightBalance.Sign())
			assert.Zero(t, afterDestination.InflightBalance.Sign())
		})
	}
}

func TestQueuedCommitValidatesMovementBeforePostingAndOnReplay(t *testing.T) {
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	source, destination := newBalancePair(t, ds)
	hold, err := b.QueueTransaction(ctx, &model.Transaction{
		Source: source.BalanceID, Destination: destination.BalanceID, Reference: model.GenerateUUIDWithSuffix("hold"),
		Amount: 60, Precision: 100, Currency: "USD", AllowOverdraft: true, Inflight: true, SkipQueue: true,
	})
	require.NoError(t, err)
	queued, err := b.CommitInflightTransactionWithQueue(ctx, hold.TransactionID, big.NewInt(2000))
	require.NoError(t, err)
	payload, err := b.queue.GetTransactionFromQueue(queued.TransactionID)
	require.NoError(t, err)
	require.NotNil(t, payload)

	posted, err := b.ProcessQueuedTransaction(ctx, payload, false)
	require.NoError(t, err)
	require.Equal(t, queued.TransactionID, posted.TransactionID)
	for _, phase := range []string{"replay", "first delivery"} {
		for _, tc := range []struct {
			name   string
			change func(*model.Transaction)
		}{
			{"wrong source", func(tx *model.Transaction) { tx.Source = destination.BalanceID }},
			{"wrong destination", func(tx *model.Transaction) { tx.Destination = source.BalanceID }},
			{"wrong currency", func(tx *model.Transaction) { tx.Currency = "EUR" }},
			{"wrong precision", func(tx *model.Transaction) { tx.Precision = 10 }},
			{"inflight flag", func(tx *model.Transaction) { tx.Inflight = true }},
			{"missing amount", func(tx *model.Transaction) { tx.PreciseAmount = nil }},
			{"zero amount", func(tx *model.Transaction) { tx.PreciseAmount = big.NewInt(0) }},
		} {
			t.Run(phase+"/"+tc.name, func(t *testing.T) {
				changed := payload.Clone()
				if phase == "first delivery" {
					changed.Reference = model.GenerateUUIDWithSuffix("new_commit")
					changed.TransactionID = model.GenerateUUIDWithSuffix("txn")
				}
				tc.change(changed)
				result, err := b.ProcessQueuedTransaction(ctx, changed, false)
				require.Error(t, err)
				require.Nil(t, result)
			})
		}
	}
	replayed, err := b.ProcessQueuedTransaction(ctx, payload, false)
	require.NoError(t, err)
	require.Equal(t, queued.TransactionID, replayed.TransactionID)
	rest, err := b.VoidInflightTransaction(ctx, hold.TransactionID)
	require.NoError(t, err)
	require.Equal(t, "4000", rest.PreciseAmount.String())
	for _, id := range []string{source.BalanceID, destination.BalanceID} {
		balance, err := ds.GetBalanceByIDLite(id)
		require.NoError(t, err)
		require.Zero(t, balance.InflightDebitBalance.Sign())
		require.Zero(t, balance.InflightCreditBalance.Sign())
	}
	require.Equal(t, "-2000", balanceOf(t, ds, source.BalanceID))
	require.Equal(t, "2000", balanceOf(t, ds, destination.BalanceID))
}
