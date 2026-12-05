package blnk

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

type rollbackRetryFailureSource struct {
	database.IDataSource
	parent atomic.Value
	fail   atomic.Bool
}

func (d *rollbackRetryFailureSource) RecordTransactionWithBalancesAndOutbox(ctx context.Context, txn *model.Transaction, source, destination *model.Balance, outbox *model.LineageOutbox) (*model.Transaction, error) {
	parent, _ := d.parent.Load().(string)
	if parent != "" && txn.ParentTransaction == parent && d.fail.CompareAndSwap(true, false) {
		return nil, errors.New("injected reversal persistence failure")
	}
	return d.IDataSource.RecordTransactionWithBalancesAndOutbox(ctx, txn, source, destination, outbox)
}

func TestAtomicRollbackRetryFinishesPartialCompensationOnce(t *testing.T) {
	for _, inflight := range []bool{false, true} {
		t.Run(fmt.Sprintf("inflight=%t", inflight), func(t *testing.T) {
			ctx := context.Background()
			b, ds := newCoreTestBlnk(t)
			fault := &rollbackRetryFailureSource{IDataSource: ds}
			b.datasource = fault
			funding, source := newBalancePair(t, ds)
			recordAppliedTxn(t, b, funding.BalanceID, source.BalanceID, 100)
			batchID := model.GenerateUUIDWithSuffix("bulk_rollback_retry")
			var originals []*model.Transaction
			for _, amount := range []float64{20, 30} {
				_, destination := newBalancePair(t, ds)
				txn, err := b.QueueTransaction(ctx, &model.Transaction{
					Source: source.BalanceID, Destination: destination.BalanceID, Amount: amount, Precision: 100,
					Currency: "USD", Reference: model.GenerateUUIDWithSuffix("rollback_retry"),
					ParentTransaction: batchID, Inflight: inflight, SkipQueue: true,
				})
				require.NoError(t, err)
				originals = append(originals, txn)
			}
			fault.parent.Store(originals[1].TransactionID)
			fault.fail.Store(true)
			require.NoError(t, b.markQueuedAtomicBatchFailed(ctx, batchID))
			firstErr := b.failQueuedAtomicBatch(ctx, ErrAtomicBatchFailed, batchID, inflight)
			require.ErrorContains(t, firstErr, "injected reversal persistence failure")
			marked, err := b.redis.Exists(ctx, atomicBatchReportedKey(batchID)).Result()
			require.NoError(t, err)
			require.Zero(t, marked, "partial compensation cannot be reported as complete")
			status := StatusApplied
			if inflight {
				status = StatusVoid
			}
			countChildren := func(parent string) int {
				var count int
				require.NoError(t, ds.(*database.Datasource).Conn.QueryRowContext(ctx,
					"SELECT COUNT(*) FROM blnk.transactions WHERE parent_transaction = $1 AND status = $2", parent, status).Scan(&count))
				return count
			}
			require.Equal(t, 1, countChildren(originals[0].TransactionID))
			require.Zero(t, countChildren(originals[1].TransactionID))
			for attempt := 0; attempt < 2; attempt++ {
				require.NoError(t, b.failQueuedAtomicBatch(ctx, ErrAtomicBatchFailed, batchID, inflight))
			}
			for _, original := range originals {
				require.Equal(t, 1, countChildren(original.TransactionID), "a successful reversal must not be repeated on retry")
				destination, err := ds.GetBalanceByIDLite(original.Destination)
				require.NoError(t, err)
				require.Zero(t, destination.Balance.Sign())
				require.Zero(t, destination.InflightCreditBalance.Sign())
			}
			restored, err := ds.GetBalanceByIDLite(source.BalanceID)
			require.NoError(t, err)
			require.Equal(t, "10000", restored.Balance.String())
			require.Zero(t, restored.InflightDebitBalance.Sign())
		})
	}
}

type coalescingRetryFailureSource struct {
	database.IDataSource
	afterCommit bool
	fail        atomic.Bool
	batchCalls  atomic.Int32
}

func (d *coalescingRetryFailureSource) RecordTransactionsWithBalanceSetAndOutboxes(ctx context.Context, transactions []*model.Transaction, balances []*model.Balance, outboxes []*model.LineageOutbox) ([]*model.Transaction, error) {
	d.batchCalls.Add(1)
	if d.fail.CompareAndSwap(true, false) {
		if d.afterCommit {
			if _, err := d.IDataSource.RecordTransactionsWithBalanceSetAndOutboxes(ctx, transactions, balances, outboxes); err != nil {
				return nil, err
			}
		}
		return nil, errors.New("injected coalesced persistence failure")
	}
	return d.IDataSource.RecordTransactionsWithBalanceSetAndOutboxes(ctx, transactions, balances, outboxes)
}

func TestCoalescingFailureFallbackPreservesReservationsAndIdempotence(t *testing.T) {
	for _, hot := range []bool{false, true} {
		for _, afterCommit := range []bool{false, true} {
			t.Run(fmt.Sprintf("hot=%t/after_commit=%t", hot, afterCommit), func(t *testing.T) {
				ctx := context.Background()
				b, ds := newCoreTestBlnk(t)
				fault := &coalescingRetryFailureSource{IDataSource: ds, afterCommit: afterCommit}
				b.datasource = fault
				isolateSplitAcceptanceQueue(t, b)
				funding, source := newBalancePair(t, ds)
				_, destination := newBalancePair(t, ds)
				recordAppliedTxn(t, b, funding.BalanceID, source.BalanceID, 100)
				b.Config().Transaction.EnableQueuedChecks = true
				b.Config().Transaction.EnableCoalescing = !hot
				b.Config().Transaction.BatchSize = 2
				var originals []*model.Transaction
				for _, amount := range []float64{60, 40} {
					pending, err := b.QueueTransaction(ctx, &model.Transaction{
						Source: source.BalanceID, Destination: destination.BalanceID, Amount: amount, Precision: 100,
						Currency: "USD", Reference: model.GenerateUUIDWithSuffix("coalescing_retry"),
					})
					require.NoError(t, err)
					originals = append(originals, pending)
				}
				fault.fail.Store(true)
				leader := createQueueCopy(originals[0], originals[0].Reference)
				result, err := b.ProcessQueuedTransaction(ctx, leader, hot)
				require.NoError(t, err, "fallback must consume its own queued reservation, or return the already persisted child")
				require.NotNil(t, result)
				require.EqualValues(t, 1, fault.batchCalls.Load(), "the failing batch must actually be attempted")
				after, err := ds.GetBalanceByID(source.BalanceID, nil, true)
				require.NoError(t, err)
				if afterCommit {
					require.Zero(t, after.Balance.Sign())
					require.Zero(t, after.QueuedDebitBalance.Sign())
				} else {
					require.Equal(t, "4000", after.Balance.String())
					require.Equal(t, "4000", after.QueuedDebitBalance.String(), "only the sibling reservation remains")
				}
				for _, original := range originals {
					for attempt := 0; attempt < 2; attempt++ {
						_, err := b.ProcessQueuedTransaction(ctx, createQueueCopy(original, original.Reference), hot)
						require.NoError(t, err)
					}
					var count int
					require.NoError(t, ds.(*database.Datasource).Conn.QueryRowContext(ctx,
						"SELECT COUNT(*) FROM blnk.transactions WHERE parent_transaction = $1 AND status = 'APPLIED'", original.TransactionID).Scan(&count))
					require.Equal(t, 1, count)
				}
				after, err = ds.GetBalanceByID(source.BalanceID, nil, true)
				require.NoError(t, err)
				require.Zero(t, after.Balance.Sign())
				require.Zero(t, after.QueuedDebitBalance.Sign())
				credited, err := ds.GetBalanceByIDLite(destination.BalanceID)
				require.NoError(t, err)
				require.Equal(t, "10000", credited.Balance.String())
			})
		}
	}
}
