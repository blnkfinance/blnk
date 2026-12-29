package blnk

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/database"
	dbmocks "github.com/blnkfinance/blnk/database/mocks"
	"github.com/blnkfinance/blnk/internal/apierror"
	redlock "github.com/blnkfinance/blnk/internal/lock"
	"github.com/blnkfinance/blnk/model"
	"github.com/hibiken/asynq"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// stuckWithPrefix pages through everything recovery would pick up and returns this test's rows.
func stuckWithPrefix(t *testing.T, ds database.IDataSource, prefix string) (found []*model.Transaction) {
	t.Helper()
	var after *model.Transaction
	for {
		txns, err := ds.GetStuckQueuedTransactions(context.Background(), 2*time.Hour, after, 50)
		require.NoError(t, err)
		for _, txn := range txns {
			if strings.HasPrefix(txn.Reference, prefix) {
				found = append(found, txn)
			}
		}
		if len(txns) == 0 {
			return found
		}
		after = txns[len(txns)-1]
	}
}

// No worker consumes these queues, which is what a Redis that lost its tasks looks like: the
// schedule and the hold timers have to be found and run from Postgres alone.
func TestQueueRecovery_RunsOverdueTimersFromPostgres(t *testing.T) {
	past := func(d time.Duration) time.Time { return time.Now().Add(-d) }
	tests := []struct {
		name  string
		setup func(*model.Transaction)
		want  string
	}{
		{"scheduled transaction", func(txn *model.Transaction) { txn.ScheduledFor = past(3 * time.Hour) }, StatusApplied},
		{"hold expiry", func(txn *model.Transaction) {
			txn.Inflight, txn.SkipQueue, txn.InflightExpiryDate = true, true, past(time.Hour)
		}, StatusVoid},
		{"hold auto-commit", func(txn *model.Transaction) {
			txn.Inflight, txn.SkipQueue, txn.InflightCommitDate = true, true, past(time.Hour)
		}, StatusApplied},
		{"auto-commit due before expiry", func(txn *model.Transaction) {
			txn.Inflight, txn.SkipQueue, txn.InflightCommitDate, txn.InflightExpiryDate = true, true, past(2*time.Hour), past(time.Hour)
		}, StatusApplied},
		{"expiry due before auto-commit", func(txn *model.Transaction) {
			txn.Inflight, txn.SkipQueue, txn.InflightCommitDate, txn.InflightExpiryDate = true, true, past(time.Hour), past(2*time.Hour)
		}, StatusVoid},
		{"hold not due", func(txn *model.Transaction) {
			txn.Inflight, txn.SkipQueue, txn.InflightExpiryDate = true, true, time.Now().Add(time.Hour)
		}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b, ds := newCoreTestBlnk(t)
			src, dst := newBalancePair(t, ds)
			ctx := context.Background()
			txn := &model.Transaction{Reference: model.GenerateUUIDWithSuffix("timer"), Source: src.BalanceID, Destination: dst.BalanceID,
				Amount: 10, Precision: 100, Currency: "USD", AllowOverdraft: true}
			tt.setup(txn)
			accepted, err := b.QueueTransaction(ctx, txn)
			require.NoError(t, err)

			stuck := stuckWithPrefix(t, ds, txn.Reference)
			if tt.want == "" {
				require.Empty(t, stuck)
				return
			}
			require.Len(t, stuck, 1)
			// A second sweeper that read the same row must not settle it again.
			for range 2 {
				require.NoError(t, NewQueuedTransactionRecoveryProcessor(b).processStuckTransaction(ctx, stuck[0]))
			}
			require.Empty(t, stuckWithPrefix(t, ds, txn.Reference))

			children, err := ds.GetTransactionsByParent(ctx, accepted.TransactionID, 10, 0)
			require.NoError(t, err)
			require.Len(t, children, 1)
			require.Equal(t, tt.want, children[0].Status)
			source, err := ds.GetBalanceByIDLite(src.BalanceID)
			require.NoError(t, err)
			require.Equal(t, "0", source.InflightDebitBalance.String())
			debited := map[string]string{StatusApplied: "1000", StatusVoid: "0"}
			require.Equal(t, debited[tt.want], source.DebitBalance.String())
		})
	}
}

// The INFLIGHT row a queued hold becomes is written from the stored QUEUED row by recovery and
// by coalescing, so both have to carry its timers over.
func TestQueuedHoldKeepsItsTimers(t *testing.T) {
	b, ds := newCoreTestBlnk(t)
	b.Config().Transaction.EnableCoalescing = true
	src, dst := newBalancePair(t, ds)
	ctx := context.Background()
	prefix := model.GenerateUUIDWithSuffix("timer")
	var leader *model.Transaction
	for i := range 3 {
		txn := &model.Transaction{Reference: fmt.Sprintf("%s_%d", prefix, i), Source: src.BalanceID, Destination: dst.BalanceID, Amount: 10,
			Precision: 100, Currency: "USD", AllowOverdraft: true, Inflight: true, InflightExpiryDate: time.Now().Add(-time.Hour)}
		queued, err := b.QueueTransaction(ctx, txn)
		require.NoError(t, err)
		if i == 0 {
			leader = createQueueCopy(queued, queued.Reference)
		}
	}
	handled, err := b.TryRecordQueuedTransactionBatch(ctx, leader)
	require.NoError(t, err)
	require.True(t, handled, "the three holds are booked as one batch")

	holds := stuckWithPrefix(t, ds, prefix)
	require.Len(t, holds, 3)
	for _, hold := range holds {
		require.Equal(t, StatusInflight, hold.Status)
		require.NoError(t, NewQueuedTransactionRecoveryProcessor(b).processStuckTransaction(ctx, hold))
	}
	source, err := ds.GetBalanceByIDLite(src.BalanceID)
	require.NoError(t, err)
	require.Equal(t, "0", source.InflightDebitBalance.String())
}

func TestQueueTransaction_TimerNotEnqueuedIsStillAccepted(t *testing.T) {
	b, ds := newCoreTestBlnk(t)
	src, dst := newBalancePair(t, ds)
	b.queue.Client = asynq.NewClient(asynq.RedisClientOpt{Addr: "localhost:1"})
	txn := &model.Transaction{Reference: model.GenerateUUIDWithSuffix("timer"), Source: src.BalanceID, Destination: dst.BalanceID, Amount: 10,
		Precision: 100, Currency: "USD", AllowOverdraft: true, Inflight: true, SkipQueue: true, InflightExpiryDate: time.Now().Add(-time.Hour)}
	_, err := b.QueueTransaction(context.Background(), txn)
	require.NoError(t, err, "the hold is booked and its expiry is in Postgres")
	require.Len(t, stuckWithPrefix(t, ds, txn.Reference), 1)
}

func TestRecoverWithThreshold_ReadsPastFailures(t *testing.T) {
	ds := &dbmocks.MockDataSource{}
	p := NewQueuedTransactionRecoveryProcessor(&Blnk{datasource: ds})
	p.batchSize = 2
	txns := make([]*model.Transaction, 4)
	for i := range txns {
		txns[i] = positiveStuckTxn()
		txns[i].TransactionID = fmt.Sprintf("txn_%d", i)
	}
	p.processQueuedTransaction = func(_ context.Context, txn *model.Transaction, _ bool) (transactionExecutionResult, error) {
		if txn.ParentTransaction < "txn_2" {
			return transactionExecutionResult{}, redlock.ErrLockHeld
		}
		return transactionExecutionResult{}, nil
	}
	ds.On("GetStuckQueuedTransactions", mock.Anything, mock.Anything, (*model.Transaction)(nil), 2).Return(txns[:2], nil).Once()
	// A page is short when one of its rows has unreadable metadata; more follow it.
	ds.On("GetStuckQueuedTransactions", mock.Anything, mock.Anything, txns[1], 2).Return(txns[2:3], nil).Once()
	ds.On("GetStuckQueuedTransactions", mock.Anything, mock.Anything, txns[2], 2).Return(txns[3:], nil).Once()
	ds.On("GetStuckQueuedTransactions", mock.Anything, mock.Anything, txns[3], 2).Return(nil, nil).Once()
	ds.On("UpdateTransactionMetadata", mock.Anything, mock.Anything, mock.Anything).Return(nil)

	recovered, err := p.recoverWithThreshold(context.Background(), time.Hour)
	require.ErrorContains(t, err, "2 of 4")
	require.Equal(t, 2, recovered)
	ds.AssertExpectations(t)
}

func TestProcessStuckTransaction_InfrastructureFailureNeverRejects(t *testing.T) {
	ds := &dbmocks.MockDataSource{}
	p := NewQueuedTransactionRecoveryProcessor(&Blnk{datasource: ds})
	txn := positiveStuckTxn()
	txn.MetaData["recovery_attempts"] = 50
	p.processQueuedTransaction = func(context.Context, *model.Transaction, bool) (transactionExecutionResult, error) {
		return transactionExecutionResult{}, redlock.ErrLockWaitTimeout
	}
	ds.On("UpdateTransactionMetadata", mock.Anything, txn.TransactionID, mock.Anything).Return(nil).Once()
	require.ErrorIs(t, p.processStuckTransaction(context.Background(), txn), redlock.ErrLockWaitTimeout)
	ds.AssertExpectations(t) // and no RecordTransaction: the transaction stays QUEUED
}

func TestIsBusinessRejection(t *testing.T) {
	empty := &model.Balance{BalanceID: "a", Balance: big.NewInt(0)}
	funds := model.UpdateBalances(&model.Transaction{PreciseAmount: big.NewInt(1), Precision: 1}, empty, &model.Balance{BalanceID: "b"})
	business := []error{
		funds,
		(&model.Balance{}).CommitInflightDebit(&model.Transaction{PreciseAmount: big.NewInt(1), Precision: 1}),
		model.ErrOverdraftLimitExceeded,
		model.ErrCurrencyMismatch,
		model.ErrPrecisionMismatch,
		model.ErrInexactAmount,
		apierror.NewAPIError(apierror.ErrBalNotFound, "Balance with ID 'x' not found", nil),
		(&Blnk{}).checkTransactionCommitStatus(new(big.Int)),
		errInvalidQueuedCommit,
	}
	for _, err := range business {
		require.True(t, IsBusinessRejection(fmt.Errorf("wrapped: %w", err)), "%v", err)
	}
	infrastructure := []error{
		redlock.ErrLockHeld, redlock.ErrLockWaitTimeout, context.DeadlineExceeded,
		errors.New("driver: bad connection"),
		errors.New("dial tcp 127.0.0.1:6379: connect: connection refused"),
		apierror.NewAPIError(apierror.ErrInternalServer, "Failed to record transaction", nil),
		ErrInflightPending,
	}
	for _, err := range infrastructure {
		require.False(t, IsBusinessRejection(fmt.Errorf("wrapped: %w", err)), "%v", err)
	}
	require.False(t, IsBusinessRejection(nil))
}
