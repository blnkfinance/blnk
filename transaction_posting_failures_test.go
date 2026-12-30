package blnk

import (
	"context"
	"errors"
	"math/big"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/database/mocks"
	blnkhooks "github.com/blnkfinance/blnk/internal/hooks"
	redlock "github.com/blnkfinance/blnk/internal/lock"
	"github.com/blnkfinance/blnk/model"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// Embedding the unused management methods makes unexpected calls fail immediately.
// The execution methods are deliberately narrow so a failed post cannot quietly
// perform post-commit hooks or other asynchronous work.
type postingFailureHooks struct {
	blnkhooks.HookManager
	pre       func(context.Context, string) error
	list      func(blnkhooks.HookType) error
	postCalls int
	preCalls  int
}

func (h *postingFailureHooks) ExecutePreHooks(ctx context.Context, id string, _ interface{}) error {
	h.preCalls++
	if h.pre != nil {
		return h.pre(ctx, id)
	}
	return nil
}

func (h *postingFailureHooks) ExecutePostHooks(context.Context, string, interface{}) error {
	h.postCalls++
	return nil
}

func (h *postingFailureHooks) ListHooks(_ context.Context, kind blnkhooks.HookType) ([]*blnkhooks.Hook, error) {
	if h.list != nil {
		return nil, h.list(kind)
	}
	return nil, nil
}

func (h *postingFailureHooks) ExecuteHooks(ctx context.Context, _ []*blnkhooks.Hook, kind blnkhooks.HookType, id string, data interface{}) error {
	if kind == blnkhooks.PreTransaction {
		return h.ExecutePreHooks(ctx, id, data)
	}
	return h.ExecutePostHooks(ctx, id, data)
}

func newPostingFailureBlnk(t *testing.T) (*Blnk, *mocks.MockDataSource, *miniredis.Miniredis, *postingFailureHooks) {
	t.Helper()
	ds := new(mocks.MockDataSource)
	ds.Test(t)
	t.Cleanup(func() { ds.AssertExpectations(t) })
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	hooks := new(postingFailureHooks)
	b := &Blnk{datasource: ds, redis: client, Hooks: hooks, config: &config.Configuration{
		Transaction: config.TransactionConfig{LockDuration: 30 * time.Second, BatchSize: 2},
	}}
	return b, ds, server, hooks
}

func postingBalance(id string, amount int64) *model.Balance {
	b := &model.Balance{BalanceID: id, Currency: "USD", Balance: big.NewInt(amount), CreditBalance: big.NewInt(amount)}
	b.InitializeBalanceFields()
	return b
}

func postingTxn(id string, amount int64) *model.Transaction {
	return &model.Transaction{TransactionID: id, ParentTransaction: id + "-parent", Reference: id + "-ref",
		Source: "a-source", Destination: "z-destination", Currency: "USD", Precision: 1,
		Amount: float64(amount), PreciseAmount: big.NewInt(amount), Status: StatusQueued}
}

func TestPostingFailureStopsBeforeBalanceMutation(t *testing.T) {
	for _, stage := range []string{"pre-hook", "reference lookup", "source lookup", "destination lookup"} {
		t.Run(stage, func(t *testing.T) {
			b, ds, server, hooks := newPostingFailureBlnk(t)
			failure := errors.New(stage + " unavailable")
			txn := postingTxn("single", 30)
			source, destination := postingBalance(txn.Source, 100), postingBalance(txn.Destination, 0)
			switch stage {
			case "pre-hook":
				hooks.pre = func(context.Context, string) error { return failure }
			case "reference lookup":
				ds.On("TransactionExistsByRef", mock.Anything, txn.Reference).Return(false, failure).Once()
			case "source lookup":
				ds.On("TransactionExistsByRef", mock.Anything, txn.Reference).Return(false, nil).Once()
				ds.On("GetBalanceByIDLite", txn.Source).Return((*model.Balance)(nil), failure).Once()
			case "destination lookup":
				ds.On("TransactionExistsByRef", mock.Anything, txn.Reference).Return(false, nil).Once()
				ds.On("GetBalanceByIDLite", txn.Source).Return(source, nil).Once()
				ds.On("GetBalanceByIDLite", txn.Destination).Return((*model.Balance)(nil), failure).Once()
			}
			result, err := b.RecordTransaction(context.Background(), txn)
			require.ErrorIs(t, err, failure)
			require.Nil(t, result)
			assert.Equal(t, "100", source.Balance.String())
			assert.Equal(t, "0", source.DebitBalance.String())
			assert.Equal(t, "0", destination.Balance.String())
			assert.Zero(t, hooks.postCalls)
			assert.Empty(t, server.Keys(), "all balance locks must be released after the failure")
		})
	}
}

func TestPostingLockFailuresDoNotReachHooksOrPersistence(t *testing.T) {
	for _, batch := range []bool{false, true} {
		t.Run(map[bool]string{false: "single", true: "coalesced"}[batch], func(t *testing.T) {
			b, _, server, hooks := newPostingFailureBlnk(t)
			txn := postingTxn("leader", 30)
			require.NoError(t, server.Set(txn.Destination, "other-worker"))
			var err error
			if batch {
				err = b.persistQueuedTransactionBatch(context.Background(), []*model.Transaction{txn, postingTxn("sibling", 20)}, nil)
			} else {
				_, err = b.RecordTransaction(context.Background(), txn)
			}
			require.ErrorIs(t, err, redlock.ErrLockHeld)
			assert.Zero(t, hooks.preCalls)
			assert.Zero(t, hooks.postCalls)
			assert.Equal(t, []string{txn.Destination}, server.Keys(), "the partially acquired source lock must be released")
			owner, err := server.Get(txn.Destination)
			require.NoError(t, err)
			assert.Equal(t, "other-worker", owner)
		})
	}
}

func TestPostingCancellationReleasesLocksAndDoesNotPersist(t *testing.T) {
	b, _, server, hooks := newPostingFailureBlnk(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	hooks.pre = func(ctx context.Context, _ string) error {
		assert.Len(t, server.Keys(), 2, "cancellation occurs after both locks were acquired")
		cancel()
		return ctx.Err()
	}
	result, err := b.RecordTransaction(ctx, postingTxn("cancelled", 30))
	require.ErrorIs(t, err, context.Canceled)
	assert.Nil(t, result)
	assert.Zero(t, hooks.postCalls)
	assert.Empty(t, server.Keys(), "request cancellation must not strand balance locks")
}

func TestPostingOptimisticFailureRetryReloadsBalances(t *testing.T) {
	b, ds, server, hooks := newPostingFailureBlnk(t)
	txn := postingTxn("retry", 30)
	failure := errors.New("optimistic lock: balance version changed")
	ds.On("TransactionExistsByRef", mock.Anything, txn.Reference).Return(false, nil).Twice()
	for attempt := 0; attempt < 2; attempt++ {
		source := postingBalance(txn.Source, 100)
		source.TrackFundLineage = true
		ds.On("GetBalanceByIDLite", txn.Source).Return(source, nil).Once()
		ds.On("GetBalanceByIDLite", txn.Destination).Return(postingBalance(txn.Destination, 0), nil).Once()
	}
	ds.On("RecordPosting", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			posted := args.Get(1).([]*model.Transaction)[0]
			balances := args.Get(3).([]*model.Balance)
			source, destination := balances[0], balances[1]
			if source.BalanceID != txn.Source {
				source, destination = destination, source
			}
			assert.Equal(t, StatusApplied, posted.Status)
			assert.Equal(t, "70", source.Balance.String())
			assert.Equal(t, "30", source.DebitBalance.String())
			assert.Equal(t, "30", destination.Balance.String())
			assert.Len(t, args.Get(4).([]*model.LineageOutbox), 1, "lineage must be part of the same failed atomic write")
		}).Return(failure).Twice()
	for attempt := 0; attempt < 2; attempt++ {
		result, err := b.RecordTransaction(context.Background(), txn)
		require.ErrorIs(t, err, failure)
		assert.Nil(t, result, "an optimistic conflict is not an acknowledged payment")
		assert.Empty(t, server.Keys())
	}
	assert.Zero(t, hooks.postCalls, "failed writes must never execute post-commit hooks")
}

func TestQueuedReservationFailurePreventsPosting(t *testing.T) {
	for _, stage := range []string{"load", "child lookup", "already processed", "different balance", "missing amount", "negative amount", "undersized debit"} {
		t.Run(stage, func(t *testing.T) {
			b, ds, server, hooks := newPostingFailureBlnk(t)
			b.config.Transaction.EnableQueuedChecks = true
			txn := postingTxn("queued", 30)
			original := postingTxn(txn.ParentTransaction, 30)
			txn.Reference = original.Reference + "_q"
			source, destination := postingBalance(txn.Source, 100), postingBalance(txn.Destination, 0)
			source.QueuedDebitBalance, destination.QueuedCreditBalance = big.NewInt(50), big.NewInt(50)
			ds.On("TransactionExistsByRef", mock.Anything, txn.Reference).Return(false, nil).Once()
			ds.On("GetBalanceByID", txn.Source, []string{}, true).Return(source, nil).Once()
			ds.On("GetBalanceByID", txn.Destination, []string{}, true).Return(destination, nil).Once()
			failure := errors.New("reservation backend unavailable")
			if stage == "load" {
				ds.On("GetTransaction", mock.Anything, txn.ParentTransaction).Return(nil, failure).Once()
			} else {
				ds.On("GetTransaction", mock.Anything, txn.ParentTransaction).Return(original, nil).Once()
				switch stage {
				case "child lookup":
					ds.On("QueuedTransactionHasChild", mock.Anything, original.TransactionID).Return(false, failure).Once()
				case "already processed":
					ds.On("QueuedTransactionHasChild", mock.Anything, original.TransactionID).Return(true, nil).Once()
				case "undersized debit":
					ds.On("QueuedTransactionHasChild", mock.Anything, original.TransactionID).Return(false, nil).Once()
				}
			}
			switch stage {
			case "different balance":
				original.Source = "someone-else"
			case "missing amount":
				original.PreciseAmount = nil
			case "negative amount":
				original.PreciseAmount = big.NewInt(-30)
			case "undersized debit":
				original.PreciseAmount = big.NewInt(60)
				txn.Amount, txn.PreciseAmount = 60, big.NewInt(60)
			}
			result, err := b.ProcessQueuedTransaction(context.Background(), txn, false)
			require.Error(t, err)
			if stage == "load" || stage == "child lookup" {
				require.ErrorIs(t, err, failure)
			}
			assert.Nil(t, result)
			assert.Equal(t, "100", source.Balance.String())
			assert.Equal(t, "0", destination.Balance.String())
			assert.Equal(t, "50", source.QueuedDebitBalance.String())
			assert.Equal(t, "50", destination.QueuedCreditBalance.String())
			assert.Zero(t, hooks.postCalls)
			assert.Empty(t, server.Keys())
		})
	}
}

func TestQueuedFallbackDoesNotAcknowledgeAnUnpersistedZeroRejection(t *testing.T) {
	for _, hotLane := range []bool{false, true} {
		t.Run(map[bool]string{false: "normal lane", true: "hot lane"}[hotLane], func(t *testing.T) {
			b, ds, server, hooks := newPostingFailureBlnk(t)
			b.config.Transaction.EnableCoalescing = true
			txn := postingTxn("zero", 0)
			source, destination := postingBalance(txn.Source, 100), postingBalance(txn.Destination, 0)
			ds.On("GetQueuedCoalescingState", mock.Anything, txn.ParentTransaction, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(false, true, nil).Once()
			ds.On("GetQueuedTransactionsForCoalescing", mock.Anything, txn.Source, txn.Destination, txn.Currency, txn.ParentTransaction, txn.CreatedAt, 1).
				Return([]*model.Transaction(nil), errors.New("sibling lookup unavailable")).Once()
			ds.On("TransactionExistsByRef", mock.Anything, txn.Reference).Return(false, nil).Once()
			ds.On("GetBalanceByIDLite", txn.Source).Return(source, nil).Once()
			ds.On("GetBalanceByIDLite", txn.Destination).Return(destination, nil).Once()
			failure := errors.New("rejection insert unavailable")
			ds.On("RecordTransaction", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
				rejected := args.Get(1).(*model.Transaction)
				assert.Equal(t, StatusRejected, rejected.Status)
				assert.Equal(t, txn.ParentTransaction, rejected.ParentTransaction)
				assert.Equal(t, "zero amount", rejected.MetaData["blnk_rejection_reason"])
			}).Return((*model.Transaction)(nil), failure).Once()
			result, err := b.ProcessQueuedTransaction(context.Background(), txn, hotLane)
			require.ErrorIs(t, err, failure, "a failed batch fallback is still queued work and must create a terminal child")
			assert.Nil(t, result)
			assert.Zero(t, hooks.postCalls)
			assert.Equal(t, "100", source.Balance.String())
			assert.Equal(t, "0", destination.Balance.String())
			assert.Empty(t, server.Keys())
		})
	}
}
