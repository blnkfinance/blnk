package blnk

import (
	"context"
	"errors"
	"math/big"
	"testing"

	blnkhooks "github.com/blnkfinance/blnk/internal/hooks"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestCoalescedFailureNeverPersistsPartialBatch(t *testing.T) {
	for _, stage := range []string{
		"leader recheck", "balance lookup", "missing balance", "queued balance lookup", "pre-hook listing",
		"reference prefetch", "second pre-hook", "hook changes reference", "duplicate reference", "second insufficient funds",
		"optimistic write", "cancelled hook",
	} {
		t.Run(stage, func(t *testing.T) {
			b, ds, server, hooks := newPostingFailureBlnk(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			failure := errors.New(stage + " failure")
			leader, sibling := postingTxn("leader", 30), postingTxn("sibling", 20)
			if stage == "second insufficient funds" {
				sibling.Amount, sibling.PreciseAmount = 80, big.NewInt(80)
			}
			for _, task := range []*model.Transaction{leader, sibling} {
				accepted := postingTxn(task.ParentTransaction, task.PreciseAmount.Int64())
				task.Reference = accepted.Reference + "_q"
				ds.On("GetTransaction", mock.Anything, task.ParentTransaction).Return(accepted, nil).Maybe()
			}
			batch := []*model.Transaction{leader, sibling}
			source, destination := postingBalance(leader.Source, 100), postingBalance(leader.Destination, 0)
			balanceIDs := []string{leader.Source, leader.Destination}
			balances := map[string]*model.Balance{source.BalanceID: source, destination.BalanceID: destination}

			if stage == "leader recheck" {
				ds.On("GetAppliedQueuedParents", mock.Anything, []string{leader.ParentTransaction, sibling.ParentTransaction}).Return(nil, failure).Once()
			} else {
				ds.On("GetAppliedQueuedParents", mock.Anything, []string{leader.ParentTransaction, sibling.ParentTransaction}).Return(map[string]struct{}{}, nil).Once()
				switch stage {
				case "balance lookup":
					ds.On("GetBalancesByIDsLite", mock.Anything, balanceIDs).Return(nil, failure).Once()
				case "missing balance":
					delete(balances, destination.BalanceID)
					ds.On("GetBalancesByIDsLite", mock.Anything, balanceIDs).Return(balances, nil).Once()
				case "queued balance lookup":
					b.config.Transaction.EnableQueuedChecks = true
					ds.On("GetBalanceByID", leader.Source, []string(nil), true).Return(source, nil).Once()
					ds.On("GetBalanceByID", leader.Destination, []string(nil), true).Return((*model.Balance)(nil), failure).Once()
				default:
					ds.On("GetBalancesByIDsLite", mock.Anything, balanceIDs).Return(balances, nil).Once()
					if stage == "pre-hook listing" {
						hooks.list = func(kind blnkhooks.HookType) error {
							assert.Equal(t, blnkhooks.PreTransaction, kind)
							return failure
						}
					} else {
						if stage == "duplicate reference" {
							sibling.Reference = leader.Reference
						}
						references := []string{leader.Reference, sibling.Reference}
						if stage == "duplicate reference" {
							references = references[:1]
						}
						if stage == "reference prefetch" {
							ds.On("GetExistingTransactionReferences", mock.Anything, references).Return(nil, failure).Once()
						} else {
							ds.On("GetExistingTransactionReferences", mock.Anything, references).Return(map[string]struct{}{}, nil).Once()
						}
					}
				}
			}

			switch stage {
			case "second pre-hook":
				hooks.pre = func(_ context.Context, id string) error {
					if id == sibling.TransactionID {
						return failure
					}
					return nil
				}
			case "hook changes reference":
				hooks.pre = func(_ context.Context, id string) error {
					if id == sibling.TransactionID {
						sibling.Reference = "already-used"
					}
					return nil
				}
				ds.On("TransactionExistsByRef", mock.Anything, "already-used").Return(true, nil).Once()
			case "cancelled hook":
				hooks.pre = func(ctx context.Context, _ string) error {
					cancel()
					return ctx.Err()
				}
			case "optimistic write":
				ds.On("RecordTransactionsWithBalanceSetAndOutboxes", mock.Anything, mock.Anything, mock.Anything, mock.Anything).
					Run(func(args mock.Arguments) {
						posted := args.Get(1).([]*model.Transaction)
						require.Len(t, posted, 2)
						assert.Equal(t, StatusApplied, posted[0].Status)
						assert.Equal(t, StatusApplied, posted[1].Status)
						assert.Equal(t, "50", source.Balance.String())
						assert.Equal(t, "50", destination.Balance.String())
					}).Return(nil, failure).Once()
			}

			err := b.persistQueuedTransactionBatch(ctx, batch)
			require.Error(t, err)
			switch stage {
			case "missing balance":
				assert.ErrorContains(t, err, "failed to load balance")
			case "duplicate reference", "hook changes reference":
				assert.ErrorContains(t, err, "already been used")
			case "second insufficient funds":
				assert.ErrorContains(t, err, "insufficient funds")
			case "cancelled hook":
				assert.ErrorIs(t, err, context.Canceled)
			default:
				assert.ErrorIs(t, err, failure)
			}
			assert.Zero(t, hooks.postCalls, "no batch item may dispatch post-commit work after a failed batch")
			assert.Empty(t, server.Keys(), "every failure must release the complete balance-set lock")
			if stage != "optimistic write" {
				ds.AssertNotCalled(t, "RecordTransactionsWithBalanceSetAndOutboxes", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
			}
		})
	}
}

func TestCoalescedReservationFailureCannotPersistEarlierLeg(t *testing.T) {
	b, ds, server, hooks := newPostingFailureBlnk(t)
	b.config.Transaction.EnableQueuedChecks = true
	leader, sibling := postingTxn("leader", 30), postingTxn("sibling", 20)
	original := postingTxn(leader.ParentTransaction, 30)
	leader.Reference = original.Reference + "_q"
	source, destination := postingBalance(leader.Source, 100), postingBalance(leader.Destination, 0)
	source.QueuedDebitBalance, destination.QueuedCreditBalance = big.NewInt(50), big.NewInt(50)
	ds.On("GetAppliedQueuedParents", mock.Anything, []string{leader.ParentTransaction, sibling.ParentTransaction}).Return(map[string]struct{}{}, nil).Once()
	ds.On("QueuedTransactionHasChild", mock.Anything, leader.ParentTransaction).Return(false, nil).Once()
	ds.On("GetBalanceByID", source.BalanceID, []string(nil), true).Return(source, nil).Once()
	ds.On("GetBalanceByID", destination.BalanceID, []string(nil), true).Return(destination, nil).Once()
	ds.On("GetExistingTransactionReferences", mock.Anything, []string{leader.Reference, sibling.Reference}).Return(map[string]struct{}{}, nil).Once()
	ds.On("GetTransaction", mock.Anything, leader.ParentTransaction).Return(original, nil).Once()
	failure := errors.New("second reservation unavailable")
	ds.On("GetTransaction", mock.Anything, sibling.ParentTransaction).Run(func(mock.Arguments) {
		assert.Equal(t, "70", source.Balance.String(), "the first leg was already prepared in memory")
		assert.Equal(t, "20", source.QueuedDebitBalance.String())
	}).Return(nil, failure).Once()
	err := b.persistQueuedTransactionBatch(context.Background(), []*model.Transaction{leader, sibling})
	require.ErrorIs(t, err, failure)
	assert.Zero(t, hooks.postCalls)
	assert.Empty(t, server.Keys())
	// The mock has no persistence expectation: any write, including an earlier
	// successful leg or its lineage outbox, is an unexpected call and fails.
}

func TestCoalescedCreditCanFundLaterDebitWithOneAtomicWrite(t *testing.T) {
	b, ds, server, _ := newPostingFailureBlnk(t)
	ctx := context.Background()
	first, second := postingTxn("first", 70), postingTxn("second", 70)
	first.Destination, second.Source = "middle", "middle"
	first.Source, second.Destination = "source", "destination"
	batch := []*model.Transaction{first, second}
	for _, task := range batch {
		accepted := postingTxn(task.ParentTransaction, task.PreciseAmount.Int64())
		accepted.Source, accepted.Destination = task.Source, task.Destination
		task.Reference = accepted.Reference + "_q"
		ds.On("GetTransaction", mock.Anything, task.ParentTransaction).Return(accepted, nil).Once()
	}
	ids := collectQueuedCoalescingBalanceIDs(batch)
	balances := map[string]*model.Balance{
		"source": postingBalance("source", 100), "middle": postingBalance("middle", 0), "destination": postingBalance("destination", 0),
	}
	balances["source"].TrackFundLineage, balances["middle"].TrackFundLineage = true, true
	ds.On("GetAppliedQueuedParents", mock.Anything, []string{first.ParentTransaction, second.ParentTransaction}).Return(map[string]struct{}{}, nil).Once()
	ds.On("GetBalancesByIDsLite", mock.Anything, ids).Return(balances, nil).Once()
	ds.On("GetExistingTransactionReferences", mock.Anything, []string{first.Reference, second.Reference}).Return(map[string]struct{}{}, nil).Once()
	ds.On("RecordTransactionsWithBalanceSetAndOutboxes", mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			posted := args.Get(1).([]*model.Transaction)
			require.Len(t, posted, 2)
			assert.Equal(t, first.TransactionID, posted[0].TransactionID)
			assert.Equal(t, second.TransactionID, posted[1].TransactionID)
			assert.Equal(t, "30", balances["source"].Balance.String())
			assert.Equal(t, "0", balances["middle"].Balance.String())
			assert.Equal(t, "70", balances["middle"].DebitBalance.String())
			assert.Equal(t, "70", balances["middle"].CreditBalance.String())
			assert.Equal(t, "70", balances["destination"].Balance.String())
			total := new(big.Int)
			for _, balance := range args.Get(2).([]*model.Balance) {
				total.Add(total, balance.Balance)
			}
			assert.Equal(t, "100", total.String(), "the entire batch conserves the starting balance")
			assert.Len(t, args.Get(3).([]*model.LineageOutbox), 2, "every debit's lineage is included in the atomic write")
		}).Return(batch, nil).Once()
	locker, err := b.acquireBalanceSetLock(ctx, ids)
	require.NoError(t, err)
	ctx, span := tracer.Start(ctx, "coalesced atomic conservation test")
	defer span.End()
	result, err := b.persistQueuedTransactionBatchLocked(ctx, span, locker, ids, batch)
	require.NoError(t, err)
	assert.Len(t, result.postCommitWork, 2)
	assert.Empty(t, server.Keys())
}
