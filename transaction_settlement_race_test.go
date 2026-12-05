package blnk

import (
	"context"
	"errors"
	"math/big"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/blnkfinance/blnk/model"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestSettlementRechecksHoldAfterLeaseExpiry(t *testing.T) {
	for _, action := range []string{InflightActionCommit, InflightActionVoid, "commit nil", "commit zero"} {
		for _, competing := range []string{"commit", "void", "partial commit"} {
			fullCommit := action == "commit nil" || action == "commit zero"
			if fullCommit && competing != "partial commit" {
				continue
			}
			t.Run(action+"/"+competing, func(t *testing.T) {
				ctx := context.Background()
				b, ds := newCoreTestBlnk(t)
				source, destination := newBalancePair(t, ds)
				createHold := func() *model.Transaction {
					hold, err := b.QueueTransaction(ctx, &model.Transaction{
						Source: source.BalanceID, Destination: destination.BalanceID,
						Reference: model.GenerateUUIDWithSuffix("lease_hold"),
						Amount:    60, Precision: 100, Currency: "USD",
						AllowOverdraft: true, SkipQueue: true, Inflight: true,
					})
					require.NoError(t, err)
					return hold
				}
				hold, unrelated := createHold(), createHold()

				// Control lock expiry without a wall-clock sleep. The stale
				// settlement has already validated the hold when its pre-hook
				// runs; a second worker then takes over and settles the same hold
				// before the first worker reads its balance snapshots.
				server := miniredis.RunT(t)
				client := redis.NewClient(&redis.Options{Addr: server.Addr()})
				t.Cleanup(func() { _ = client.Close() })
				originalRedis := b.redis
				b.redis = client
				t.Cleanup(func() { b.redis = originalRedis })
				other := *b
				var committed int64
				hooks := new(postingFailureHooks)
				hooks.pre = func(context.Context, string) error {
					require.True(t, server.Exists("inflight-commit:"+hold.TransactionID))
					server.FastForward(time.Minute)
					require.False(t, server.Exists("inflight-commit:"+hold.TransactionID))
					var err error
					if competing == "void" {
						_, err = other.VoidInflightTransaction(ctx, hold.TransactionID)
					} else {
						committed = 6000
						if competing == "partial commit" {
							committed = 3000
						}
						_, err = other.CommitInflightTransaction(ctx, hold.TransactionID, big.NewInt(committed))
					}
					require.NoError(t, err)
					return nil
				}
				b.Hooks = hooks
				workerAction := action
				var requested *big.Int
				if fullCommit {
					workerAction = InflightActionCommit
					if action == "commit zero" {
						requested = big.NewInt(0)
					}
				}
				var err error
				if action == InflightActionCommit {
					_, err = b.CommitInflightTransaction(ctx, hold.TransactionID, big.NewInt(6000))
				} else if competing == "partial commit" {
					var retryable bool
					retryable, err = b.RunInflightActionByParent(ctx, hold.TransactionID, workerAction, requested, "lease_action")
					require.True(t, retryable, "a stale settlement must retry with the changed remainder")
				} else {
					_, err = b.VoidInflightTransaction(ctx, hold.TransactionID)
				}
				require.Error(t, err, "a stale settlement must not consume a different hold")
				if competing == "partial commit" && action == InflightActionVoid {
					assert.Contains(t, err.Error(), "inflight amount changed before void")
				} else if competing == "partial commit" {
					assert.Contains(t, err.Error(), "inflight amount changed before commit")
				} else if competing == "void" {
					assert.Contains(t, err.Error(), "already been voided")
				} else {
					assert.Contains(t, err.Error(), "already committed")
				}
				sourceAfter, err := ds.GetBalanceByIDLite(source.BalanceID)
				require.NoError(t, err)
				destinationAfter, err := ds.GetBalanceByIDLite(destination.BalanceID)
				require.NoError(t, err)
				reserved := int64(6000)
				if competing == "partial commit" {
					reserved += 3000
				}
				assert.Equal(t, committed, sourceAfter.DebitBalance.Int64())
				assert.Equal(t, committed, destinationAfter.CreditBalance.Int64())
				assert.Equal(t, reserved, sourceAfter.InflightDebitBalance.Int64())
				assert.Equal(t, reserved, destinationAfter.InflightCreditBalance.Int64())
				children, err := ds.GetTransactionsByParent(ctx, hold.TransactionID, 100, 0)
				require.NoError(t, err)
				require.Len(t, children, 1, "only the competing settlement may persist")
				unrelatedTotal, err := ds.GetTotalCommittedTransactions(ctx, unrelated.TransactionID)
				require.NoError(t, err)
				assert.Zero(t, unrelatedTotal.Sign())
				assert.Zero(t, hooks.postCalls)
				if action == InflightActionCommit && competing == "partial commit" {
					b.Hooks = other.Hooks
					_, retryErr := b.CommitInflightTransaction(ctx, hold.TransactionID, big.NewInt(6000))
					require.Error(t, retryErr)
					assert.Equal(t, "INVALID_AMOUNT", classifyInflightError(retryErr), "a fresh explicit overcommit must terminate")
				}
				if (action == InflightActionVoid || fullCommit) && competing == "partial commit" {
					b.Hooks = other.Hooks
					for attempt := 0; attempt < 2; attempt++ {
						retryable, err := b.RunInflightActionByParent(ctx, hold.TransactionID, workerAction, requested, "lease_action")
						require.NoError(t, err)
						require.False(t, retryable)
					}
					sourceAfter, err = ds.GetBalanceByIDLite(source.BalanceID)
					require.NoError(t, err)
					destinationAfter, err = ds.GetBalanceByIDLite(destination.BalanceID)
					require.NoError(t, err)
					wantCommitted := int64(3000)
					if fullCommit {
						wantCommitted = 6000
					}
					assert.Equal(t, wantCommitted, sourceAfter.DebitBalance.Int64())
					assert.Equal(t, wantCommitted, destinationAfter.CreditBalance.Int64())
					assert.Equal(t, int64(6000), sourceAfter.InflightDebitBalance.Int64())
					assert.Equal(t, int64(6000), destinationAfter.InflightCreditBalance.Int64())
				}
			})
		}
	}
}

func TestSettlementPostingValidationUsesCurrentRemainder(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status string
		amount int64
		valid  bool
	}{
		{name: "partial commitment", status: StatusCommit, amount: 1000, valid: true},
		{name: "remaining commitment", status: StatusCommit, amount: 4000, valid: true},
		{name: "remaining void", status: StatusVoid, amount: 4000, valid: true},
		{name: "partial void cannot strand remainder", status: StatusVoid, amount: 1000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, ds, _, _ := newPostingFailureBlnk(t)
			hold := settlementHold()
			txn := hold.Clone()
			txn.TransactionID, txn.ParentTransaction, txn.Status = "settlement", hold.TransactionID, tc.status
			txn.PreciseAmount = big.NewInt(tc.amount)
			ds.On("GetTransaction", mock.Anything, hold.TransactionID).Return(hold, nil).Once()
			ds.On("IsParentTransactionVoid", mock.Anything, hold.TransactionID).Return(false, nil).Once()
			ds.On("GetTotalCommittedTransactions", mock.Anything, hold.TransactionID).Return(big.NewInt(2000), nil).Once()
			err := b.validateSettlementBeforePosting(context.Background(), txn)
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "inflight amount changed before void")
				require.False(t, b.isTerminalInflightError(err))
			}
		})
	}
}

func TestSettlementPostingValidationFailsClosed(t *testing.T) {
	for _, phase := range []string{"parent read", "void read", "committed read", "different destination", "queued parent"} {
		t.Run(phase, func(t *testing.T) {
			b, ds, _, _ := newPostingFailureBlnk(t)
			hold := settlementHold()
			txn := hold.Clone()
			txn.TransactionID, txn.ParentTransaction, txn.Status = "settlement", hold.TransactionID, StatusCommit
			cause := errors.New("settlement state unavailable")
			if phase == "parent read" {
				ds.On("GetTransaction", mock.Anything, hold.TransactionID).Return((*model.Transaction)(nil), cause).Once()
			} else {
				if phase == "queued parent" {
					hold.Status = StatusQueued
				}
				ds.On("GetTransaction", mock.Anything, hold.TransactionID).Return(hold, nil).Once()
				if phase == "void read" {
					ds.On("IsParentTransactionVoid", mock.Anything, hold.TransactionID).Return(false, cause).Once()
				} else if phase != "queued parent" {
					ds.On("IsParentTransactionVoid", mock.Anything, hold.TransactionID).Return(false, nil).Once()
					if phase == "different destination" {
						txn.Destination = "unrelated-destination"
					} else {
						ds.On("GetTotalCommittedTransactions", mock.Anything, hold.TransactionID).Return((*big.Int)(nil), cause).Once()
					}
				}
			}
			err := b.validateSettlementBeforePosting(context.Background(), txn)
			require.Error(t, err)
			if phase == "parent read" || phase == "void read" || phase == "committed read" {
				require.ErrorIs(t, err, cause)
			}
		})
	}
}
