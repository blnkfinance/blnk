/*
Copyright 2024 Blnk Finance Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package blnk

import (
	"context"
	"fmt"
	"math/big"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/internal/apierror"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

func newHoldSettlementBlnk(tb testing.TB) (*Blnk, database.IDataSource) {
	tb.Helper()
	dsn, redisURL := os.Getenv("TEST_DATABASE_URL"), os.Getenv("TEST_REDIS_URL")
	if dsn == "" {
		dsn = "postgres://postgres:@localhost:5432/blnk?sslmode=disable"
	}
	if redisURL == "" {
		redisURL = "redis://localhost:6379"
	}
	cnf := &config.Configuration{
		Redis:      config.RedisConfig{Dns: redisURL},
		DataSource: config.DataSourceConfig{Dns: dsn},
		Queue: config.QueueConfig{
			WebhookQueue: "webhook_hold_settlement", IndexQueue: "index_hold_settlement",
			TransactionQueue: "transaction_hold_settlement", NumberOfQueues: 1,
		},
		Transaction: config.TransactionConfig{BatchSize: 100, MaxQueueSize: 1000, MaxWorkers: 2, LockDuration: 30 * time.Second},
	}
	config.ConfigStore.Store(cnf)
	ds, err := database.NewDataSource(cnf)
	require.NoError(tb, err)
	b, err := NewBlnk(ds)
	require.NoError(tb, err)
	tb.Cleanup(func() { _ = b.Close() })
	return b, ds
}

// passSettlementChecks takes a commit or void of hold through every check made
// under the Redis lock and returns the posting step that follows them.
func passSettlementChecks(t *testing.T, b *Blnk, holdID, action string, amount int64) func() (*model.Transaction, error) {
	t.Helper()
	ctx := context.Background()
	hold, err := b.fetchAndValidateInflightTransaction(ctx, holdID)
	require.NoError(t, err)
	if action == InflightActionVoid {
		left, err := b.calculateRemainingAmount(ctx, hold)
		require.NoError(t, err)
		return func() (*model.Transaction, error) { return b.finalizeVoidTransaction(ctx, hold, left, "", nil) }
	}
	require.NoError(t, b.validateAndUpdateAmount(ctx, hold, big.NewInt(amount)))
	return func() (*model.Transaction, error) { return b.finalizeCommitment(ctx, hold, false, "", nil) }
}

// requireSettledExactly checks that the only money moved between the pair is
// applied, and that no reservation is left on, or missing from, either side.
func requireSettledExactly(t *testing.T, ds database.IDataSource, src, dst *model.Balance, applied *big.Int) {
	t.Helper()
	source, err := ds.GetBalanceByIDLite(src.BalanceID)
	require.NoError(t, err)
	destination, err := ds.GetBalanceByIDLite(dst.BalanceID)
	require.NoError(t, err)
	require.Equal(t, applied.String(), source.DebitBalance.String())
	require.Equal(t, applied.String(), destination.CreditBalance.String())
	require.Equal(t, "0", source.InflightDebitBalance.String())
	require.Equal(t, "0", destination.InflightCreditBalance.String())
}

// Two callers pass the remaining-amount check of a 100.00 hold before either
// posts, as happens when the Redis lock expires or is lost in a failover.
// Another hold on the same balances keeps the pooled reservation large enough
// to cover a second settlement, so only the hold itself can refuse it.
func TestHoldSettlementAfterLostLock(t *testing.T) {
	const commit, void = InflightActionCommit, InflightActionVoid
	for _, tc := range []struct {
		name                   string
		first, second          string
		firstAmt, secondAmt    int64 // 0 settles all that remains
		wantCode               string
		wantCommitted, wantOut int64
	}{
		{"commit then commit", commit, commit, 0, 0, "ALREADY_COMMITTED", 10000, 0},
		{"commit then void", commit, void, 0, 0, "ALREADY_COMMITTED", 10000, 0},
		{"void then commit", void, commit, 0, 0, "ALREADY_VOIDED", 0, 0},
		{"void then void", void, void, 0, 0, "ALREADY_VOIDED", 0, 0},
		{"partial commits over the hold", commit, commit, 6000, 6000, "INTERNAL_ERROR", 6000, 4000},
		{"partial commit then full commit", commit, commit, 6000, 0, "INTERNAL_ERROR", 6000, 4000},
		{"partial commit then void", commit, void, 6000, 0, "INTERNAL_ERROR", 6000, 4000},
		{"partial commits within the hold", commit, commit, 6000, 4000, "", 10000, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			b, ds := newHoldSettlementBlnk(t)
			src, dst := newBalancePair(t, ds)
			hold := recordInflightTxn(t, b, src.BalanceID, dst.BalanceID, 100)
			other := recordInflightTxn(t, b, src.BalanceID, dst.BalanceID, 100)

			first := passSettlementChecks(t, b, hold.TransactionID, tc.first, tc.firstAmt)
			second := passSettlementChecks(t, b, hold.TransactionID, tc.second, tc.secondAmt)
			_, err := first()
			require.NoError(t, err)
			_, err = second()
			require.Equal(t, tc.wantCode, classifyInflightError(err), "second settlement: %v", err)
			if tc.wantCode == "INTERNAL_ERROR" {
				var apiErr apierror.APIError
				require.ErrorAs(t, err, &apiErr)
				require.Equal(t, apierror.ErrConflict, apiErr.Code)
				require.False(t, b.isTerminalInflightError(err), "a stale amount must be retried")
			}

			committed, err := ds.GetTotalCommittedTransactions(ctx, hold.TransactionID)
			require.NoError(t, err)
			require.Equal(t, tc.wantCommitted, committed.Int64())

			if tc.wantOut > 0 {
				rest, err := b.CommitInflightTransaction(ctx, hold.TransactionID, nil)
				require.NoError(t, err)
				require.Equal(t, tc.wantOut, rest.PreciseAmount.Int64())
				committed.Add(committed, rest.PreciseAmount)
			}
			_, err = b.CommitInflightTransaction(ctx, other.TransactionID, nil)
			require.NoError(t, err, "the untouched hold must still settle in full")
			requireSettledExactly(t, ds, src, dst, committed.Add(committed, other.PreciseAmount))
		})
	}
}

// dropLocks deletes the given Redis locks as fast as it can until stopped, so
// callers run as they would with no lock at all.
func dropLocks(b *Blnk, keys ...string) (stop func()) {
	done, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		for {
			select {
			case <-done:
				return
			default:
				b.redis.Del(context.Background(), keys...)
			}
		}
	}()
	return func() { close(done); <-stopped }
}

// Many callers commit, part-commit and void one hold at once while two other
// holds on the same balances settle. The hold may never settle for more than
// it reserved, with Redis locks working or gone.
func TestConcurrentHoldSettlement(t *testing.T) {
	const callers = 32
	for _, locked := range []bool{true, false} {
		for _, mix := range []string{"commits", "partials", "voids", "mixed"} {
			t.Run(fmt.Sprintf("locked=%t/%s", locked, mix), func(t *testing.T) {
				ctx := context.Background()
				b, ds := newHoldSettlementBlnk(t)
				src, dst := newBalancePair(t, ds)
				hold := recordInflightTxn(t, b, src.BalanceID, dst.BalanceID, 100)
				others := []*model.Transaction{
					recordInflightTxn(t, b, src.BalanceID, dst.BalanceID, 100),
					recordInflightTxn(t, b, src.BalanceID, dst.BalanceID, 100),
				}
				if !locked {
					defer dropLocks(b, "inflight-commit:"+hold.TransactionID, src.BalanceID, dst.BalanceID)()
				}

				settle := func(id string, void bool, amount int64) error {
					var err error
					for attempt := 0; attempt < 200; attempt++ {
						if void {
							_, err = b.VoidInflightTransaction(ctx, id)
						} else {
							_, err = b.CommitInflightTransaction(ctx, id, big.NewInt(amount))
						}
						if err == nil || b.isTerminalInflightError(err) {
							return err
						}
						if strings.Contains(err.Error(), "deadlock") {
							return err
						}
						time.Sleep(time.Millisecond)
					}
					return err
				}

				var wg sync.WaitGroup
				start := make(chan struct{})
				errs := make([]error, callers+len(others))
				run := func(i int, id string, void bool, amount int64) {
					wg.Add(1)
					go func() {
						defer wg.Done()
						<-start
						errs[i] = settle(id, void, amount)
					}()
				}
				for i := 0; i < callers; i++ {
					void := mix == "voids" || mix == "mixed" && i%8 == 7
					var amount int64
					if mix == "partials" || mix == "mixed" && i%8 != 0 {
						amount = 700
					}
					run(i, hold.TransactionID, void, amount)
				}
				for i, other := range others {
					run(callers+i, other.TransactionID, false, 0)
				}
				close(start)
				wg.Wait()

				for i, err := range errs[:callers] {
					require.True(t, err == nil || b.isTerminalInflightError(err), "caller %d: %v", i, err)
				}
				for _, err := range errs[callers:] {
					require.NoError(t, err, "the other holds must settle in full")
				}
				_ = settle(hold.TransactionID, false, 0) // whatever the partial commits left

				committed, err := ds.GetTotalCommittedTransactions(ctx, hold.TransactionID)
				require.NoError(t, err)
				require.LessOrEqual(t, committed.Int64(), hold.PreciseAmount.Int64())
				switch mix {
				case "commits", "partials":
					require.Equal(t, hold.PreciseAmount.String(), committed.String())
				case "voids":
					require.Zero(t, committed.Sign())
				}
				for _, other := range others {
					committed.Add(committed, other.PreciseAmount)
				}
				requireSettledExactly(t, ds, src, dst, committed)
			})
		}
	}
}
