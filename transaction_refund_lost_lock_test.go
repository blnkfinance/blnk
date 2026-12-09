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
	"errors"
	"sync"
	"testing"

	redlock "github.com/blnkfinance/blnk/internal/lock"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

// liveRefundAttempts lists the refund attempts of originalID that were not
// rejected, read straight from the stored rows: an attempt is live unless its
// row is REJECTED or it is a QUEUED placeholder whose queue copy was rejected.
func liveRefundAttempts(t *testing.T, b *Blnk, originalID string) []string {
	t.Helper()
	ctx := context.Background()
	var live []string
	for attempt := 1; attempt <= 20; attempt++ {
		ref := model.RefundAttemptReference(originalID, attempt)
		row, err := b.datasource.GetTransactionByRef(ctx, ref)
		if err != nil {
			continue
		}
		if row.Status == StatusRejected {
			continue
		}
		if row.Status == StatusQueued {
			if child, err := b.datasource.GetTransactionByRef(ctx, ref+"_q"); err == nil && child.Status == StatusRejected {
				continue
			}
		}
		live = append(live, ref)
	}
	return live
}

// Two callers pass the already-refunded check before either records anything,
// as they can when the Redis refund lock expires or is lost. The second must
// not take the next numbered reference and record a second refund.
func TestRefundAfterLostLockDoesNotTakeANewReference(t *testing.T) {
	for _, skipQueue := range []bool{true, false} {
		name := "queued"
		if skipQueue {
			name = "sync"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			b, ds := newCoreTestBlnk(t)
			src, dst := newBalancePair(t, ds)
			txn := recordAppliedTxn(t, b, src.BalanceID, dst.BalanceID, 100)
			opts := RefundOptions{SkipQueue: skipQueue}

			original, err := b.getOriginalTransactionForRefund(ctx, txn.TransactionID)
			require.NoError(t, err)
			// Both callers are past the check.
			require.NoError(t, b.validateTransactionForRefund(ctx, original))
			require.NoError(t, b.validateTransactionForRefund(ctx, original))

			first, err := b.refundTransaction(ctx, txn.TransactionID, opts)
			require.NoError(t, err)
			require.Equal(t, model.RefundReference(txn.TransactionID), first.Reference)

			// The second caller carries on from its stale check.
			_, err = b.nextRefundReference(ctx, txn.TransactionID)
			require.True(t, isTransactionAlreadyRefundedError(err), "a refund under way must stop the second caller: %v", err)

			require.Equal(t, []string{first.Reference}, liveRefundAttempts(t, b, txn.TransactionID))
			if skipQueue {
				source, err := ds.GetBalanceByIDLite(src.BalanceID)
				require.NoError(t, err)
				require.Equal(t, "0", source.Balance.String(), "the money may come back only once")
			}
		})
	}
}

// Many callers refund at once with no refund lock at all, after an earlier
// attempt was rejected. Only one refund may be recorded, and once it is
// rejected too a later retry still goes through.
func TestConcurrentRefundsWithoutTheLockRecordOneRefund(t *testing.T) {
	for _, skipQueue := range []bool{true, false} {
		name := "queued"
		if skipQueue {
			name = "sync"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			b, ds := newCoreTestBlnk(t)
			src, dst := newBalancePair(t, ds)
			txn := recordAppliedTxn(t, b, src.BalanceID, dst.BalanceID, 100)

			rejected, err := b.RefundTransaction(ctx, txn.TransactionID, false)
			require.NoError(t, err)
			rejectQueuedRefund(t, b, rejected)
			require.Empty(t, liveRefundAttempts(t, b, txn.TransactionID))

			const callers = 8
			var wg sync.WaitGroup
			errs := make([]error, callers)
			start := make(chan struct{})
			for i := 0; i < callers; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					<-start
					_, errs[i] = b.refundTransaction(ctx, txn.TransactionID, RefundOptions{SkipQueue: skipQueue})
				}(i)
			}
			close(start)
			wg.Wait()

			succeeded := 0
			for i, err := range errs {
				if err == nil {
					succeeded++
					continue
				}
				// Without the refund lock a loser can also lose the balance lock
				// to the winner; either way it must not record a refund.
				require.True(t, isTransactionAlreadyRefundedError(err) || errors.Is(err, redlock.ErrLockHeld) || errors.Is(err, redlock.ErrLockWaitTimeout),
					"loser %d: %v", i, err)
			}
			require.LessOrEqual(t, succeeded, 1)
			live := liveRefundAttempts(t, b, txn.TransactionID)
			require.Len(t, live, 1, "exactly one refund may be recorded")
			require.Equal(t, model.RefundAttemptReference(txn.TransactionID, 2), live[0])

			if skipQueue {
				source, err := ds.GetBalanceByIDLite(src.BalanceID)
				require.NoError(t, err)
				require.Equal(t, "0", source.Balance.String(), "the money may come back only once")
				return
			}

			// The recorded attempt is rejected as well; a retry must still work.
			winner, err := b.datasource.GetTransactionByRef(ctx, live[0])
			require.NoError(t, err)
			rejectQueuedRefund(t, b, &winner)
			retry, err := b.RefundTransaction(ctx, txn.TransactionID, true)
			require.NoError(t, err, "a rejected attempt must not block a retry")
			require.Equal(t, StatusApplied, retry.Status)
			require.Equal(t, model.RefundAttemptReference(txn.TransactionID, 3), retry.Reference)
			require.Equal(t, []string{retry.Reference}, liveRefundAttempts(t, b, txn.TransactionID))
		})
	}
}
