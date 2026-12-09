package blnk

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

// rejectQueuedRefund does what the queue worker does when it gives up on a
// queued refund: the placeholder row stays QUEUED and its queue copy is
// recorded as REJECTED.
func rejectQueuedRefund(t *testing.T, b *Blnk, queued *model.Transaction) {
	t.Helper()
	ctx := context.Background()
	stored, err := b.datasource.GetTransaction(ctx, queued.TransactionID)
	require.NoError(t, err)
	require.Equal(t, StatusQueued, stored.Status)
	rejected, err := b.RejectTransaction(ctx, createQueueCopy(stored, stored.Reference), "insufficient funds")
	require.NoError(t, err)
	require.Equal(t, StatusRejected, rejected.Status)
}

func TestRejectedReopeningOfVoidDoesNotBlockARetry(t *testing.T) {
	ctx := context.Background()
	v := newVoidedHold(t, false, false)
	v.drainSource(t)

	first, err := v.b.RefundTransaction(ctx, v.voided.TransactionID, false)
	require.NoError(t, err)
	require.Equal(t, model.RefundReference(v.voided.TransactionID), first.Reference)
	rejectQueuedRefund(t, v.b, first)

	// The source gets its money back, so the reopening can succeed now.
	recordAppliedTxn(t, v.b, v.other.BalanceID, v.source.BalanceID, 70)

	retry, err := v.b.RefundTransaction(ctx, v.voided.TransactionID, true)
	require.NoError(t, err, "a rejected attempt must not count as a refund")
	require.Equal(t, StatusInflight, retry.Status)
	require.NotEqual(t, first.Reference, retry.Reference, "every attempt has its own reference")
	require.True(t, model.IsRefundReference(v.voided.TransactionID, retry.Reference))
	source, destination := v.balances(t)
	requireBalanceAmounts(t, source, "10000", "6000", "0")
	requireBalanceAmounts(t, destination, "0", "0", "6000")

	// Once a reopening has gone through, the void is refunded for good.
	_, err = v.b.RefundTransaction(ctx, v.voided.TransactionID, true)
	require.True(t, isTransactionAlreadyRefundedError(err), "a second refund must be refused: %v", err)
	_, err = v.b.RefundTransaction(ctx, v.voided.TransactionID, false)
	require.True(t, isTransactionAlreadyRefundedError(err), "a second queued refund must be refused: %v", err)
	again, _ := v.balances(t)
	requireBalanceAmounts(t, again, "10000", "6000", "0")
}

func TestVoidRefundCanBeRetriedAfterSeveralRejections(t *testing.T) {
	ctx := context.Background()
	v := newVoidedHold(t, false, false)
	v.drainSource(t)

	seen := map[string]bool{}
	for attempt := 0; attempt < 3; attempt++ {
		queued, err := v.b.RefundTransaction(ctx, v.voided.TransactionID, false)
		require.NoError(t, err, "attempt %d", attempt+1)
		require.False(t, seen[queued.Reference], "reference %s was reused", queued.Reference)
		seen[queued.Reference] = true

		// While an attempt is still queued, another one is a duplicate.
		_, err = v.b.RefundTransaction(ctx, v.voided.TransactionID, false)
		require.True(t, isTransactionAlreadyRefundedError(err), "attempt %d in flight: %v", attempt+1, err)

		rejectQueuedRefund(t, v.b, queued)
	}

	recordAppliedTxn(t, v.b, v.other.BalanceID, v.source.BalanceID, 70)
	refund, err := v.b.RefundTransaction(ctx, v.voided.TransactionID, true)
	require.NoError(t, err)
	require.Equal(t, StatusInflight, refund.Status)
	require.False(t, seen[refund.Reference])
}

func TestRejectedRefundOfAppliedTransactionDoesNotBlockARetry(t *testing.T) {
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	src, dst := newBalancePair(t, ds)
	txn := recordAppliedTxn(t, b, src.BalanceID, dst.BalanceID, 100)

	first, err := b.RefundTransaction(ctx, txn.TransactionID, false)
	require.NoError(t, err)
	rejectQueuedRefund(t, b, first)

	refund, err := b.RefundTransaction(ctx, txn.TransactionID, true)
	require.NoError(t, err)
	require.Equal(t, StatusApplied, refund.Status)
	require.True(t, model.IsRefundReference(txn.TransactionID, refund.Reference))

	_, err = b.RefundTransaction(ctx, txn.TransactionID, true)
	require.True(t, isTransactionAlreadyRefundedError(err), "%v", err)

	// The retried refund is itself a refund row: a refund of its parent must
	// not pick it up as something to reverse.
	refundable, err := b.GetRefundableTransactionsByParentID(ctx, txn.TransactionID, 100, 0)
	require.NoError(t, err)
	for _, r := range refundable {
		require.NotEqual(t, refund.TransactionID, r.TransactionID, "a retried refund row must not be refundable")
	}
}

// Several callers refund the same voided hold at once, after an earlier
// attempt was rejected. Exactly one reopening may happen.
func TestConcurrentRetriesOfRejectedVoidRefundReopenOnce(t *testing.T) {
	for _, skipQueue := range []bool{true, false} {
		name := "queued"
		if skipQueue {
			name = "sync"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			v := newVoidedHold(t, false, false)
			v.drainSource(t)
			first, err := v.b.RefundTransaction(ctx, v.voided.TransactionID, false)
			require.NoError(t, err)
			rejectQueuedRefund(t, v.b, first)
			recordAppliedTxn(t, v.b, v.other.BalanceID, v.source.BalanceID, 70)

			const callers = 8
			var wg sync.WaitGroup
			errs := make([]error, callers)
			wins := make([]*model.Transaction, callers)
			start := make(chan struct{})
			for i := 0; i < callers; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					<-start
					wins[i], errs[i] = v.b.RefundTransaction(ctx, v.voided.TransactionID, skipQueue)
				}(i)
			}
			close(start)
			wg.Wait()

			succeeded := 0
			for i := range errs {
				if errs[i] == nil {
					succeeded++
					continue
				}
				// A loser either finds the refund done, or finds the refund lock
				// taken by the winner.
				require.True(t, isTransactionAlreadyRefundedError(errs[i]) || strings.Contains(errs[i].Error(), "failed to acquire lock for refund"),
					"loser %d: %v", i, errs[i])
			}
			require.Equal(t, 1, succeeded, "exactly one refund may go through")

			if skipQueue {
				source, destination := v.balances(t)
				requireBalanceAmounts(t, source, "10000", "6000", "0")
				requireBalanceAmounts(t, destination, "0", "0", "6000")
			}
		})
	}
}

// A caller whose lock lapsed can race another one to the same attempt number.
// The unique reference is what stops the second reopening, and it reads as a
// replay, not as a failure.
func TestSameAttemptReferenceIsRefusedAsAlreadyRefunded(t *testing.T) {
	ctx := context.Background()
	v := newVoidedHold(t, false, false)

	ref, err := v.b.nextRefundReference(ctx, v.voided.TransactionID)
	require.NoError(t, err)
	_, err = v.b.RefundTransaction(ctx, v.voided.TransactionID, true)
	require.NoError(t, err)

	// Queue a second reopening under the reference the first one just took.
	for _, skipQueue := range []bool{true, false} {
		racer := prepareRefundTransaction(v.voided, RefundOptions{SkipQueue: skipQueue})
		racer.Reference = ref
		_, err = v.b.queueRefund(ctx, racer, v.voided.TransactionID)
		require.True(t, isTransactionAlreadyRefundedError(err), "skip_queue=%t: %v", skipQueue, err)
	}
	source, _ := v.balances(t)
	requireBalanceAmounts(t, source, "10000", "6000", "0")
}
