package blnk

import (
	"context"
	"errors"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestQueuedAtomicWorkerRestoresDurableAbortBeforePosting(t *testing.T) {
	b, ds, server, _ := newPostingFailureBlnk(t)
	ctx := context.Background()
	const batchID = "bulk_durable_enqueue_abort"
	txn := postingTxn("pending-sibling", 30)
	txn.Atomic = true
	txn.MetaData = map[string]interface{}{"QUEUED_PARENT_TRANSACTION": batchID}
	ds.On("BatchHasRejectedTransaction", mock.Anything, batchID).Run(func(mock.Arguments) {
		assert.True(t, server.Exists(atomicBatchLockKey(batchID)), "durable failure must be checked under the same lock as posting")
	}).Return(true, nil).Once()
	var rejected int
	process := func(failed bool) error {
		require.True(t, failed, "a lost Redis marker must not allow an aborted batch's next payment to post")
		require.True(t, server.Exists(atomicBatchFailedKey(batchID)), "restore the marker before invoking the worker")
		rejected++
		return nil
	}
	require.NoError(t, b.WithQueuedAtomicBatch(ctx, txn, process))
	require.NoError(t, b.WithQueuedAtomicBatch(ctx, txn, process))
	assert.Equal(t, 2, rejected, "later workers use the restored marker")
	assert.Equal(t, []string{atomicBatchFailedKey(batchID)}, server.Keys(), "the batch lock is released without reporting success")
}

func TestQueuedAtomicWorkerCannotPostWhenDurableAbortLookupFails(t *testing.T) {
	b, ds, server, _ := newPostingFailureBlnk(t)
	const batchID = "bulk_abort_lookup_failure"
	txn := postingTxn("pending-sibling", 30)
	txn.Atomic = true
	txn.MetaData = map[string]interface{}{"QUEUED_PARENT_TRANSACTION": batchID}
	failure := errors.New("durable abort lookup unavailable")
	ds.On("BatchHasRejectedTransaction", mock.Anything, batchID).Return(false, failure).Once()
	called := false
	err := b.WithQueuedAtomicBatch(context.Background(), txn, func(bool) error {
		called = true
		return nil
	})
	require.ErrorIs(t, err, failure)
	assert.False(t, called, "an unknown batch outcome must be retried before any payment is posted")
	assert.Empty(t, server.Keys(), "a failed lookup must release the batch lock without fabricating an abort")
}

func TestQueuedAtomicWorkerProceedsWhenNoDurableAbortExists(t *testing.T) {
	b, ds, server, _ := newPostingFailureBlnk(t)
	const batchID = "bulk_unfailed"
	txn := postingTxn("pending-sibling", 30)
	txn.Atomic = true
	txn.MetaData = map[string]interface{}{"QUEUED_PARENT_TRANSACTION": batchID}
	ds.On("BatchHasRejectedTransaction", mock.Anything, batchID).Return(false, nil).Once()
	called := false
	require.NoError(t, b.WithQueuedAtomicBatch(context.Background(), txn, func(failed bool) error {
		called = true
		assert.False(t, failed)
		assert.True(t, server.Exists(atomicBatchLockKey(batchID)))
		return nil
	}))
	assert.True(t, called)
	assert.Empty(t, server.Keys())
}

func TestQueuedAtomicWorkerRetriesFailedAbortMarkerRestoration(t *testing.T) {
	b, ds, server, _ := newPostingFailureBlnk(t)
	const batchID = "bulk_abort_marker_restore_failure"
	txn := postingTxn("pending-sibling", 30)
	txn.Atomic = true
	txn.MetaData = map[string]interface{}{"QUEUED_PARENT_TRANSACTION": batchID}
	// Install the hook before the client's first command so connection setup
	// cannot race with hook registration.
	hook := new(failingMarkHook)
	hook.on.Store(true)
	b.redis.(*redis.Client).AddHook(hook)
	ds.On("BatchHasRejectedTransaction", mock.Anything, batchID).Return(true, nil).Twice()
	called := false
	err := b.WithQueuedAtomicBatch(context.Background(), txn, func(bool) error {
		called = true
		return nil
	})
	require.ErrorContains(t, err, "injected: redis unavailable")
	assert.False(t, called)
	assert.Empty(t, server.Keys(), "a failed restore must release the lock for retry")
	hook.on.Store(false)
	require.NoError(t, b.WithQueuedAtomicBatch(context.Background(), txn, func(failed bool) error {
		called = true
		assert.True(t, failed)
		return nil
	}))
	assert.True(t, called)
	assert.Equal(t, []string{atomicBatchFailedKey(batchID)}, server.Keys())
}
