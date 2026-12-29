package redlock

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMultiLocker_LocalGate_FIFOOrder(t *testing.T) {
	_, client := newScriptClient(t)
	ctx := context.Background()

	holder := NewMultiLocker(client, []string{"bal-1", "bal-2"}, "holder")
	require.NoError(t, holder.Lock(ctx, 5*time.Second))

	const n = 5
	var (
		mu    sync.Mutex
		order []int
		wg    sync.WaitGroup
	)
	for i := 0; i < n; i++ {
		i := i
		enqueued := make(chan struct{})
		wg.Add(1)
		go func() {
			defer wg.Done()
			m := NewMultiLocker(client, []string{"bal-2", fmt.Sprintf("bal-other-%d", i)}, fmt.Sprintf("w-%d", i))
			close(enqueued)
			require.NoError(t, m.WaitLock(ctx, 5*time.Second, 2*time.Second))
			mu.Lock()
			order = append(order, i)
			mu.Unlock()
			time.Sleep(2 * time.Millisecond)
			require.NoError(t, m.Unlock(ctx))
		}()
		<-enqueued
		// Wait until this waiter is actually queued in the local gate before starting the next.
		require.Eventually(t, func() bool {
			g := peekLocalGate(client)
			if g == nil {
				return false
			}
			g.mu.Lock()
			defer g.mu.Unlock()
			return len(g.waiters) == i+1
		}, time.Second, time.Millisecond)
	}

	require.NoError(t, holder.Unlock(ctx))
	wg.Wait()

	assert.Equal(t, []int{0, 1, 2, 3, 4}, order, "overlapping waiters should acquire in FIFO order")
	assert.Nil(t, peekLocalGate(client), "gate entry should be cleaned up once all locks are released")
}

func TestMultiLocker_LocalGate_DisjointKeysRunInParallel(t *testing.T) {
	_, client := newScriptClient(t)
	ctx := context.Background()

	m1 := NewMultiLocker(client, []string{"a", "b"}, "v1")
	require.NoError(t, m1.Lock(ctx, 5*time.Second))
	defer func() { _ = m1.Unlock(ctx) }()

	m2 := NewMultiLocker(client, []string{"c", "d"}, "v2")
	require.NoError(t, m2.WaitLock(ctx, 5*time.Second, 500*time.Millisecond))
	require.NoError(t, m2.Unlock(ctx))
}

func TestMultiLocker_LocalGate_CancelUnblocksLaterWaiter(t *testing.T) {
	_, client := newScriptClient(t)
	ctx := context.Background()

	// Holder owns "a". Waiter 1 wants {"a", "b"} (blocked on "a", reserves "b").
	// Waiter 2 wants {"b", "c"} (blocked only by Waiter 1's reservation of "b").
	// Cancelling Waiter 1 must immediately unblock Waiter 2.
	holder := NewMultiLocker(client, []string{"a"}, "h")
	require.NoError(t, holder.Lock(ctx, 5*time.Second))
	defer func() { _ = holder.Unlock(ctx) }()

	ctx1, cancel1 := context.WithCancel(ctx)
	w1Done := make(chan error, 1)
	go func() {
		m1 := NewMultiLocker(client, []string{"a", "b"}, "w1")
		w1Done <- m1.WaitLock(ctx1, 5*time.Second, 2*time.Second)
	}()
	require.Eventually(t, func() bool {
		g := peekLocalGate(client)
		if g == nil {
			return false
		}
		g.mu.Lock()
		defer g.mu.Unlock()
		return len(g.waiters) == 1
	}, time.Second, time.Millisecond)

	w2Done := make(chan error, 1)
	go func() {
		m2 := NewMultiLocker(client, []string{"b", "c"}, "w2")
		if err := m2.WaitLock(ctx, 5*time.Second, 2*time.Second); err != nil {
			w2Done <- err
			return
		}
		w2Done <- m2.Unlock(ctx)
	}()
	require.Eventually(t, func() bool {
		g := peekLocalGate(client)
		if g == nil {
			return false
		}
		g.mu.Lock()
		defer g.mu.Unlock()
		return len(g.waiters) == 2
	}, time.Second, time.Millisecond)

	cancel1()
	err1 := <-w1Done
	require.ErrorIs(t, err1, context.Canceled)

	select {
	case err2 := <-w2Done:
		require.NoError(t, err2)
	case <-time.After(500 * time.Millisecond):
		t.Fatal("waiter 2 remained blocked after waiter 1 cancelled")
	}
}

func TestMultiLocker_LocalGate_Timeout(t *testing.T) {
	_, client := newScriptClient(t)
	ctx := context.Background()

	holder := NewMultiLocker(client, []string{"k1", "k2"}, "h")
	require.NoError(t, holder.Lock(ctx, 5*time.Second))
	defer func() { _ = holder.Unlock(ctx) }()

	w := NewMultiLocker(client, []string{"k2", "k3"}, "w")
	err := w.WaitLock(ctx, 5*time.Second, 30*time.Millisecond)
	require.Error(t, err)
	assert.True(t, errors.Is(err, ErrLockWaitTimeout))
}

func TestMultiLocker_LocalGate_TTLExpiryWithoutUnlock(t *testing.T) {
	mr, client := newScriptClient(t)
	ctx := context.Background()

	holder := NewMultiLocker(client, []string{"ttl-1", "ttl-2"}, "h")
	require.NoError(t, holder.Lock(ctx, 40*time.Millisecond))

	go func() {
		time.Sleep(50 * time.Millisecond)
		mr.FastForward(100 * time.Millisecond)
	}()

	next := NewMultiLocker(client, []string{"ttl-2", "ttl-3"}, "next")
	require.NoError(t, next.WaitLock(ctx, 5*time.Second, time.Second))
	require.NoError(t, next.Unlock(ctx))
}
