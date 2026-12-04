package blnk

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

type lineageWorkerBlockingSource struct {
	database.IDataSource
	claims    chan context.Context
	active    atomic.Int32
	maxActive atomic.Int32
}

func (d *lineageWorkerBlockingSource) ClaimPendingOutboxEntries(ctx context.Context, _ int, _ time.Duration) ([]model.LineageOutbox, error) {
	active := d.active.Add(1)
	defer d.active.Add(-1)
	for old := d.maxActive.Load(); active > old; old = d.maxActive.Load() {
		if d.maxActive.CompareAndSwap(old, active) {
			break
		}
	}
	select {
	case d.claims <- ctx:
	default:
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestLineageWorkerCancellationAllowsRestart(t *testing.T) {
	ds := &lineageWorkerBlockingSource{claims: make(chan context.Context, 8)}
	p := NewLineageOutboxProcessor(&Blnk{datasource: ds}).WithPollInterval(time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	p.Start(ctx)
	select {
	case <-ds.claims:
	case <-time.After(time.Second):
		t.Fatal("worker did not claim work")
	}
	cancel()
	require.Eventually(t, func() bool { return !p.IsRunning() }, time.Second, time.Millisecond)
	restartCtx, cancelRestart := context.WithCancel(context.Background())
	defer cancelRestart()
	p.Start(restartCtx)
	select {
	case <-ds.claims:
	case <-time.After(time.Second):
		t.Fatal("worker did not restart after cancellation")
	}
	stopped := make(chan struct{})
	go func() { p.Stop(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("Stop did not cancel active claim")
	}
	require.False(t, p.IsRunning())
	require.Zero(t, ds.active.Load())
	require.Equal(t, int32(1), ds.maxActive.Load())
}

func TestLineageWorkerConcurrentStartStopNeverOverlaps(t *testing.T) {
	ds := &lineageWorkerBlockingSource{claims: make(chan context.Context, 128)}
	p := NewLineageOutboxProcessor(&Blnk{datasource: ds}).WithPollInterval(time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var callers sync.WaitGroup
	for i := 0; i < 16; i++ {
		callers.Add(1)
		go func() {
			defer callers.Done()
			for j := 0; j < 20; j++ {
				p.Start(ctx)
				p.Stop()
			}
		}()
	}
	finished := make(chan struct{})
	go func() { callers.Wait(); close(finished) }()
	select {
	case <-finished:
	case <-time.After(3 * time.Second):
		t.Fatal("concurrent worker lifecycle deadlocked")
	}
	p.Stop()
	require.False(t, p.IsRunning())
	require.Zero(t, ds.active.Load())
	require.LessOrEqual(t, ds.maxActive.Load(), int32(1))
}
