package blnk

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

type recoveryScanDatasource struct {
	database.IDataSource
	scan func(context.Context, time.Duration, int) ([]*model.Transaction, error)
}

func (d *recoveryScanDatasource) GetStuckQueuedTransactions(ctx context.Context, threshold time.Duration, _ *model.Transaction, limit int) ([]*model.Transaction, error) {
	return d.scan(ctx, threshold, limit)
}

func TestQueueRecoveryLifecycleContextCancellationAllowsRestart(t *testing.T) {
	var scans atomic.Int64
	ds := &recoveryScanDatasource{scan: func(ctx context.Context, threshold time.Duration, limit int) ([]*model.Transaction, error) {
		scans.Add(1)
		return nil, nil
	}}
	p := NewQueuedTransactionRecoveryProcessor(&Blnk{datasource: ds})
	p.pollInterval = time.Millisecond
	t.Cleanup(p.Stop)
	ctx, cancel := context.WithCancel(context.Background())
	p.Start(ctx)
	require.Eventually(t, func() bool { return scans.Load() > 0 }, time.Second, time.Millisecond)
	cancel()
	require.Eventually(t, func() bool { return !p.IsRunning() }, time.Second, time.Millisecond, "context cancellation must clear lifecycle state")
	before := scans.Load()
	p.Start(context.Background())
	require.Eventually(t, func() bool { return scans.Load() > before }, time.Second, time.Millisecond, "a canceled processor must be restartable")
	p.Stop()
	require.False(t, p.IsRunning())
	p.Stop() // Shutdown is idempotent.
}

func TestQueueRecoveryLifecycleStopCancelsAndWaitsForActiveScan(t *testing.T) {
	entered := make(chan struct{})
	canceled := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	var cancelOnce sync.Once
	ds := &recoveryScanDatasource{scan: func(ctx context.Context, threshold time.Duration, limit int) ([]*model.Transaction, error) {
		once.Do(func() { close(entered) })
		<-ctx.Done()
		cancelOnce.Do(func() { close(canceled) })
		<-release
		return nil, ctx.Err()
	}}
	p := NewQueuedTransactionRecoveryProcessor(&Blnk{datasource: ds})
	p.pollInterval = time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	p.Start(ctx)
	<-entered
	stopped := make(chan struct{})
	go func() { p.Stop(); close(stopped) }()
	select {
	case <-canceled:
	case <-time.After(time.Second):
		cancel()
		close(release)
		<-stopped
		t.Fatal("Stop did not cancel the in-progress database scan")
	}
	select {
	case <-stopped:
		t.Fatal("Stop returned before the scan released its resources")
	default:
	}
	// A restart during shutdown must not create an overlapping worker.
	p.Start(context.Background())
	close(release)
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("Stop did not return after the active scan exited")
	}
	require.False(t, p.IsRunning())
}

func TestQueueRecoveryLifecycleConcurrentStartStop(t *testing.T) {
	p := NewQueuedTransactionRecoveryProcessor(&Blnk{})
	p.pollInterval = time.Hour
	var callers sync.WaitGroup
	for i := 0; i < 16; i++ {
		callers.Add(1)
		go func() {
			defer callers.Done()
			for attempt := 0; attempt < 20; attempt++ {
				p.Start(context.Background())
				p.IsRunning()
				p.Stop()
			}
		}()
	}
	callers.Wait()
	p.Stop()
	require.False(t, p.IsRunning())
}

func TestQueueRecoveryStopsBeforeProcessingRowsAfterCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	ds := &recoveryScanDatasource{scan: func(context.Context, time.Duration, int) ([]*model.Transaction, error) {
		cancel()
		return []*model.Transaction{positiveStuckTxn()}, nil
	}}
	p := NewQueuedTransactionRecoveryProcessor(&Blnk{datasource: ds})
	p.processQueuedTransaction = func(context.Context, *model.Transaction, bool) (transactionExecutionResult, error) {
		t.Fatal("a canceled pass must not start another ledger mutation")
		return transactionExecutionResult{}, nil
	}
	count, err := p.recoverWithThreshold(ctx, time.Hour)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, count)
}

func TestQueueRecoveryScanFailureDoesNotClaimProgress(t *testing.T) {
	failure := errors.New("database read unavailable")
	ds := &recoveryScanDatasource{scan: func(context.Context, time.Duration, int) ([]*model.Transaction, error) {
		return nil, failure
	}}
	p := NewQueuedTransactionRecoveryProcessor(&Blnk{datasource: ds})
	count, err := p.recoverWithThreshold(context.Background(), time.Hour)
	require.ErrorIs(t, err, failure)
	require.Zero(t, count)
}

func TestQueueRecoveryManualThresholdHasMinimum(t *testing.T) {
	ds := &recoveryScanDatasource{scan: func(ctx context.Context, threshold time.Duration, limit int) ([]*model.Transaction, error) {
		require.Equal(t, 2*time.Minute, threshold)
		require.Equal(t, 100, limit)
		return nil, nil
	}}
	b := &Blnk{datasource: ds}
	count, err := b.RecoverQueuedTransactions(context.Background(), -time.Minute)
	require.NoError(t, err)
	require.Zero(t, count)
}

func TestQueueRecoveryCanceledBeforeScanDoesNoWork(t *testing.T) {
	ds := &recoveryScanDatasource{scan: func(context.Context, time.Duration, int) ([]*model.Transaction, error) {
		t.Fatal("a canceled pass must not query pending transactions")
		return nil, nil
	}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	p := NewQueuedTransactionRecoveryProcessor(&Blnk{datasource: ds})
	count, err := p.recoverWithThreshold(ctx, time.Hour)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, count)
}
