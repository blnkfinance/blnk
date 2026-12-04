package blnk

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newBatchProcessingTestBlnk(batchSize, queueSize int) *Blnk {
	return &Blnk{config: &config.Configuration{Transaction: config.TransactionConfig{
		BatchSize: batchSize, MaxQueueSize: queueSize,
	}}}
}

func TestBatchProcessingWaitsForAcceptedWorkAfterFetchFailure(t *testing.T) {
	b := newBatchProcessingTestBlnk(1, 1)
	fetchFailure := errors.New("next page unavailable")
	workerFailure := errors.New("second reversal unavailable")
	accepted := make(chan struct{})
	fetchFailed := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	finish := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(finish)
	first := &model.Transaction{TransactionID: "first"}
	second := &model.Transaction{TransactionID: "second"}
	fetch := func(_ context.Context, _ string, _ int, offset int64) ([]*model.Transaction, error) {
		switch offset {
		case 0:
			return []*model.Transaction{first, second}, nil
		default:
			<-accepted
			close(fetchFailed)
			return nil, fetchFailure
		}
	}
	worker := func(_ context.Context, jobs <-chan *model.Transaction, results chan<- BatchJobResult, wg *sync.WaitGroup, _ *big.Int) {
		defer wg.Done()
		for txn := range jobs {
			if txn == first {
				close(accepted)
				<-release
				results <- BatchJobResult{Txn: txn}
			} else {
				results <- BatchJobResult{Error: workerFailure}
			}
		}
	}
	type outcome struct {
		txns []*model.Transaction
		err  error
	}
	done := make(chan outcome, 1)
	go func() {
		txns, err := b.ProcessTransactionInBatches(context.Background(), "parent", big.NewInt(0), 1, false, fetch, worker)
		done <- outcome{txns, err}
	}()
	<-fetchFailed
	select {
	case got := <-done:
		finish()
		t.Fatalf("returned while accepted work was still active: transactions=%v, error=%v", got.txns, got.err)
	case <-time.After(50 * time.Millisecond):
	}
	finish()
	select {
	case got := <-done:
		require.Equal(t, []*model.Transaction{first}, got.txns, "the caller must see every completed reversal")
		require.ErrorIs(t, got.err, fetchFailure)
		require.ErrorIs(t, got.err, workerFailure, "a fetch failure must not hide an accepted job's failure")
	case <-time.After(3 * time.Second):
		t.Fatal("batch did not finish after accepted jobs completed")
	}
}

func TestBatchProcessingStreamingDrainsWorkersAndPreservesFailures(t *testing.T) {
	for _, failFetch := range []bool{false, true} {
		t.Run(fmt.Sprintf("fetch-error=%t", failFetch), func(t *testing.T) {
			b := newBatchProcessingTestBlnk(2, 1)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			fetchFailure := errors.New("last page unavailable")
			workerFailure := errors.New("reversal rejected")
			var completed atomic.Int32
			var offsets []int64
			fetch := func(_ context.Context, parent string, size int, offset int64) ([]*model.Transaction, error) {
				assert.Equal(t, "parent", parent)
				assert.Equal(t, 2, size)
				offsets = append(offsets, offset)
				if offset == 6 {
					if failFetch {
						return nil, fetchFailure
					}
					return nil, nil
				}
				return []*model.Transaction{{TransactionID: fmt.Sprint(offset)}, {TransactionID: fmt.Sprint(offset + 1)}}, nil
			}
			worker := func(ctx context.Context, jobs <-chan *model.Transaction, results chan<- BatchJobResult, wg *sync.WaitGroup, amount *big.Int) {
				defer wg.Done()
				assert.Equal(t, int64(42), amount.Int64())
				for txn := range jobs {
					result := BatchJobResult{Txn: txn}
					if txn.TransactionID == "3" {
						result = BatchJobResult{Error: workerFailure}
					}
					select {
					case results <- result:
						completed.Add(1)
					case <-ctx.Done():
						return
					}
				}
			}
			txns, err := b.ProcessTransactionInBatches(ctx, "parent", big.NewInt(42), 2, true, fetch, worker)
			require.Nil(t, txns, "streaming does not retain result transactions")
			require.ErrorIs(t, err, workerFailure)
			if failFetch {
				require.ErrorIs(t, err, fetchFailure)
			}
			require.Equal(t, int32(6), completed.Load(), "all accepted jobs finish before returning")
			require.Equal(t, []int64{0, 2, 4, 6}, offsets)
			require.NoError(t, ctx.Err(), "streaming must drain results even when they exceed channel capacity")
		})
	}
}

func TestBatchProcessingCancellationClosesJobsAndJoinsWorkers(t *testing.T) {
	b := newBatchProcessingTestBlnk(1, 0)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := make(chan struct{})
	workerDone := make(chan struct{})
	fetch := func(_ context.Context, _ string, _ int, offset int64) ([]*model.Transaction, error) {
		if offset == 0 {
			return []*model.Transaction{{TransactionID: "accepted"}, {TransactionID: "not-accepted"}}, nil
		}
		return nil, nil
	}
	worker := func(ctx context.Context, jobs <-chan *model.Transaction, results chan<- BatchJobResult, wg *sync.WaitGroup, _ *big.Int) {
		defer wg.Done()
		defer close(workerDone)
		<-jobs
		close(started)
		<-ctx.Done()
		results <- BatchJobResult{Error: ctx.Err()}
	}
	done := make(chan error, 1)
	go func() {
		_, err := b.ProcessTransactionInBatches(ctx, "parent", big.NewInt(0), 1, false, fetch, worker)
		done <- err
	}()
	<-started
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
		select {
		case <-workerDone:
		default:
			t.Fatal("canceled batch returned before worker exit")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("cancellation did not unblock the producer")
	}
}

func TestBatchProcessingRejectsInvalidWorkerAndQueueSettingsBeforeFetching(t *testing.T) {
	for _, tc := range []struct {
		name    string
		workers int
		queue   int
	}{
		{name: "no workers", workers: 0, queue: 1},
		{name: "negative workers", workers: -1, queue: 1},
		{name: "negative queue", workers: 1, queue: -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newBatchProcessingTestBlnk(1, tc.queue)
			fetch := func(context.Context, string, int, int64) ([]*model.Transaction, error) {
				t.Error("invalid batch must not query transactions")
				return nil, nil
			}
			worker := func(context.Context, <-chan *model.Transaction, chan<- BatchJobResult, *sync.WaitGroup, *big.Int) {
				t.Error("invalid batch must not start workers")
			}
			txns, err := b.ProcessTransactionInBatches(context.Background(), "parent", big.NewInt(0), tc.workers, false, fetch, worker)
			require.Error(t, err)
			require.Empty(t, txns)
		})
	}
}

func TestBatchProcessingDefaultsPageSizeAndReturnsSingleErrorUnchanged(t *testing.T) {
	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprintf("stream=%t", stream), func(t *testing.T) {
			b := newBatchProcessingTestBlnk(0, 0)
			failure := errors.New("reversal failed")
			fetch := func(_ context.Context, _ string, size int, offset int64) ([]*model.Transaction, error) {
				assert.Equal(t, 100, size)
				if offset == 0 {
					return []*model.Transaction{{TransactionID: "first"}}, nil
				}
				assert.Equal(t, int64(1), offset, "advance by actual page length")
				return nil, nil
			}
			worker := func(_ context.Context, jobs <-chan *model.Transaction, results chan<- BatchJobResult, wg *sync.WaitGroup, _ *big.Int) {
				defer wg.Done()
				for range jobs {
					results <- BatchJobResult{Error: failure}
				}
			}
			_, err := b.ProcessTransactionInBatches(context.Background(), "parent", big.NewInt(0), 1, stream, fetch, worker)
			require.Same(t, failure, err)
		})
	}
}
