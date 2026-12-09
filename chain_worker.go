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
	"sync"
	"time"

	"github.com/blnkfinance/blnk/internal/metrics"
	"github.com/blnkfinance/blnk/model"
	"github.com/sirupsen/logrus"
)

// maxBatchesPerTick bounds how much a single tick chains so a large backfill
// never starves the ticker; the next tick simply continues.
const maxBatchesPerTick = 50

// chainErrorLogInterval limits how often the same chainer failure is logged, so
// a persistent problem (for example a database that has not been migrated yet)
// shows up in the logs without filling them every poll tick.
const chainErrorLogInterval = 5 * time.Minute

// ChainProcessor seals transactions into the tamper-evident hash chain off the
// hot path. It polls for unchained rows and links them in a single DB
// transaction per batch — modeled on LineageOutboxProcessor.
type ChainProcessor struct {
	blnk          *Blnk
	pollInterval  time.Duration
	batchSize     int
	trailingDelay time.Duration
	stopCh        chan struct{}
	wg            sync.WaitGroup
	running       bool
	mu            sync.Mutex

	// lastErrLog and suppressedErrs throttle repeated failure logs. They are only
	// touched from the processor loop.
	lastErrLog     time.Time
	suppressedErrs int
}

// NewChainProcessor builds a ChainProcessor from the HashChain config (with safe
// fallbacks).
func NewChainProcessor(blnk *Blnk) *ChainProcessor {
	hc := blnk.Config().Transaction.HashChain
	pollInterval := hc.PollInterval
	if pollInterval <= 0 {
		pollInterval = 5 * time.Second
	}
	batchSize := hc.BatchSize
	if batchSize <= 0 {
		batchSize = 1000
	}
	trailingDelay := hc.TrailingDelay
	if trailingDelay <= 0 {
		trailingDelay = 30 * time.Second
	}
	return &ChainProcessor{
		blnk:          blnk,
		pollInterval:  pollInterval,
		batchSize:     batchSize,
		trailingDelay: trailingDelay,
		stopCh:        make(chan struct{}),
	}
}

// StartHashChainIfEnabled starts the hash-chain processor unless the chain has
// been turned off in config (transaction.hash_chain.enabled=false or
// BLNK_TRANSACTION_HASHCHAIN_ENABLED=false). It returns nil when the chain is
// off. The caller stops the returned processor on shutdown.
func StartHashChainIfEnabled(ctx context.Context, blnk *Blnk) *ChainProcessor {
	hc := blnk.Config().Transaction.HashChain
	if !hc.Enabled {
		logrus.Info("Hash chain is off (transaction.hash_chain.enabled is false)")
		return nil
	}
	p := NewChainProcessor(blnk)
	p.Start(ctx)
	logrus.Info("Hash chain is on; set BLNK_TRANSACTION_HASHCHAIN_ENABLED=false to turn it off")
	return p
}

// Start launches the background chainer loop.
func (p *ChainProcessor) Start(ctx context.Context) {
	p.mu.Lock()
	if p.running {
		p.mu.Unlock()
		return
	}
	p.running = true
	p.stopCh = make(chan struct{})
	p.mu.Unlock()

	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		p.run(ctx)
	}()
	logrus.Info("Hash-chain processor started")
}

// Stop signals the loop to exit and waits for it.
func (p *ChainProcessor) Stop() {
	p.mu.Lock()
	if !p.running {
		p.mu.Unlock()
		return
	}
	p.running = false
	close(p.stopCh)
	p.mu.Unlock()

	p.wg.Wait()
	logrus.Info("Hash-chain processor stopped")
}

// IsRunning reports whether the loop is active.
func (p *ChainProcessor) IsRunning() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.running
}

func (p *ChainProcessor) run(ctx context.Context) {
	ticker := time.NewTicker(p.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-p.stopCh:
			return
		case <-ticker.C:
			p.processTick(ctx)
		}
	}
}

// processTick chains as many batches as are ready (bounded), then records metrics.
func (p *ChainProcessor) processTick(ctx context.Context) {
	cutoff := time.Now().UTC().Add(-p.trailingDelay)
	for i := 0; i < maxBatchesPerTick; i++ {
		n, err := p.blnk.datasource.ChainPendingTransactions(ctx, cutoff, p.batchSize)
		if err != nil {
			p.logSealError(err)
			break
		}
		if n < p.batchSize {
			break // caught up
		}
	}
	p.recordMetrics(ctx, cutoff)
}

// logSealError logs a failed batch at most once per chainErrorLogInterval,
// noting how many repeats were left out.
func (p *ChainProcessor) logSealError(err error) {
	if !p.lastErrLog.IsZero() && time.Since(p.lastErrLog) < chainErrorLogInterval {
		p.suppressedErrs++
		return
	}
	entry := logrus.WithError(err)
	if p.suppressedErrs > 0 {
		entry = entry.WithField("repeats_since_last_log", p.suppressedErrs)
	}
	entry.Error("hash-chain: failed to seal batch")
	p.lastErrLog = time.Now()
	p.suppressedErrs = 0
}

func (p *ChainProcessor) recordMetrics(ctx context.Context, cutoff time.Time) {
	if state, err := p.blnk.datasource.GetChainState(ctx); err == nil {
		metrics.ChainHeadSeq.Record(ctx, state.LastSeq)
		metrics.ChainLagSeconds.Record(ctx, time.Since(state.UpdatedAt).Seconds())
	}
	if backlog, err := p.blnk.datasource.CountUnchainedTransactions(ctx, cutoff); err == nil {
		metrics.ChainBacklog.Record(ctx, backlog)
	}
}

// ChainBacklog returns how many transactions are not yet sealed into the chain
// (capped, see database.ChainBacklogCountCap). Rows younger than the trailing
// delay are not counted. verify-chain uses it to say that older history is still
// being sealed, which is not a break in the chain.
func (l *Blnk) ChainBacklog(ctx context.Context) (int64, error) {
	delay := l.Config().Transaction.HashChain.TrailingDelay
	if delay <= 0 {
		delay = 30 * time.Second
	}
	return l.datasource.CountUnchainedTransactions(ctx, time.Now().UTC().Add(-delay))
}

// ChainVerifyResult is the outcome of replaying the chain from genesis.
type ChainVerifyResult struct {
	Verified    bool
	LastSeq     int64
	HeadHash    string
	BrokenSeq   int64
	BrokenTxnID string
	Reason      string
}

// VerifyChain replays the whole chain from genesis, checking that each row's
// chain_seq is contiguous, its chain_prev_hash matches the running head, and its
// recomputed hash matches the stored chain_hash. It reports the first broken
// link, or success with the final head. progress (optional) is called with each
// verified seq.
func (l *Blnk) VerifyChain(ctx context.Context, progress func(seq int64)) (ChainVerifyResult, error) {
	state, err := l.datasource.GetChainState(ctx)
	if err != nil {
		return ChainVerifyResult{}, err
	}

	head := state.GenesisHash
	var lastSeq int64
	expectedSeq := int64(1)
	const page = 1000

replay:
	for lastSeq < state.LastSeq {
		rows, err := l.datasource.GetChainedTransactionsAfter(ctx, lastSeq, page)
		if err != nil {
			return ChainVerifyResult{}, err
		}
		if len(rows) == 0 {
			break
		}
		for _, ct := range rows {
			if ct.ChainSeq != expectedSeq {
				return ChainVerifyResult{BrokenSeq: ct.ChainSeq, BrokenTxnID: ct.Row.TransactionID,
					Reason: fmt.Sprintf("non-contiguous chain_seq: expected %d, got %d", expectedSeq, ct.ChainSeq)}, nil
			}
			// Rows past state.LastSeq were sealed after chain_state was read.
			if ct.ChainSeq > state.LastSeq {
				break replay
			}
			if ct.ChainPrevHash != head {
				return ChainVerifyResult{BrokenSeq: ct.ChainSeq, BrokenTxnID: ct.Row.TransactionID,
					Reason: "chain_prev_hash does not match the running head"}, nil
			}
			if model.ComputeChainHash(head, ct.Row) != ct.ChainHash {
				return ChainVerifyResult{BrokenSeq: ct.ChainSeq, BrokenTxnID: ct.Row.TransactionID,
					Reason: "recomputed hash does not match stored chain_hash"}, nil
			}
			head = ct.ChainHash
			lastSeq = ct.ChainSeq
			expectedSeq++
			if progress != nil {
				progress(lastSeq)
			}
		}
	}

	// The replay must reach the recorded length and match the recorded head there;
	// otherwise the newest sealed rows were deleted.
	if lastSeq != state.LastSeq {
		return ChainVerifyResult{BrokenSeq: lastSeq + 1,
			Reason: fmt.Sprintf("chain ends at seq %d but chain_state.last_seq is %d", lastSeq, state.LastSeq)}, nil
	}
	if head != state.HeadHash {
		return ChainVerifyResult{BrokenSeq: lastSeq, Reason: "replayed head does not match chain_state head_hash"}, nil
	}

	return ChainVerifyResult{Verified: true, LastSeq: lastSeq, HeadHash: head}, nil
}
