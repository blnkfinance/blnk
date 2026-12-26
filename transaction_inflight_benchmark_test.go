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
	"io"
	"math/big"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	redlock "github.com/blnkfinance/blnk/internal/lock"
	"github.com/sirupsen/logrus"
)

// BenchmarkCommitInflightTransaction settles holds against real Postgres and
// Redis. Run it with a fixed iteration count, for example -benchtime=1000x:
// the holds are recorded before the timer starts, and in same_hold each commit
// adds a row to the total the next one has to sum.
func BenchmarkCommitInflightTransaction(b *testing.B) {
	logrus.SetOutput(io.Discard)
	for _, bc := range []struct {
		name     string
		callers  int
		sameHold bool
	}{
		{"sequential", 1, false},
		{"parallel_same_balances", 8, false},
		{"parallel_partials_same_hold", 8, true},
	} {
		b.Run(bc.name, func(b *testing.B) {
			blnk, ds := newHoldSettlementBlnk(b)
			src, dst := newBalancePair(b, ds)
			ids := make([]string, b.N)
			amount := big.NewInt(0)
			if bc.sameHold {
				hold := recordInflightTxn(b, blnk, src.BalanceID, dst.BalanceID, float64(b.N))
				for i := range ids {
					ids[i] = hold.TransactionID
				}
				amount.SetInt64(100)
			} else {
				for i := range ids {
					ids[i] = recordInflightTxn(b, blnk, src.BalanceID, dst.BalanceID, 1).TransactionID
				}
			}

			latencies := make([]time.Duration, b.N)
			var next atomic.Int64
			var wg sync.WaitGroup
			b.ReportAllocs()
			b.ResetTimer()
			for range bc.callers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for {
						i := int(next.Add(1)) - 1
						if i >= b.N {
							return
						}
						start := time.Now()
						_, err := blnk.CommitInflightTransaction(context.Background(), ids[i], new(big.Int).Set(amount))
						// The hold lock does not wait, so a busy hold is retried.
						for errors.Is(err, redlock.ErrLockHeld) || errors.Is(err, redlock.ErrLockWaitTimeout) {
							time.Sleep(time.Millisecond)
							_, err = blnk.CommitInflightTransaction(context.Background(), ids[i], new(big.Int).Set(amount))
						}
						if err != nil {
							b.Error(err)
							return
						}
						latencies[i] = time.Since(start)
					}
				}()
			}
			wg.Wait()
			b.StopTimer()

			slices.Sort(latencies)
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "commits/s")
			for _, p := range []struct {
				q    int
				unit string
			}{{50, "p50-ms"}, {95, "p95-ms"}, {99, "p99-ms"}} {
				b.ReportMetric(float64(latencies[(b.N-1)*p.q/100].Microseconds())/1000, p.unit)
			}
		})
	}
}
