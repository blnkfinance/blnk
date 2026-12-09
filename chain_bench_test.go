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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/brianvoe/gofakeit/v6"
	"github.com/stretchr/testify/require"

	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/model"
)

// BenchmarkRecordTransaction_HashChain measures how fast transactions can be
// written straight to the database with the hash chain off and on. Each parallel
// worker uses its own pair of balances, so the numbers show database and chainer
// cost rather than contention on one balance. With the chain on, the processor
// runs the whole time at a 1 second poll and trailing delay, so sealing happens
// while the load is running; "sealed" reports how many rows it sealed meanwhile.
//
// Run it against a scratch database:
//
//	go test -run '^$' -bench HashChain -benchtime 10s -count 3 .
func BenchmarkRecordTransaction_HashChain(b *testing.B) {
	for _, mode := range []struct {
		name    string
		chained bool
	}{{"off", false}, {"on", true}} {
		b.Run(mode.name, func(b *testing.B) {
			blnk, ds := newScratchChainBlnk(b, config.HashChainConfig{Enabled: mode.chained})

			var proc *ChainProcessor
			if mode.chained {
				proc = NewChainProcessor(blnk)
				proc.pollInterval = time.Second
				proc.trailingDelay = time.Second
				proc.batchSize = 1000
				proc.Start(context.Background())
			}

			var pairMu sync.Mutex
			var failed atomic.Int64
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				pairMu.Lock()
				src, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: "general_ledger_id"})
				require.NoError(b, err)
				dst, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: "general_ledger_id"})
				require.NoError(b, err)
				pairMu.Unlock()

				for pb.Next() {
					draft := &model.Transaction{
						TransactionID:  model.GenerateUUIDWithSuffix("txn"),
						Reference:      "ref_" + gofakeit.UUID(),
						Source:         src.BalanceID,
						Destination:    dst.BalanceID,
						Amount:         1,
						Precision:      100,
						Currency:       "USD",
						AllowOverdraft: true,
						SkipQueue:      true,
						Status:         StatusApplied,
					}
					model.ApplyPrecision(draft)
					if _, err := blnk.RecordTransaction(context.Background(), draft); err != nil {
						failed.Add(1)
					}
				}
			})
			b.StopTimer()
			require.Zero(b, failed.Load(), "transactions failed during the benchmark")

			if proc != nil {
				// Let the chainer finish what the load left behind, then stop it.
				time.Sleep(3 * time.Second)
				proc.Stop()
				var sealed int64
				require.NoError(b, ds.Conn.QueryRow(`SELECT count(*) FROM blnk.transactions WHERE chain_seq IS NOT NULL`).Scan(&sealed))
				b.ReportMetric(float64(sealed), "sealed")
			}
		})
	}
}
