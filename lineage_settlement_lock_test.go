package blnk

import (
	"context"
	"fmt"
	"math/big"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

// A commit or void that finds another worker settling the same parent must wait
// for it and return with the shadows settled, instead of returning at once and
// leaving the shadow balances to catch up on a later retry.
func TestLineageInflightSettlementWaitsForBusyParent(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping lineage integration test in short mode")
	}

	for _, action := range []string{"commit", "void"} {
		t.Run(action, func(t *testing.T) {
			ctx := context.Background()
			cnf := &config.Configuration{
				Redis:      config.RedisConfig{Dns: "localhost:6379"},
				DataSource: config.DataSourceConfig{Dns: "postgres://postgres:password@localhost:5432/blnk?sslmode=disable"},
				Queue: config.QueueConfig{
					WebhookQueue:     "webhook_queue_test",
					IndexQueue:       "index_queue_test",
					TransactionQueue: "transaction_queue_test",
					NumberOfQueues:   1,
				},
				Server: config.ServerConfig{SecretKey: "test-secret"},
				Transaction: config.TransactionConfig{
					BatchSize:        100,
					MaxQueueSize:     1000,
					LockDuration:     time.Second * 30,
					IndexQueuePrefix: "test_index",
				},
			}
			config.ConfigStore.Store(cnf)

			ds, err := database.NewDataSource(cnf)
			require.NoError(t, err)
			blnk, err := NewBlnk(ds)
			require.NoError(t, err)

			processor := NewLineageOutboxProcessor(blnk).WithPollInterval(100 * time.Millisecond)
			processor.Start(ctx)
			defer processor.Stop()

			suffix := fmt.Sprintf("%d", time.Now().UnixNano())
			identity, err := ds.CreateIdentity(model.Identity{FirstName: "Busy_" + suffix, LastName: "Test", Category: "individual"})
			require.NoError(t, err)
			balance, err := ds.CreateBalance(model.Balance{
				Currency:           "USD",
				LedgerID:           GeneralLedgerID,
				IdentityID:         identity.IdentityID,
				TrackFundLineage:   true,
				AllocationStrategy: "FIFO",
			})
			require.NoError(t, err)

			hold, err := blnk.QueueTransaction(ctx, &model.Transaction{
				Reference:      fmt.Sprintf("busy_%s_%s", action, suffix),
				Source:         "@world",
				Destination:    balance.BalanceID,
				Amount:         50,
				Currency:       "USD",
				AllowOverdraft: true,
				Precision:      100,
				Inflight:       true,
				SkipQueue:      true,
				MetaData:       map[string]interface{}{"BLNK_LINEAGE_PROVIDER": "paypal"},
			})
			require.NoError(t, err)
			mappings, err := pollForLineageMappings(ctx, ds, balance.BalanceID, 1, 100*time.Millisecond, 10*time.Second)
			require.NoError(t, err)
			require.Len(t, mappings, 1)

			// Another worker is settling this parent and finishes shortly.
			lockKey := "shadow-settlement:" + hold.TransactionID
			require.NoError(t, blnk.redis.Set(ctx, lockKey, "other-worker", 30*time.Second).Err())
			go func() {
				time.Sleep(500 * time.Millisecond)
				blnk.redis.Del(context.Background(), lockKey)
			}()
			started := time.Now()

			if action == "commit" {
				_, err = blnk.CommitInflightTransaction(ctx, hold.TransactionID, big.NewInt(5000))
			} else {
				_, err = blnk.VoidInflightTransaction(ctx, hold.TransactionID)
			}
			require.NoError(t, err)
			require.GreaterOrEqual(t, time.Since(started), 400*time.Millisecond, "the call must wait for the other worker")

			shadow, err := ds.GetBalanceByIDLite(mappings[0].ShadowBalanceID)
			require.NoError(t, err)
			require.Zero(t, shadow.InflightDebitBalance.Sign(), "shadow hold must be settled when the call returns")
			if action == "commit" {
				require.Zero(t, shadow.DebitBalance.Cmp(big.NewInt(5000)))
			} else {
				require.Zero(t, shadow.DebitBalance.Sign())
			}
		})
	}
}
