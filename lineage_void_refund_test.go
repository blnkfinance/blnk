package blnk

import (
	"context"
	"fmt"
	"math/big"
	"os"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type lineageVoidRefundEnv struct {
	ctx    context.Context
	ds     database.IDataSource
	blnk   *Blnk
	suffix string
}

func newLineageVoidRefundEnv(t *testing.T) *lineageVoidRefundEnv {
	t.Helper()
	if testing.Short() {
		t.Skip("Skipping lineage integration test in short mode")
	}

	ctx := context.Background()
	cnf := &config.Configuration{
		Redis: config.RedisConfig{Dns: "localhost:6379"},
		DataSource: config.DataSourceConfig{
			Dns: lineageTestDSN(),
		},
		Queue: config.QueueConfig{
			WebhookQueue:     "webhook_queue_void_refund",
			IndexQueue:       "index_queue_void_refund",
			TransactionQueue: "transaction_queue_void_refund",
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
	t.Cleanup(func() { _ = blnk.Close() })

	processor := NewLineageOutboxProcessor(blnk).WithPollInterval(100 * time.Millisecond)
	processor.Start(ctx)
	t.Cleanup(processor.Stop)

	return &lineageVoidRefundEnv{ctx: ctx, ds: ds, blnk: blnk, suffix: fmt.Sprintf("%d", time.Now().UnixNano())}
}

func (e *lineageVoidRefundEnv) trackedBalance(t *testing.T, name string) model.Balance {
	t.Helper()
	identity, err := e.ds.CreateIdentity(model.Identity{FirstName: name + "_" + e.suffix, LastName: "Test", Category: "individual"})
	require.NoError(t, err)
	balance, err := e.ds.CreateBalance(model.Balance{
		Currency: "USD", LedgerID: GeneralLedgerID, IdentityID: identity.IdentityID,
		TrackFundLineage: true, AllocationStrategy: "FIFO",
	})
	require.NoError(t, err)
	return balance
}

func (e *lineageVoidRefundEnv) eventually(t *testing.T, what string, condition func(*testing.T) bool) {
	t.Helper()
	require.Eventually(t, func() bool { return condition(t) }, 10*time.Second, 100*time.Millisecond, what)
}

func (e *lineageVoidRefundEnv) balanceIs(balanceID string, check func(*model.Balance) bool) func(*testing.T) bool {
	return func(*testing.T) bool {
		balance, err := e.ds.GetBalanceByIDLite(balanceID)
		return err == nil && check(balance)
	}
}

func amountIs(value *big.Int, want int64) bool { return value.Cmp(big.NewInt(want)) == 0 }

func lineageTestDSN() string {
	if dsn := os.Getenv("BLNK_DATA_SOURCE_DNS"); dsn != "" {
		return dsn
	}
	return "postgres://postgres:@localhost:5432/blnk?sslmode=disable"
}

// Reopening a voided hold holds the funds again on the shadow balances too,
// so a later commit settles the main and shadow balances together.
func TestRefundOfVoidedLineageCreditHoldReservesTheShadowFundsAgain(t *testing.T) {
	e := newLineageVoidRefundEnv(t)
	balance := e.trackedBalance(t, "VoidRefundCredit")

	hold, err := e.blnk.QueueTransaction(e.ctx, &model.Transaction{
		Reference: "void_refund_credit_" + e.suffix, Source: "@world", Destination: balance.BalanceID,
		Amount: 75, Currency: "USD", AllowOverdraft: true, Precision: 100, Inflight: true, SkipQueue: true,
		MetaData: map[string]interface{}{"BLNK_LINEAGE_PROVIDER": "bank"},
	})
	require.NoError(t, err)
	mappings, err := pollForLineageMappings(e.ctx, e.ds, balance.BalanceID, 1, 100*time.Millisecond, 10*time.Second)
	require.NoError(t, err)
	require.Len(t, mappings, 1)
	shadowID := mappings[0].ShadowBalanceID
	e.eventually(t, "shadow holds 75.00", e.balanceIs(shadowID, func(b *model.Balance) bool { return amountIs(b.InflightDebitBalance, 7500) }))

	voided, err := e.blnk.VoidInflightTransaction(e.ctx, hold.TransactionID)
	require.NoError(t, err)
	e.eventually(t, "shadow released", e.balanceIs(shadowID, func(b *model.Balance) bool { return amountIs(b.InflightDebitBalance, 0) }))

	refund, err := e.blnk.RefundTransaction(e.ctx, voided.TransactionID, true)
	require.NoError(t, err)
	require.Equal(t, StatusInflight, refund.Status)
	require.Equal(t, voided.Source, refund.Source)
	require.Equal(t, balance.BalanceID, refund.Destination)

	main, err := e.ds.GetBalanceByIDLite(balance.BalanceID)
	require.NoError(t, err)
	assert.Equal(t, "7500", main.InflightCreditBalance.String(), "the main balance holds the funds again")
	e.eventually(t, "shadow holds 75.00 again", e.balanceIs(shadowID, func(b *model.Balance) bool { return amountIs(b.InflightDebitBalance, 7500) }))

	_, err = e.blnk.CommitInflightTransaction(e.ctx, refund.TransactionID, nil)
	require.NoError(t, err)
	e.eventually(t, "the shadow settles with the main balance", e.balanceIs(shadowID, func(b *model.Balance) bool {
		return amountIs(b.InflightDebitBalance, 0) && amountIs(b.DebitBalance, 7500)
	}))
	main, err = e.ds.GetBalanceByIDLite(balance.BalanceID)
	require.NoError(t, err)
	assert.Equal(t, "7500", main.Balance.String())
	assert.Equal(t, "0", main.InflightCreditBalance.String())
}

// A debit hold on a tracked balance is allocated from its providers' shadow
// balances. Reopening it allocates again from what is available now, and the
// stale allocation of the voided hold is not reused.
func TestRefundOfVoidedLineageDebitHoldAllocatesAgain(t *testing.T) {
	e := newLineageVoidRefundEnv(t)
	balance := e.trackedBalance(t, "VoidRefundDebit")

	_, err := e.blnk.QueueTransaction(e.ctx, &model.Transaction{
		Reference: "void_refund_fund_" + e.suffix, Source: "@world", Destination: balance.BalanceID,
		Amount: 100, Currency: "USD", AllowOverdraft: true, Precision: 100, SkipQueue: true,
		MetaData: map[string]interface{}{"BLNK_LINEAGE_PROVIDER": "bank"},
	})
	require.NoError(t, err)
	mappings, err := pollForLineageMappings(e.ctx, e.ds, balance.BalanceID, 1, 100*time.Millisecond, 10*time.Second)
	require.NoError(t, err)
	require.Len(t, mappings, 1)
	shadowID := mappings[0].ShadowBalanceID
	e.eventually(t, "shadow funded", e.balanceIs(shadowID, func(b *model.Balance) bool { return amountIs(b.DebitBalance, 10000) }))

	merchant, err := e.ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: GeneralLedgerID})
	require.NoError(t, err)
	hold, err := e.blnk.QueueTransaction(e.ctx, &model.Transaction{
		Reference: "void_refund_spend_" + e.suffix, Source: balance.BalanceID, Destination: merchant.BalanceID,
		Amount: 30, Currency: "USD", Precision: 100, Inflight: true, SkipQueue: true,
	})
	require.NoError(t, err)
	e.eventually(t, "shadow holds 30.00", e.balanceIs(shadowID, func(b *model.Balance) bool { return amountIs(b.InflightCreditBalance, 3000) }))

	voided, err := e.blnk.VoidInflightTransaction(e.ctx, hold.TransactionID)
	require.NoError(t, err)
	e.eventually(t, "shadow released", e.balanceIs(shadowID, func(b *model.Balance) bool { return amountIs(b.InflightCreditBalance, 0) }))

	refund, err := e.blnk.RefundTransaction(e.ctx, voided.TransactionID, true)
	require.NoError(t, err)
	require.Equal(t, balance.BalanceID, refund.Source)
	require.Equal(t, merchant.BalanceID, refund.Destination)
	e.eventually(t, "shadow holds 30.00 again", e.balanceIs(shadowID, func(b *model.Balance) bool { return amountIs(b.InflightCreditBalance, 3000) }))

	_, err = e.blnk.CommitInflightTransaction(e.ctx, refund.TransactionID, nil)
	require.NoError(t, err)
	e.eventually(t, "the shadow settles with the main balance", e.balanceIs(shadowID, func(b *model.Balance) bool {
		return amountIs(b.InflightCreditBalance, 0) && amountIs(b.CreditBalance, 3000)
	}))
	main, err := e.ds.GetBalanceByIDLite(balance.BalanceID)
	require.NoError(t, err)
	assert.Equal(t, "7000", main.Balance.String())
	merchantAfter, err := e.ds.GetBalanceByIDLite(merchant.BalanceID)
	require.NoError(t, err)
	assert.Equal(t, "3000", merchantAfter.Balance.String())
}
