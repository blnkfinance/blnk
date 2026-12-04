package blnk

import (
	"math/big"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/database/mocks"
	"github.com/blnkfinance/blnk/model"
	"github.com/redis/go-redis/v9"
)

// Unexpected datasource calls fail the test, including every persistence method.
// Redis is an in-process server used only for the normal preview lock lifecycle.
func newDryRunFailureBlnk(t *testing.T) (*Blnk, *mocks.MockDataSource) {
	t.Helper()
	ds := new(mocks.MockDataSource)
	ds.Test(t)
	t.Cleanup(func() { ds.AssertExpectations(t) })
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	return &Blnk{datasource: ds, redis: client, config: &config.Configuration{
		Transaction: config.TransactionConfig{LockDuration: 30 * time.Second, BatchSize: 2},
	}}, ds
}

func dryRunBalance(id string, balance, debitHold, creditHold int64) *model.Balance {
	b := &model.Balance{BalanceID: id, Currency: "USD", Balance: big.NewInt(balance), CreditBalance: big.NewInt(balance),
		InflightDebitBalance: big.NewInt(debitHold), InflightCreditBalance: big.NewInt(creditHold)}
	b.InitializeBalanceFields()
	return b
}

func dryRunTxn(id, source, destination string, amount int64, status string) *model.Transaction {
	return &model.Transaction{TransactionID: id, Reference: id + "-ref", Source: source, Destination: destination,
		Amount: float64(amount), PreciseAmount: big.NewInt(amount), Precision: 1, Currency: "USD", Status: status}
}
