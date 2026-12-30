package blnk

import (
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"testing"

	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

// Unimplemented writes deliberately fail: invalid proof must be rejected
// before a refund can restore even the first provider.
type settlementRefundProofSource struct {
	database.IDataSource
	transactions map[string]*model.Transaction
	work         map[string]*model.LineageOutbox
	mappings     []model.LineageMapping
}

func (d *settlementRefundProofSource) GetTransaction(_ context.Context, id string) (*model.Transaction, error) {
	if txn := d.transactions[id]; txn != nil {
		return txn.Clone(), nil
	}
	return nil, fmt.Errorf("transaction %s not found", id)
}

func (d *settlementRefundProofSource) GetOutboxByTransactionID(_ context.Context, id string) (*model.LineageOutbox, error) {
	return d.work[id], nil
}

func (d *settlementRefundProofSource) GetLineageMappings(context.Context, string) ([]model.LineageMapping, error) {
	return d.mappings, nil
}

func (d *settlementRefundProofSource) TransactionExistsByRef(_ context.Context, ref string) (bool, error) {
	for _, txn := range d.transactions {
		if txn.Reference == ref {
			return true, nil
		}
	}
	return false, nil
}

func (d *settlementRefundProofSource) GetTransactionByRef(_ context.Context, ref string) (model.Transaction, error) {
	for _, txn := range d.transactions {
		if txn.Reference == ref {
			return *txn.Clone(), nil
		}
	}
	return model.Transaction{}, fmt.Errorf("reference %s not found", ref)
}

type settlementRefundProofFixture struct {
	ds                             *settlementRefundProofSource
	b                              *Blnk
	hold, commit, release, receipt *model.Transaction
	initial, work                  *model.LineageOutbox
	payload                        shadowWorkPayload
}

func newSettlementRefundProofFixture(t *testing.T) *settlementRefundProofFixture {
	t.Helper()
	hold := &model.Transaction{TransactionID: "hold", Reference: "hold_ref", Status: StatusInflight,
		Source: "tracked", Destination: "untracked", Currency: "USD", Precision: 100, PreciseAmount: big.NewInt(100)}
	commit := hold.Clone()
	commit.TransactionID, commit.Reference, commit.ParentTransaction, commit.Status = "commit", "commit_ref", hold.TransactionID, StatusApplied
	commit.PreciseAmount = big.NewInt(70)
	release := hold.Clone()
	release.TransactionID, release.Reference, release.Source, release.Destination = "release", releaseReference(hold.Reference, "provider"), "aggregate", "provider_shadow"
	receipt := release.Clone()
	receipt.TransactionID, receipt.ParentTransaction, receipt.Status = "receipt", release.TransactionID, StatusApplied
	receipt.Reference, receipt.PreciseAmount = shadowCommitReference(commit.TransactionID, release.TransactionID), big.NewInt(40)
	initial := &model.LineageOutbox{TransactionID: hold.TransactionID, LineageType: model.LineageTypeDebit, Inflight: true,
		SourceBalanceID: hold.Source, DestinationBalanceID: hold.Destination, Status: model.OutboxStatusCompleted}
	work := settlementShadowWork(hold.TransactionID, commit, model.LineageTypeShadowCommit, map[string]*big.Int{release.TransactionID: big.NewInt(40)})
	work.Status = model.OutboxStatusCompleted
	ds := &settlementRefundProofSource{
		transactions: map[string]*model.Transaction{hold.TransactionID: hold, commit.TransactionID: commit, release.TransactionID: release, receipt.TransactionID: receipt},
		work:         map[string]*model.LineageOutbox{hold.TransactionID: initial, work.TransactionID: work},
		mappings:     []model.LineageMapping{{BalanceID: hold.Source, Provider: "provider", AggregateBalanceID: release.Source, ShadowBalanceID: release.Destination}},
	}
	f := &settlementRefundProofFixture{ds: ds, b: &Blnk{datasource: ds}, hold: hold, commit: commit, release: release, receipt: receipt, initial: initial, work: work}
	require.NoError(t, json.Unmarshal(work.Payload, &f.payload))
	return f
}

func TestSettlementRefundRequiresDurableSettlementProof(t *testing.T) {
	for _, scenario := range []struct {
		name       string
		mutate     func(*settlementRefundProofFixture)
		dependency error
	}{
		{name: "missing initial work", mutate: func(f *settlementRefundProofFixture) { delete(f.ds.work, f.hold.TransactionID) }, dependency: errInitialLineagePending},
		{name: "pending initial work", mutate: func(f *settlementRefundProofFixture) { f.initial.Status = model.OutboxStatusPending }, dependency: errInitialLineagePending},
		{name: "permanently failed initial work", mutate: func(f *settlementRefundProofFixture) { f.initial.Status = model.OutboxStatusFailed }},
		{name: "permanently failed settlement work", mutate: func(f *settlementRefundProofFixture) { f.work.Status = model.OutboxStatusFailed }, dependency: errPriorShadowCommitFailed},
		{name: "missing settlement work", mutate: func(f *settlementRefundProofFixture) { delete(f.ds.work, f.work.TransactionID) }, dependency: errPriorShadowCommitPending},
		{name: "pending settlement work", mutate: func(f *settlementRefundProofFixture) { f.work.Status = model.OutboxStatusPending }, dependency: errPriorShadowCommitPending},
		{name: "missing settlement plan", mutate: func(f *settlementRefundProofFixture) { f.payload.Amounts = nil }, dependency: errPriorShadowCommitPending},
		{name: "missing committed receipt", mutate: func(f *settlementRefundProofFixture) { delete(f.ds.transactions, f.receipt.TransactionID) }, dependency: errPriorShadowCommitPending},
		{name: "wrong commit movement", mutate: func(f *settlementRefundProofFixture) { f.commit.Destination = "unrelated" }},
		{name: "wrong initial movement", mutate: func(f *settlementRefundProofFixture) { f.initial.SourceBalanceID = "unrelated" }},
		{name: "wrong plan commitment", mutate: func(f *settlementRefundProofFixture) { f.payload.CommitID = "other" }},
		{name: "wrong plan parent", mutate: func(f *settlementRefundProofFixture) { f.payload.ParentTransactionID = "other" }},
		{name: "wrong plan amount", mutate: func(f *settlementRefundProofFixture) { f.payload.Amount = "71" }},
		{name: "negative provider share", mutate: func(f *settlementRefundProofFixture) { f.payload.Amounts[f.release.TransactionID] = "-1" }},
		{name: "foreign provider hold", mutate: func(f *settlementRefundProofFixture) { f.release.Reference = "other" }},
		{name: "wrong receipt endpoints", mutate: func(f *settlementRefundProofFixture) { f.receipt.Source = "other" }},
		{name: "wrong receipt currency", mutate: func(f *settlementRefundProofFixture) { f.receipt.Currency = "EUR" }},
		{name: "wrong receipt precision", mutate: func(f *settlementRefundProofFixture) { f.receipt.Precision = 10 }},
		{name: "wrong receipt status", mutate: func(f *settlementRefundProofFixture) { f.receipt.Status = StatusVoid }},
		{name: "wrong receipt parent", mutate: func(f *settlementRefundProofFixture) { f.receipt.ParentTransaction = "other" }},
		{name: "wrong receipt amount", mutate: func(f *settlementRefundProofFixture) { f.receipt.PreciseAmount = big.NewInt(41) }},
		{name: "attribution exceeds main commitment", mutate: func(f *settlementRefundProofFixture) {
			f.payload.Amounts[f.release.TransactionID] = "80"
			f.receipt.PreciseAmount = big.NewInt(80)
		}},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			f := newSettlementRefundProofFixture(t)
			scenario.mutate(f)
			var err error
			f.work.Payload, err = json.Marshal(f.payload)
			require.NoError(t, err)
			refund := prepareRefundTransaction(f.commit, RefundOptions{SkipQueue: true})
			refund.Status = StatusApplied
			source, destination := postingBalance(refund.Source, 100), postingBalance(refund.Destination, 100)
			destination.TrackFundLineage = true
			handled, err := f.b.processRefundLineage(context.Background(), refund, source, destination)
			require.True(t, handled)
			require.Error(t, err)
			if scenario.dependency != nil {
				require.ErrorIs(t, err, scenario.dependency)
			} else {
				require.NotErrorIs(t, err, errInitialLineagePending)
				require.NotErrorIs(t, err, errPriorShadowCommitPending)
			}
		})
	}
}
