package blnk

import (
	"context"
	"math/big"
	"testing"

	"github.com/blnkfinance/blnk/database/mocks"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestShadowCommitReceiptRequiresExactRecordedMovement(t *testing.T) {
	for _, change := range []struct {
		name   string
		mutate func(*model.Transaction)
	}{
		{"other hold", func(txn *model.Transaction) { txn.ParentTransaction = "other-hold" }},
		{"other commit", func(txn *model.Transaction) { txn.Reference = "other-commit_hold" }},
		{"unsettled", func(txn *model.Transaction) { txn.Status = StatusInflight }},
		{"voided", func(txn *model.Transaction) { txn.Status = StatusVoid }},
		{"source", func(txn *model.Transaction) { txn.Source = "other-source" }},
		{"destination", func(txn *model.Transaction) { txn.Destination = "other-destination" }},
		{"currency", func(txn *model.Transaction) { txn.Currency = "EUR" }},
		{"precision", func(txn *model.Transaction) { txn.Precision = 1 }},
		{"missing amount", func(txn *model.Transaction) { txn.PreciseAmount = nil }},
		{"smaller amount", func(txn *model.Transaction) { txn.PreciseAmount = big.NewInt(1999) }},
		{"larger amount", func(txn *model.Transaction) { txn.PreciseAmount = big.NewInt(2001) }},
	} {
		t.Run(change.name, func(t *testing.T) {
			hold := &model.Transaction{
				TransactionID: "hold", Source: "provider", Destination: "aggregate",
				Currency: "USD", Precision: 100, PreciseAmount: big.NewInt(6000), Status: StatusInflight,
			}
			child := hold.Clone()
			child.TransactionID = "receipt"
			child.ParentTransaction = hold.TransactionID
			child.Reference = shadowCommitReference("commit", hold.TransactionID)
			child.Status = StatusApplied
			child.PreciseAmount = big.NewInt(2000)
			require.NoError(t, validateShadowCommitReceipt(hold, child, "commit", big.NewInt(2000)))
			change.mutate(child)
			require.Error(t, validateShadowCommitReceipt(hold, child, "commit", big.NewInt(2000)),
				"a used reference does not prove this planned movement was committed")
		})
	}
}

func TestShadowCommitReceiptDoesNotDependOnMutableMetadata(t *testing.T) {
	hold := &model.Transaction{
		TransactionID: "hold", Source: "aggregate", Destination: "provider", Currency: "USD",
		Precision: 100, PreciseAmount: big.NewInt(6000), Status: StatusInflight,
		MetaData: map[string]interface{}{"_shadow_for": "edited-parent", "_provider": "edited-provider"},
	}
	child := hold.Clone()
	child.TransactionID, child.ParentTransaction = "receipt", hold.TransactionID
	child.Reference, child.Status = shadowCommitReference("commit", hold.TransactionID), StatusApplied
	child.PreciseAmount = big.NewInt(2000)
	child.MetaData = map[string]interface{}{"_shadow_for": "original-parent", "_provider": "original-provider"}
	beforeHold, beforeChild := hold.Clone(), child.Clone()
	amount := big.NewInt(2000)
	require.NoError(t, validateShadowCommitReceipt(hold, child, "commit", amount),
		"the saved plan and immutable movement fields identify settlement despite metadata edits")
	require.Equal(t, beforeHold, hold)
	require.Equal(t, beforeChild, child)
	require.Equal(t, "2000", amount.String())
}

func TestShadowSettlementDependenciesRejectWrongMovementReceipt(t *testing.T) {
	for _, dependency := range []string{"later commit", "void"} {
		t.Run(dependency, func(t *testing.T) {
			ctx := context.Background()
			ds := new(mocks.MockDataSource)
			b := &Blnk{datasource: ds}
			hold := &model.Transaction{
				TransactionID: "hold", Source: "provider", Destination: "aggregate", Currency: "USD",
				Precision: 100, PreciseAmount: big.NewInt(6000), Status: StatusInflight,
			}
			child := hold.Clone()
			child.TransactionID, child.ParentTransaction = "receipt", hold.TransactionID
			child.Reference, child.Status = shadowCommitReference("first", hold.TransactionID), StatusApplied
			child.PreciseAmount = big.NewInt(2000)
			child.Source = "unrelated-source"
			// The reference projection identifies a candidate; only the full
			// persisted movement can prove that a reserved share has landed.
			projection := child.Clone()
			projection.Precision = 0
			ds.On("GetPendingShadowCommitOutbox", mock.Anything, "parent").Return(
				[]model.LineageOutbox{queuedShadowCommit("first", map[string]string{"hold": "2000"})}, nil).Once()
			ds.On("GetTransaction", mock.Anything, hold.TransactionID).Return(hold, nil).Once()
			ds.On("TransactionExistsByRef", mock.Anything, child.Reference).Return(true, nil).Once()
			ds.On("GetTransactionByRef", mock.Anything, child.Reference).Return(*projection, nil).Once()
			ds.On("GetTransaction", mock.Anything, child.TransactionID).Return(child, nil).Once()
			if dependency == "later commit" {
				_, err := b.owedShadowCommits(ctx, "parent", "second")
				require.Error(t, err, "a wrong movement must not release an earlier commitment's reservation")
			} else {
				require.Error(t, b.requireShadowCommitsLanded(ctx, "parent"), "void must wait until the planned movement has landed")
			}
			ds.AssertExpectations(t)
		})
	}
}
