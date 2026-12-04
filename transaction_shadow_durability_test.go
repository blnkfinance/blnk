package blnk

import (
	"context"
	"encoding/json"
	"errors"
	"math/big"
	"testing"

	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestSettlementPreparesShadowOutboxWithMainPosting(t *testing.T) {
	for _, status := range []string{StatusCommit, StatusVoid} {
		for _, eligibility := range []string{"tracked source", "tracked destination", "shadow child", "untracked", "destination without provider"} {
			t.Run(status+"/"+eligibility, func(t *testing.T) {
				b := &Blnk{}
				txn := &model.Transaction{TransactionID: "child", ParentTransaction: "hold", Reference: "settlement", Status: status,
					Source: "source", Destination: "destination", Currency: "USD", Precision: 100, PreciseAmount: big.NewInt(2000),
					MetaData: map[string]interface{}{"inflight": true}}
				source := &model.Balance{BalanceID: txn.Source}
				destination := &model.Balance{BalanceID: txn.Destination}
				switch eligibility {
				case "tracked source":
					source.TrackFundLineage = true
					txn.MetaData[LineageProviderKey] = "provider"
				case "tracked destination":
					destination.TrackFundLineage = true
					txn.MetaData[LineageProviderKey] = "provider"
				case "shadow child":
					source.TrackFundLineage = true
					txn.MetaData["_lineage_type"] = "release"
				case "destination without provider":
					destination.TrackFundLineage = true
				}
				work, skip := b.buildTransactionExecutionWork(context.Background(), txn, source, destination)
				require.False(t, skip)
				if eligibility != "tracked source" && eligibility != "tracked destination" {
					require.Nil(t, work.outbox, "untracked and shadow transactions must not create nested lineage")
					return
				}
				require.NotNil(t, work.outbox, "settlement and its recovery work must share one database commit")
				var payload shadowWorkPayload
				require.NoError(t, json.Unmarshal(work.outbox.Payload, &payload))
				require.Equal(t, "hold", payload.ParentTransactionID)
				if status == StatusCommit {
					require.Equal(t, model.LineageTypeShadowCommit, work.outbox.LineageType)
					require.Equal(t, "child", payload.CommitID)
					require.Equal(t, "2000", payload.Amount)
					require.Equal(t, "hold_child_shadow_commit", work.outbox.TransactionID)
				} else {
					require.Equal(t, model.LineageTypeShadowVoid, work.outbox.LineageType)
					require.Equal(t, "hold_shadow_void", work.outbox.TransactionID)
				}
			})
		}
	}
}

type settlementOutboxFailureSource struct {
	database.IDataSource
	failure error
}

func (d settlementOutboxFailureSource) RecordTransactionWithBalancesAndOutbox(ctx context.Context, txn *model.Transaction, source, destination *model.Balance, outbox *model.LineageOutbox) (*model.Transaction, error) {
	if outbox != nil && (outbox.LineageType == model.LineageTypeShadowCommit || outbox.LineageType == model.LineageTypeShadowVoid) {
		return nil, d.failure
	}
	return d.IDataSource.RecordTransactionWithBalancesAndOutbox(ctx, txn, source, destination, outbox)
}

func TestSettlementShadowRecoverySurvivesExitAfterMainPosting(t *testing.T) {
	for _, status := range []string{StatusCommit, StatusVoid} {
		t.Run(status, func(t *testing.T) {
			ctx := context.Background()
			b, ds := newCoreTestBlnk(t)
			destination := lineageCreditDestination(t, b)
			hold, err := b.QueueTransaction(ctx, &model.Transaction{Reference: model.GenerateUUIDWithSuffix("hold"),
				Source: "@world", Destination: destination.BalanceID, Amount: 60, Precision: 100, Currency: "USD",
				AllowOverdraft: true, SkipQueue: true, Inflight: true, MetaData: map[string]interface{}{LineageProviderKey: "provider"}})
			require.NoError(t, err)
			initial, err := ds.GetOutboxByTransactionID(ctx, hold.TransactionID)
			require.NoError(t, err)
			require.NotNil(t, initial)
			require.NoError(t, b.ProcessLineageFromOutbox(ctx, *initial))
			require.NoError(t, ds.MarkOutboxCompleted(ctx, initial.ID))
			child := hold.Clone()
			child.ParentTransaction, child.TransactionID, child.Reference = hold.TransactionID, model.GenerateUUIDWithSuffix("settlement"), model.GenerateUUIDWithSuffix("ref")
			child.Status, child.Inflight = status, false
			if status == StatusCommit {
				child.PreciseAmount = big.NewInt(2000)
			}
			model.ApplyPrecision(child)
			cause := errors.New("settlement outbox write failed")
			b.datasource = settlementOutboxFailureSource{IDataSource: ds, failure: cause}
			_, err = b.RecordTransaction(ctx, child)
			require.ErrorIs(t, err, cause, "outbox failure must prevent acknowledging a settlement")
			stored, err := ds.TransactionExistsByRef(ctx, child.Reference)
			require.NoError(t, err)
			require.False(t, stored)
			before, err := ds.GetBalanceByIDLite(destination.BalanceID)
			require.NoError(t, err)
			require.Equal(t, "0", before.Balance.String())
			require.Equal(t, "6000", before.InflightCreditBalance.String())
			b.datasource = ds
			// Record the main settlement without running its post-settlement
			// shadow callback, as if the process exited at that boundary.
			settled, err := b.RecordTransaction(ctx, child)
			require.NoError(t, err)
			kind := model.LineageTypeShadowCommit
			if status == StatusVoid {
				kind = model.LineageTypeShadowVoid
			}
			workID := settlementShadowWork(hold.TransactionID, settled, kind, nil).TransactionID
			work, err := ds.GetOutboxByTransactionID(ctx, workID)
			require.NoError(t, err)
			require.NotNil(t, work, "recovery work must already be durable before the callback can run")
			mapping, err := ds.GetLineageMappingByProvider(ctx, destination.BalanceID, "provider")
			require.NoError(t, err)
			require.NotNil(t, mapping)
			aggregate, err := ds.GetBalanceByIDLite(mapping.AggregateBalanceID)
			require.NoError(t, err)
			require.Equal(t, "6000", aggregate.InflightCreditBalance.String(), "shadow work has not executed yet")
			require.NoError(t, b.ProcessLineageFromOutbox(ctx, *work))
			require.NoError(t, ds.MarkOutboxCompleted(ctx, work.ID))
			require.NoError(t, b.ProcessLineageFromOutbox(ctx, *work), "repeated delivery must not settle twice")
			main, err := ds.GetBalanceByIDLite(destination.BalanceID)
			require.NoError(t, err)
			aggregate, err = ds.GetBalanceByIDLite(mapping.AggregateBalanceID)
			require.NoError(t, err)
			require.Equal(t, main.Balance.String(), aggregate.Balance.String())
			require.Equal(t, main.InflightCreditBalance.String(), aggregate.InflightCreditBalance.String())
		})
	}
}

func TestLegacySettlementReplayRepairsShadowRecovery(t *testing.T) {
	for _, action := range []string{InflightActionCommit, InflightActionVoid} {
		t.Run(action, func(t *testing.T) {
			b, ds, _ := newSettlementMock(t)
			hold := settlementHold()
			child := &model.Transaction{TransactionID: "settlement", ParentTransaction: "hold", Reference: "stable_ref", Status: StatusApplied,
				Source: "source", Destination: "destination", Currency: "USD", Precision: 100, PreciseAmount: big.NewInt(2000),
				MetaData: map[string]interface{}{LineageFundAllocation: []interface{}{}}}
			kind, workID := model.LineageTypeShadowCommit, "hold_settlement_shadow_commit"
			if action == InflightActionVoid {
				child.Status = StatusVoid
				kind, workID = model.LineageTypeShadowVoid, "hold_shadow_void"
			}
			ds.On("GetTransaction", mock.Anything, hold.TransactionID).Return(hold, nil).Times(3)
			ds.On("TransactionExistsByRef", mock.Anything, child.Reference).Return(true, nil).Times(3)
			ds.On("GetTransactionByRef", mock.Anything, child.Reference).Return(*child, nil).Times(3)
			ds.On("GetTransaction", mock.Anything, child.TransactionID).Return(child, nil).Times(3)
			ds.On("GetOutboxByTransactionID", mock.Anything, hold.TransactionID).Return(&model.LineageOutbox{Status: model.OutboxStatusPending}, nil).Times(3)
			ds.On("GetOutboxByTransactionID", mock.Anything, workID).Return((*model.LineageOutbox)(nil), nil).Twice()
			ds.On("GetOutboxByTransactionID", mock.Anything, workID).Return(&model.LineageOutbox{Status: model.OutboxStatusProcessing}, nil).Once()
			cause := errors.New("recovery insert failed")
			matchWork := mock.MatchedBy(func(entry *model.LineageOutbox) bool {
				return entry.TransactionID == workID && entry.LineageType == kind
			})
			ds.On("InsertLineageOutbox", mock.Anything, matchWork).Return(cause).Once()
			ds.On("InsertLineageOutbox", mock.Anything, matchWork).Return(nil).Once()
			for attempt := 0; attempt < 3; attempt++ {
				var result *model.Transaction
				var err error
				if action == InflightActionCommit {
					result, err = b.CommitInflightTransactionWithRef(context.Background(), "hold", big.NewInt(2000), child.Reference)
				} else {
					result, err = b.VoidInflightTransactionWithRef(context.Background(), "hold", child.Reference)
				}
				require.Same(t, child, result)
				if attempt == 0 {
					require.ErrorIs(t, err, cause)
				} else {
					require.NoError(t, err)
				}
			}
			ds.AssertNotCalled(t, "RecordTransactionWithBalancesAndOutbox", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
			ds.AssertExpectations(t)
		})
	}
}
