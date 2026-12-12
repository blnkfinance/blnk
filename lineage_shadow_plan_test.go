package blnk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/database/mocks"
	redlock "github.com/blnkfinance/blnk/internal/lock"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

type shadowPlanFailureSource struct {
	database.IDataSource
	fail bool
}

func initialShadowManifestForTest(t *testing.T, parentID string, shadows []model.Transaction) *model.LineageOutbox {
	t.Helper()
	records := make([]shadowHoldRecord, 0, len(shadows))
	for _, shadow := range shadows {
		kind, _ := shadow.MetaData["_lineage_type"].(string)
		provider, _ := shadow.MetaData["_provider"].(string)
		records = append(records, shadowHoldRecord{ID: shadow.TransactionID, Reference: shadow.Reference,
			Source: shadow.Source, Destination: shadow.Destination, Currency: shadow.Currency,
			Precision: shadow.Precision, Amount: shadow.PreciseAmount.String(), Kind: kind, Provider: provider})
	}
	payload, err := json.Marshal(LineageOutboxPayload{ShadowHolds: &records})
	require.NoError(t, err)
	return &model.LineageOutbox{TransactionID: parentID, Inflight: true, LineageType: model.LineageTypeDebit,
		Status: model.OutboxStatusCompleted, Payload: payload}
}

func TestShadowCommitPlanMustPersistBeforeAnyMovement(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(fmt.Sprintf("legacy=%t", legacy), func(t *testing.T) {
			b, ds, server := newSettlementMock(t)
			ctx := context.Background()
			cause := errors.New("plan write unavailable")
			work := settlementShadowWork("hold", &model.Transaction{TransactionID: "commit", PreciseAmount: big.NewInt(40)}, model.LineageTypeShadowCommit, nil)
			work.ID = 1
			entry := work
			pending := []model.LineageOutbox{*work}
			if legacy {
				entry = nil
				pending = nil
			}
			ds.On("GetOutboxByTransactionID", mock.Anything, work.TransactionID).Return(entry, nil).Once()
			shadow := shadowWithStatus("shadow", StatusInflight, "credit", "provider", 100)
			shadow.Reference, shadow.Source, shadow.Destination = "hold_ref_shadow_provider", "provider", "aggregate"
			shadow.Currency, shadow.Precision = "USD", 100
			ds.On("GetOutboxByTransactionID", mock.Anything, "hold").Return(initialShadowManifestForTest(t, "hold", []model.Transaction{shadow}), nil).Once()
			ds.On("GetTransaction", mock.Anything, shadow.TransactionID).Return(&shadow, nil).Once()
			ds.On("GetPendingShadowCommitOutbox", mock.Anything, "hold").Return(pending, nil).Once()
			ds.On("GetTotalCommittedTransactions", mock.Anything, "shadow").Return(big.NewInt(0), nil).Once()
			if legacy {
				ds.On("InsertLineageOutbox", mock.Anything, mock.MatchedBy(func(outbox *model.LineageOutbox) bool {
					var payload shadowWorkPayload
					return json.Unmarshal(outbox.Payload, &payload) == nil && payload.Amounts["shadow"] == "40"
				})).Return(cause).Once()
			} else {
				ds.On("UpdateLineageOutboxPayload", mock.Anything, work.TransactionID, mock.Anything).Return(cause).Once()
			}
			_, err := b.runShadowCommit(ctx, "hold", "commit", big.NewInt(40), nil)
			require.ErrorIs(t, err, cause)
			ds.AssertNotCalled(t, "RecordTransactionWithBalancesAndOutbox", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
			ds.AssertNotCalled(t, "MarkOutboxCompleted", mock.Anything, mock.Anything)
			require.False(t, server.Exists("shadow-settlement:hold"))
			ds.AssertExpectations(t)
		})
	}
}

func TestUnplannedEarlierShadowCommitBlocksLaterAllocation(t *testing.T) {
	for _, earlier := range []bool{false, true} {
		t.Run(fmt.Sprint(earlier), func(t *testing.T) {
			ds := new(mocks.MockDataSource)
			b := &Blnk{datasource: ds}
			one := *settlementShadowWork("hold", &model.Transaction{TransactionID: "first", PreciseAmount: big.NewInt(60)}, model.LineageTypeShadowCommit, nil)
			two := *settlementShadowWork("hold", &model.Transaction{TransactionID: "second", PreciseAmount: big.NewInt(40)}, model.LineageTypeShadowCommit, nil)
			ds.On("GetPendingShadowCommitOutbox", mock.Anything, "hold").Return([]model.LineageOutbox{one, two}, nil).Once()
			commitID := "second"
			if !earlier {
				commitID = "first"
				ds.On("GetTotalCommittedTransactions", mock.Anything, "shadow").Return(big.NewInt(0), nil).Once()
			}
			amounts, err := b.shadowCommitAmounts(context.Background(), "hold", commitID,
				[]model.Transaction{shadowWithStatus("shadow", StatusInflight, "release", "provider", 100)}, big.NewInt(40))
			if earlier {
				require.ErrorIs(t, err, errPriorShadowCommitPending)
				ds.AssertNotCalled(t, "GetTotalCommittedTransactions", mock.Anything, mock.Anything)
			} else {
				require.NoError(t, err)
				require.Equal(t, "40", amounts["shadow"].String())
			}
			ds.AssertExpectations(t)
		})
	}
}

func TestShadowSettlementLockAndCompletionBoundaries(t *testing.T) {
	t.Run("busy parent does not read or move shadows", func(t *testing.T) {
		b, ds, server := newSettlementMock(t)
		require.NoError(t, server.Set("shadow-settlement:hold", "other-worker"))
		wait := shadowSettlementLockWait
		shadowSettlementLockWait = 50 * time.Millisecond
		t.Cleanup(func() { shadowSettlementLockWait = wait })
		_, err := b.runShadowCommit(context.Background(), "hold", "commit", big.NewInt(40), nil)
		require.ErrorIs(t, err, errShadowSettlementBusy)
		require.ErrorIs(t, err, redlock.ErrLockWaitTimeout)
		require.Empty(t, ds.Calls)
	})
	t.Run("waits for the worker that holds the parent and finds the work done", func(t *testing.T) {
		b, ds, server := newSettlementMock(t)
		require.NoError(t, server.Set("shadow-settlement:hold", "other-worker"))
		ds.On("GetOutboxByTransactionID", mock.Anything, "hold_commit_shadow_commit").Return(&model.LineageOutbox{Status: model.OutboxStatusCompleted}, nil).Once()
		go func() {
			time.Sleep(100 * time.Millisecond)
			server.Del("shadow-settlement:hold")
		}()
		_, err := b.runShadowCommit(context.Background(), "hold", "commit", big.NewInt(40), nil)
		require.NoError(t, err)
		ds.AssertExpectations(t)
	})
	t.Run("completed plan ignores stale delivery", func(t *testing.T) {
		b, ds, server := newSettlementMock(t)
		ds.On("GetOutboxByTransactionID", mock.Anything, "hold_commit_shadow_commit").Return(&model.LineageOutbox{Status: model.OutboxStatusCompleted}, nil).Once()
		_, err := b.runShadowCommit(context.Background(), "hold", "commit", big.NewInt(40), nil)
		require.NoError(t, err)
		ds.AssertNotCalled(t, "GetTransactionsByShadowFor", mock.Anything, mock.Anything)
		require.False(t, server.Exists("shadow-settlement:hold"))
		ds.AssertExpectations(t)
	})
}

func (d *shadowPlanFailureSource) RecordTransactionWithBalancesAndOutbox(ctx context.Context, txn *model.Transaction, source, destination *model.Balance, outbox *model.LineageOutbox) (*model.Transaction, error) {
	if d.fail && txn.Status == StatusApplied && txn.MetaData["_provider"] == "b" {
		return nil, errors.New("provider b settlement unavailable")
	}
	return d.IDataSource.RecordTransactionWithBalancesAndOutbox(ctx, txn, source, destination, outbox)
}

func TestShadowCommitPlanSurvivesPartialWrites(t *testing.T) {
	for _, next := range []string{"retry", "commit", "void"} {
		t.Run(next, func(t *testing.T) {
			ctx := context.Background()
			b, ds := newCoreTestBlnk(t)
			source, destination := lineageCreditDestination(t, b), lineageCreditDestination(t, b)
			for i, amount := range []float64{60, 40} {
				deposit, err := b.QueueTransaction(ctx, &model.Transaction{Source: "@world", Destination: source.BalanceID, Amount: amount,
					Precision: 100, Currency: "USD", Reference: model.GenerateUUIDWithSuffix("deposit"), SkipQueue: true, AllowOverdraft: true,
					MetaData: map[string]interface{}{LineageProviderKey: string(rune('a' + i))}})
				require.NoError(t, err)
				entry, err := ds.GetOutboxByTransactionID(ctx, deposit.TransactionID)
				require.NoError(t, err)
				require.NoError(t, b.ProcessLineageFromOutbox(ctx, *entry))
				require.NoError(t, ds.MarkOutboxCompleted(ctx, entry.ID))
			}
			hold, err := b.QueueTransaction(ctx, &model.Transaction{Source: source.BalanceID, Destination: destination.BalanceID, Amount: 100,
				Precision: 100, Currency: "USD", Reference: model.GenerateUUIDWithSuffix("hold"), SkipQueue: true, Inflight: true})
			require.NoError(t, err)
			initial, err := ds.GetOutboxByTransactionID(ctx, hold.TransactionID)
			require.NoError(t, err)
			require.NoError(t, b.ProcessLineageFromOutbox(ctx, *initial))
			require.NoError(t, ds.MarkOutboxCompleted(ctx, initial.ID))
			fault := &shadowPlanFailureSource{IDataSource: ds, fail: true}
			b.datasource = fault
			first, err := b.CommitInflightTransaction(ctx, hold.TransactionID, big.NewInt(8000))
			require.NoError(t, err)
			workID := settlementShadowWork(hold.TransactionID, first, model.LineageTypeShadowCommit, nil).TransactionID
			work, err := ds.GetOutboxByTransactionID(ctx, workID)
			require.NoError(t, err)
			require.NotNil(t, work)
			fault.fail = false
			var later *model.Transaction
			switch next {
			case "commit":
				later, err = b.CommitInflightTransaction(ctx, hold.TransactionID, big.NewInt(2000))
				require.NoError(t, err)
			case "void":
				later, err = b.VoidInflightTransaction(ctx, hold.TransactionID)
				require.NoError(t, err)
			}
			require.NoError(t, b.ProcessLineageFromOutbox(ctx, *work))
			require.NoError(t, ds.MarkOutboxCompleted(ctx, work.ID))
			if next == "void" {
				voidWork, err := ds.GetOutboxByTransactionID(ctx, settlementShadowWork(hold.TransactionID, later, model.LineageTypeShadowVoid, nil).TransactionID)
				require.NoError(t, err)
				require.NotNil(t, voidWork)
				require.NoError(t, b.ProcessLineageFromOutbox(ctx, *voidWork))
			}
			mapping, err := ds.GetLineageMappingByProvider(ctx, destination.BalanceID, "a")
			require.NoError(t, err)
			aggregate, err := ds.GetBalanceByIDLite(mapping.AggregateBalanceID)
			require.NoError(t, err)
			main, err := ds.GetBalanceByIDLite(destination.BalanceID)
			require.NoError(t, err)
			require.Equal(t, main.Balance.String(), aggregate.Balance.String(), "replay must not reallocate the first commit's already posted provider share")
			require.Equal(t, main.InflightCreditBalance.String(), aggregate.InflightCreditBalance.String())
			stored, err := ds.GetOutboxByTransactionID(ctx, workID)
			require.NoError(t, err)
			var payload shadowWorkPayload
			require.NoError(t, json.Unmarshal(stored.Payload, &payload))
			require.Len(t, payload.Amounts, 4, "the plan must be durable before its first shadow write")
			shadows, err := ds.GetTransactionsByShadowFor(ctx, hold.TransactionID)
			require.NoError(t, err)
			for _, shadow := range shadows {
				if shadow.Status == StatusInflight && shadow.MetaData["_provider"] == "b" {
					require.Equal(t, "2000", payload.Amounts[shadow.TransactionID], fmt.Sprint(shadow.MetaData))
				}
			}
			require.NoError(t, b.ProcessLineageFromOutbox(ctx, *work), "stale delivery after completion must retain the original plan")
		})
	}
}
