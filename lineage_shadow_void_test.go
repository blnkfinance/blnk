package blnk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"sort"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/database/mocks"
	"github.com/blnkfinance/blnk/internal/filter"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

type shadowVoidFailureDatasource struct {
	database.IDataSource
	writes    atomic.Int32
	failWrite atomic.Int32
	failAckID atomic.Int64
	failPlan  atomic.Bool
}

var errShadowVoidInjected = errors.New("injected shadow void persistence failure")

func (d *shadowVoidFailureDatasource) RecordTransactionWithBalancesAndOutbox(ctx context.Context, txn *model.Transaction, source, destination *model.Balance, outbox *model.LineageOutbox) (*model.Transaction, error) {
	if txn.Status == StatusVoid && txn.MetaData["_lineage_type"] == "release" {
		if d.writes.Add(1) == d.failWrite.Load() {
			return nil, errShadowVoidInjected
		}
	}
	return d.IDataSource.RecordTransactionWithBalancesAndOutbox(ctx, txn, source, destination, outbox)
}

func (d *shadowVoidFailureDatasource) MarkOutboxCompleted(ctx context.Context, id int64) error {
	if d.failAckID.CompareAndSwap(id, 0) {
		return errShadowVoidInjected
	}
	return d.IDataSource.MarkOutboxCompleted(ctx, id)
}

func (d *shadowVoidFailureDatasource) UpdateLineageOutboxPayload(ctx context.Context, id string, payload []byte) error {
	var plan shadowWorkPayload
	if json.Unmarshal(payload, &plan) == nil && id == plan.ParentTransactionID+"_"+model.LineageTypeShadowVoid && d.failPlan.Load() {
		return errShadowVoidInjected
	}
	return d.IDataSource.UpdateLineageOutboxPayload(ctx, id, payload)
}

func shadowVoidFixture(t *testing.T, committed int64) (*lineageReservationFixture, *shadowVoidFailureDatasource, []model.Transaction, *model.LineageOutbox) {
	t.Helper()
	ctx := context.Background()
	b, ds := newCoreTestBlnk(t)
	fault := &shadowVoidFailureDatasource{IDataSource: ds}
	// Install once before posting can spawn asynchronous datasource readers.
	b.datasource = fault
	identity, err := ds.CreateIdentity(model.Identity{FirstName: model.GenerateUUIDWithSuffix("void_receipt"), LastName: "Test", Category: "individual"})
	require.NoError(t, err)
	source, err := ds.CreateBalance(model.Balance{Currency: "USD", LedgerID: GeneralLedgerID, IdentityID: identity.IdentityID,
		TrackFundLineage: true, AllocationStrategy: AllocationFIFO})
	require.NoError(t, err)
	_, destination := newBalancePair(t, ds)
	f := &lineageReservationFixture{b: b, ds: ds, source: source, destination: *destination}
	f.deposit(t, "a", 50)
	f.deposit(t, "b", 50)
	hold := f.debit(t, 100, true)
	shadows, err := b.settlementShadows(ctx, hold.TransactionID)
	require.NoError(t, err)
	require.Len(t, shadows, 2)
	sort.Slice(shadows, func(i, j int) bool { return shadows[i].TransactionID < shadows[j].TransactionID })
	if committed > 0 {
		_, err := b.CommitInflightTransaction(ctx, hold.TransactionID, big.NewInt(committed))
		require.NoError(t, err)
	}
	lockKey := "shadow-settlement:" + hold.TransactionID
	require.NoError(t, b.redis.Set(ctx, lockKey, "pause-shadow-void", time.Minute).Err())
	t.Cleanup(func() { _ = b.redis.Del(ctx, lockKey).Err() })
	_, err = b.VoidInflightTransaction(ctx, hold.TransactionID)
	require.NoError(t, err)
	work, err := ds.GetOutboxByTransactionID(ctx, hold.TransactionID+"_"+model.LineageTypeShadowVoid)
	require.NoError(t, err)
	require.NotNil(t, work)
	require.NotEqual(t, model.OutboxStatusCompleted, work.Status)
	require.NoError(t, b.redis.Del(ctx, lockKey).Err())
	return f, fault, shadows, work
}

func shadowVoidChildren(t *testing.T, ds database.IDataSource, holdID string) []model.Transaction {
	t.Helper()
	rows, err := ds.(*database.Datasource).Conn.QueryContext(context.Background(),
		"SELECT transaction_id FROM blnk.transactions WHERE parent_transaction = $1 AND status = 'VOID' ORDER BY transaction_id", holdID)
	require.NoError(t, err)
	var ids []string
	for rows.Next() {
		var id string
		require.NoError(t, rows.Scan(&id))
		ids = append(ids, id)
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	var children []model.Transaction
	for _, id := range ids {
		child, err := ds.GetTransaction(context.Background(), id)
		require.NoError(t, err)
		children = append(children, *child)
	}
	return children
}

func TestShadowVoidDurablePlanRetriesWithoutDuplicateRelease(t *testing.T) {
	for _, failure := range []string{"second write", "completion acknowledgement", "plan persistence"} {
		t.Run(failure, func(t *testing.T) {
			ctx := context.Background()
			f, fault, shadows, work := shadowVoidFixture(t, 0)
			switch failure {
			case "second write":
				fault.failWrite.Store(2)
			case "completion acknowledgement":
				fault.failAckID.Store(work.ID)
			case "plan persistence":
				fault.failPlan.Store(true)
			}
			require.ErrorIs(t, f.b.ProcessLineageFromOutbox(ctx, *work), errShadowVoidInjected)
			pending, err := f.ds.GetOutboxByTransactionID(ctx, work.TransactionID)
			require.NoError(t, err)
			require.NotEqual(t, model.OutboxStatusCompleted, pending.Status)
			var plan shadowWorkPayload
			require.NoError(t, json.Unmarshal(pending.Payload, &plan))
			if failure == "plan persistence" {
				require.Nil(t, plan.Amounts)
				require.Zero(t, fault.writes.Load(), "no shadow may move before the exact plan is durable")
			} else {
				require.Len(t, plan.Amounts, 2)
				for _, shadow := range shadows {
					require.Equal(t, "5000", plan.Amounts[shadow.TransactionID])
				}
			}
			landed := 0
			for _, shadow := range shadows {
				landed += len(shadowVoidChildren(t, f.ds, shadow.TransactionID))
				_, err := f.b.UpdateMetadata(ctx, shadow.TransactionID, map[string]interface{}{"_shadow_for": "metadata-edited"})
				require.NoError(t, err)
			}
			require.Equal(t, map[string]int{"second write": 1, "completion acknowledgement": 2, "plan persistence": 0}[failure], landed)
			fault.failPlan.Store(false)
			require.NoError(t, f.b.ProcessLineageFromOutbox(ctx, *work), "saved IDs or the initial manifest must recover metadata-hidden holds")
			stored, err := f.ds.GetOutboxByTransactionID(ctx, work.TransactionID)
			require.NoError(t, err)
			require.Equal(t, model.OutboxStatusCompleted, stored.Status)
			var retained shadowWorkPayload
			require.NoError(t, json.Unmarshal(stored.Payload, &retained))
			if plan.Amounts != nil {
				require.Equal(t, plan.Amounts, retained.Amounts)
			}
			require.NoError(t, f.b.ProcessLineageFromOutbox(ctx, *work))
			for _, shadow := range shadows {
				children := shadowVoidChildren(t, f.ds, shadow.TransactionID)
				require.Len(t, children, 1)
				require.NoError(t, validateShadowVoidReceipt(&shadow, &children[0], big.NewInt(5000), shadowVoidReference(retained.ParentTransactionID, shadow.TransactionID)))
			}
			f.assertSettledBalances(t, "10000", map[string]string{"a": "-5000", "b": "-5000"})
		})
	}
}

func TestShadowVoidAcceptsLegacyReceiptAfterPartialCommit(t *testing.T) {
	ctx := context.Background()
	f, _, shadows, work := shadowVoidFixture(t, 6000)
	var remaining *model.Transaction
	for i := range shadows {
		if shadows[i].MetaData["_provider"] == "b" {
			remaining = &shadows[i]
		}
	}
	require.NotNil(t, remaining)
	legacy, err := f.b.VoidInflightTransaction(ctx, remaining.TransactionID)
	require.NoError(t, err)
	require.Equal(t, "4000", legacy.PreciseAmount.String())
	require.NotEqual(t, shadowVoidReference(work.TransactionID, remaining.TransactionID), legacy.Reference)
	require.NoError(t, f.b.ProcessLineageFromOutbox(ctx, *work))
	require.NoError(t, f.b.ProcessLineageFromOutbox(ctx, *work))
	for _, shadow := range shadows {
		children := shadowVoidChildren(t, f.ds, shadow.TransactionID)
		if shadow.TransactionID == remaining.TransactionID {
			require.Len(t, children, 1)
			require.Equal(t, legacy.TransactionID, children[0].TransactionID)
		} else {
			require.Empty(t, children, "the fully committed provider needs no void")
		}
	}
	f.assertSettledBalances(t, "4000", map[string]string{"a": "0", "b": "-4000"})
}

func TestShadowVoidReferenceCollisionPrevalidatesEveryProvider(t *testing.T) {
	ctx := context.Background()
	f, _, shadows, work := shadowVoidFixture(t, 0)
	var payload shadowWorkPayload
	require.NoError(t, json.Unmarshal(work.Payload, &payload))
	_, unrelated := newBalancePair(t, f.ds)
	_, err := f.b.QueueTransaction(ctx, &model.Transaction{
		Source: "@world", Destination: unrelated.BalanceID, Amount: 1, Precision: 100, Currency: "USD", SkipQueue: true, AllowOverdraft: true,
		Reference: shadowVoidReference(payload.ParentTransactionID, shadows[1].TransactionID),
	})
	require.NoError(t, err)
	for i := 0; i < 2; i++ {
		require.ErrorContains(t, f.b.ProcessLineageFromOutbox(ctx, *work), "occupied without a matching receipt")
	}
	stored, err := f.ds.GetOutboxByTransactionID(ctx, work.TransactionID)
	require.NoError(t, err)
	require.NotEqual(t, model.OutboxStatusCompleted, stored.Status)
	for _, shadow := range shadows {
		require.Empty(t, shadowVoidChildren(t, f.ds, shadow.TransactionID), "a later provider's collision must be found before the first provider releases")
		provider, err := f.ds.GetBalanceByIDLite(shadow.Destination)
		require.NoError(t, err)
		require.Equal(t, "5000", provider.InflightCreditBalance.String())
	}
}

func TestShadowVoidReceiptRequiresExactMovement(t *testing.T) {
	for _, change := range []struct {
		name string
		edit func(*model.Transaction)
	}{
		{"parent", func(x *model.Transaction) { x.ParentTransaction = "other" }},
		{"source", func(x *model.Transaction) { x.Source = "other" }},
		{"destination", func(x *model.Transaction) { x.Destination = "other" }},
		{"currency", func(x *model.Transaction) { x.Currency = "EUR" }},
		{"precision", func(x *model.Transaction) { x.Precision = 1 }},
		{"applied", func(x *model.Transaction) { x.Status = StatusApplied }},
		{"reference", func(x *model.Transaction) { x.Reference = "collision" }},
		{"missing amount", func(x *model.Transaction) { x.PreciseAmount = nil }},
		{"too little", func(x *model.Transaction) { x.PreciseAmount = big.NewInt(39) }},
		{"too much", func(x *model.Transaction) { x.PreciseAmount = big.NewInt(41) }},
	} {
		t.Run(change.name, func(t *testing.T) {
			hold := &model.Transaction{TransactionID: "hold", Source: "aggregate", Destination: "provider", Currency: "USD", Precision: 100, PreciseAmount: big.NewInt(50)}
			child := hold.Clone()
			child.TransactionID, child.ParentTransaction, child.Status, child.Reference = "receipt", "hold", StatusVoid, "exact-reference"
			child.PreciseAmount = big.NewInt(40)
			require.NoError(t, validateShadowVoidReceipt(hold, child, big.NewInt(40), "exact-reference"))
			change.edit(child)
			require.Error(t, validateShadowVoidReceipt(hold, child, big.NewInt(40), "exact-reference"))
		})
	}
}

func TestShadowVoidReceiptLookupRejectsIncompleteOrDuplicateProof(t *testing.T) {
	for _, tc := range []struct {
		count *int64
		rows  int
	}{{nil, 1}, {new(int64), 1}, {func() *int64 { n := int64(2); return &n }(), 2}} {
		t.Run(fmt.Sprintf("rows=%d", tc.rows), func(t *testing.T) {
			ds := new(mocks.MockDataSource)
			b := &Blnk{datasource: ds}
			ds.On("GetAllTransactionsWithFilterAndOptions", mock.Anything, mock.Anything, mock.Anything, 2, 0).
				Return(make([]model.Transaction, tc.rows), tc.count, nil).Once()
			_, err := b.findShadowVoidReceipt(context.Background(), &model.Transaction{TransactionID: "hold"}, big.NewInt(40))
			require.ErrorContains(t, err, "ambiguous shadow void receipts")
			ds.AssertExpectations(t)
		})
	}
}

func TestShadowVoidDurablePlanRejectsInvalidOrMissingLaterHoldBeforeWrites(t *testing.T) {
	for _, failure := range []string{"invalid receipt", "missing planned hold"} {
		t.Run(failure, func(t *testing.T) {
			b, ds, _ := newSettlementMock(t)
			ctx := context.Background()
			payload, err := json.Marshal(shadowWorkPayload{ParentTransactionID: "parent", Amounts: map[string]string{"a-hold": "40", "z-hold": "40"}})
			require.NoError(t, err)
			work := &model.LineageOutbox{ID: 71, TransactionID: "parent_shadow_void", LineageType: model.LineageTypeShadowVoid,
				Status: model.OutboxStatusPending, Payload: payload}
			ds.On("GetOutboxByTransactionID", mock.Anything, work.TransactionID).Return(work, nil).Once()
			ds.On("GetPendingShadowCommitOutbox", mock.Anything, "parent").Return([]model.LineageOutbox(nil), nil).Once()
			for _, id := range []string{"a-hold", "z-hold"} {
				hold := &model.Transaction{TransactionID: id, Source: "aggregate", Destination: "provider", Status: StatusInflight,
					Currency: "USD", Precision: 100, PreciseAmount: big.NewInt(40)}
				if id == "z-hold" && failure == "missing planned hold" {
					ds.On("GetTransaction", mock.Anything, id).Return((*model.Transaction)(nil), errors.New("planned hold unavailable")).Once()
					continue
				}
				ds.On("GetTransaction", mock.Anything, id).Return(hold, nil).Once()
				matches := func(status string) interface{} {
					return mock.MatchedBy(func(q *filter.QueryFilterSet) bool {
						return len(q.Filters) == 2 && q.Filters[0].Field == "parent_transaction" && q.Filters[0].Value == id &&
							q.Filters[1].Field == "status" && q.Filters[1].Value == status
					})
				}
				ds.On("GetAllTransactionsWithFilterAndOptions", mock.Anything, matches(StatusApplied), mock.Anything, 1000, 0).
					Return([]model.Transaction(nil), (*int64)(nil), nil).Once()
				ds.On("GetTotalCommittedTransactions", mock.Anything, id).Return(big.NewInt(0), nil).Once()
				if id == "z-hold" {
					forged := hold.Clone()
					forged.TransactionID, forged.ParentTransaction, forged.Reference, forged.Status = "unrelated", id, "legacy-ref", StatusVoid
					forged.Source = "another-aggregate"
					one := int64(1)
					ds.On("GetAllTransactionsWithFilterAndOptions", mock.Anything, matches(StatusVoid), mock.Anything, 2, 0).
						Return([]model.Transaction{*forged}, &one, nil).Once()
				} else {
					ds.On("GetAllTransactionsWithFilterAndOptions", mock.Anything, matches(StatusVoid), mock.Anything, 2, 0).
						Return([]model.Transaction(nil), (*int64)(nil), nil).Once()
					ds.On("TransactionExistsByRef", mock.Anything, shadowVoidReference("parent", id)).Return(false, nil).Once()
				}
			}
			require.Error(t, b.voidShadowTransactions(ctx, "parent"))
			require.Equal(t, model.OutboxStatusPending, work.Status)
			ds.AssertNotCalled(t, "MarkOutboxCompleted", mock.Anything, mock.Anything)
			ds.AssertNotCalled(t, "RecordTransactionWithBalancesAndOutbox", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
			ds.AssertExpectations(t)
		})
	}
}
