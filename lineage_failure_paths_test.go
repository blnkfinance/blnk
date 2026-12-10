package blnk

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/database/mocks"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestLineageCreditPreparationFailureDoesNotPost(t *testing.T) {
	for _, stage := range []string{"identity missing", "mapping read", "identity read", "shadow creation", "aggregate creation", "lock canceled", "reference read", "prior credit read"} {
		t.Run(stage, func(t *testing.T) {
			b, ds, txn, destination := newLineageCreditMock(t)
			ctx := context.Background()
			cause := errors.New("injected " + stage)
			switch stage {
			case "identity missing":
				destination.IdentityID = ""
			case "mapping read":
				ds.On("GetLineageMappings", mock.Anything, "main").Return([]model.LineageMapping(nil), cause)
			case "identity read":
				ds.On("GetLineageMappings", mock.Anything, "main").Return([]model.LineageMapping(nil), nil)
				ds.On("GetIdentityByID", "identity").Return((*model.Identity)(nil), cause)
			case "shadow creation", "aggregate creation":
				ds.On("GetLineageMappings", mock.Anything, "main").Return([]model.LineageMapping(nil), nil)
				ds.On("GetIdentityByID", "identity").Return(&model.Identity{IdentityID: "identity"}, nil)
				indicator := "@provider_identity_lineage"
				if stage == "aggregate creation" {
					ds.On("GetBalanceByIndicator", indicator, "USD").Return(&model.Balance{BalanceID: "shadow"}, nil)
					indicator = "@identity_lineage"
				}
				ds.On("GetBalanceByIndicator", indicator, "USD").Return((*model.Balance)(nil), fmt.Errorf("balance with indicator '%s' not found", indicator))
				ds.On("CreateBalance", mock.MatchedBy(func(balance model.Balance) bool { return balance.Indicator == indicator })).Return(model.Balance{}, cause)
			default:
				expectExistingCreditBalances(ds)
				switch stage {
				case "lock canceled":
					canceled, cancel := context.WithCancel(ctx)
					cancel()
					ctx = canceled
				case "reference read":
					ds.On("TransactionExistsByRef", mock.Anything, "deposit_shadow_provider").Return(false, cause)
				default:
					ds.On("TransactionExistsByRef", mock.Anything, "deposit_shadow_provider").Return(true, nil)
					ds.On("GetTransactionByRef", mock.Anything, "deposit_shadow_provider").Return(model.Transaction{}, cause)
				}
			}
			err := b.processLineageCredit(ctx, txn, destination, "provider")
			require.Error(t, err)
			if stage != "identity missing" && stage != "lock canceled" {
				require.ErrorIs(t, err, cause)
			}
			ds.AssertNotCalled(t, "UpsertLineageMapping", mock.Anything, mock.Anything)
			ds.AssertNotCalled(t, "RecordTransactionWithBalancesAndOutbox", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
			ds.AssertExpectations(t)
		})
	}
}

func TestLineageOutboxRejectsMalformedShadowWork(t *testing.T) {
	for _, tc := range []struct{ name, payload, want string }{
		{"malformed JSON", "{", "unmarshal"},
		{"invalid scalar amount", `{"parent_transaction_id":"parent","amount":"NaN"}`, "invalid amount"},
		{"invalid shadow amount", `{"parent_transaction_id":"parent","amounts":{"shadow":"bad"}}`, "invalid amount"},
		{"missing parent", `{"amount":"42"}`, "parent_transaction_id missing"},
	} {
		for _, kind := range []string{model.LineageTypeShadowCommit, model.LineageTypeShadowVoid} {
			t.Run(tc.name+"/"+kind, func(t *testing.T) {
				ds := new(mocks.MockDataSource)
				b := &Blnk{datasource: ds}
				err := b.ProcessLineageFromOutbox(context.Background(), model.LineageOutbox{LineageType: kind, Payload: []byte(tc.payload)})
				require.ErrorContains(t, err, tc.want)
				require.Empty(t, ds.Calls, "invalid work must fail before querying or moving funds")
			})
		}
	}
}

func TestLineageOutboxShadowFailuresRemainRetryable(t *testing.T) {
	for _, stage := range []string{"initial read", "initial pending", "shadow read", "commit write", "void write"} {
		for _, perShadow := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/per-shadow=%t", stage, perShadow), func(t *testing.T) {
				b, ds, _ := newSettlementMock(t)
				cause := errors.New("injected " + stage)
				entry := model.LineageOutbox{ID: 88, TransactionID: "parent_shadow_commit", LineageType: model.LineageTypeShadowCommit, Payload: []byte(`{"parent_transaction_id":"parent","amount":"0"}`)}
				if perShadow {
					entry.TransactionID = "parent_commit_shadow_commit"
					entry.Payload = []byte(`{"parent_transaction_id":"parent","commit_id":"commit","amounts":{"shadow":"42"}}`)
				}
				if stage == "void write" {
					entry.LineageType = model.LineageTypeShadowVoid
					entry.TransactionID = "parent_shadow_void"
				}
				switch stage {
				case "initial read":
					ds.On("GetOutboxByTransactionID", mock.Anything, "parent").Return((*model.LineageOutbox)(nil), cause)
				case "initial pending":
					ds.On("GetOutboxByTransactionID", mock.Anything, "parent").Return(&model.LineageOutbox{Status: model.OutboxStatusPending}, nil)
				default:
					ds.On("GetOutboxByTransactionID", mock.Anything, "parent").Return(&model.LineageOutbox{Status: model.OutboxStatusCompleted}, nil)
					ds.On("GetOutboxByTransactionID", mock.Anything, entry.TransactionID).Return(&entry, nil).Once()
					if stage == "void write" {
						ds.On("GetPendingShadowCommitOutbox", mock.Anything, "parent").Return([]model.LineageOutbox{}, nil).Once()
					}
					if stage == "commit write" && !perShadow {
						ds.On("GetTotalCommittedTransactions", mock.Anything, "shadow").Return(big.NewInt(0), nil).Once()
						ds.On("UpdateLineageOutboxPayload", mock.Anything, entry.TransactionID, mock.Anything).Return(nil).Once()
					}
					if stage == "shadow read" {
						ds.On("GetTransactionsByShadowFor", mock.Anything, "parent").Return([]model.Transaction(nil), cause)
					} else {
						ds.On("GetTransactionsByShadowFor", mock.Anything, "parent").Return([]model.Transaction{{TransactionID: "shadow", PreciseAmount: big.NewInt(42), Status: StatusInflight}}, nil)
						ds.On("GetTransaction", mock.Anything, "shadow").Return((*model.Transaction)(nil), cause)
					}
				}
				err := b.ProcessLineageFromOutbox(context.Background(), entry)
				require.Error(t, err)
				switch stage {
				case "initial pending":
					require.ErrorContains(t, err, "pending")
				case "commit write":
					require.ErrorContains(t, err, "failed to commit 1 shadow transactions: [shadow]")
				case "void write":
					require.ErrorContains(t, err, "failed to void 1 shadow transactions: [shadow]")
				default:
					require.ErrorIs(t, err, cause)
				}
				ds.AssertExpectations(t)
			})
		}
	}
}

func TestLineageWorkerDoesNotCompleteFailedWork(t *testing.T) {
	for _, markFails := range []bool{false, true} {
		t.Run(fmt.Sprintf("ack-fails=%t", markFails), func(t *testing.T) {
			ds := new(mocks.MockDataSource)
			entries := []model.LineageOutbox{{ID: 1, TransactionID: "broken"}, {ID: 2, TransactionID: "valid"}}
			ds.On("ClaimPendingOutboxEntries", mock.Anything, 100, 30*time.Second).Return(entries, nil).Once()
			ds.On("GetTransaction", mock.Anything, "broken").Return((*model.Transaction)(nil), errors.New("transaction unavailable")).Once()
			ds.On("GetTransaction", mock.Anything, "valid").Return(&model.Transaction{TransactionID: "valid"}, nil).Once()
			var markErr error
			if markFails {
				markErr = errors.New("ack unavailable")
			}
			ds.On("MarkOutboxFailed", mock.Anything, int64(1), mock.MatchedBy(func(message string) bool { return message != "" })).Return(markErr).Once()
			ds.On("MarkOutboxCompleted", mock.Anything, int64(2)).Return(markErr).Once()
			NewLineageOutboxProcessor(&Blnk{datasource: ds}).processBatch(context.Background())
			ds.AssertNotCalled(t, "MarkOutboxCompleted", mock.Anything, int64(1))
			ds.AssertNotCalled(t, "MarkOutboxFailed", mock.Anything, int64(2), mock.Anything)
			ds.AssertExpectations(t)
		})
	}
}

func TestLineageWorkerCanceledBatchDoesNotClaimOrComplete(t *testing.T) {
	ds := new(mocks.MockDataSource)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	NewLineageOutboxProcessor(&Blnk{datasource: ds}).processBatch(ctx)
	require.Empty(t, ds.Calls)

	ds = new(mocks.MockDataSource)
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	ds.On("ClaimPendingOutboxEntries", mock.Anything, 100, 30*time.Second).
		Run(func(mock.Arguments) { cancel() }).Return([]model.LineageOutbox{{ID: 1, TransactionID: "pending"}}, nil).Once()
	NewLineageOutboxProcessor(&Blnk{datasource: ds}).processBatch(ctx)
	ds.AssertNotCalled(t, "GetTransaction", mock.Anything, mock.Anything)
	ds.AssertNotCalled(t, "MarkOutboxCompleted", mock.Anything, mock.Anything)
	ds.AssertExpectations(t)
}

func TestLineageWorkerDependencyWaitDoesNotExhaustRetries(t *testing.T) {
	for _, status := range []string{model.OutboxStatusPending, model.OutboxStatusProcessing} {
		t.Run(status, func(t *testing.T) {
			b, ds, _ := newSettlementMock(t)
			entry := model.LineageOutbox{ID: 7, TransactionID: "settlement", MaxAttempts: 5,
				LineageType: model.LineageTypeShadowCommit,
				Payload:     []byte(`{"parent_transaction_id":"parent","amount":"0"}`)}
			// Model seven expired claim leases deterministically. Six dependency
			// waits already exceed the normal five-attempt failure budget.
			ds.On("ClaimPendingOutboxEntries", mock.Anything, 100, 30*time.Second).
				Return([]model.LineageOutbox{entry}, nil).Times(7)
			ds.On("GetOutboxByTransactionID", mock.Anything, "parent").
				Return(&model.LineageOutbox{Status: status}, nil).Times(6)
			ds.On("GetOutboxByTransactionID", mock.Anything, "parent").
				Return(&model.LineageOutbox{Status: model.OutboxStatusCompleted}, nil).Once()
			ds.On("GetTransactionsByShadowFor", mock.Anything, "parent").Return([]model.Transaction(nil), nil).Once()
			ds.On("GetOutboxByTransactionID", mock.Anything, "parent_shadow_commit").Return((*model.LineageOutbox)(nil), nil).Once()
			ds.On("MarkOutboxCompleted", mock.Anything, entry.ID).Return(nil).Once()
			p := NewLineageOutboxProcessor(b)
			for i := 0; i < 6; i++ {
				p.processBatch(context.Background())
			}
			ds.AssertNotCalled(t, "MarkOutboxFailed", mock.Anything, mock.Anything, mock.Anything)
			ds.AssertNotCalled(t, "MarkOutboxCompleted", mock.Anything, mock.Anything)
			p.processBatch(context.Background())
			ds.AssertNotCalled(t, "MarkOutboxFailed", mock.Anything, mock.Anything, mock.Anything)
			ds.AssertExpectations(t)
		})
	}
}

func TestLineageWorkerFailedDependencyIsRecordedAsFailure(t *testing.T) {
	ds := new(mocks.MockDataSource)
	entry := model.LineageOutbox{ID: 7, TransactionID: "settlement", LineageType: model.LineageTypeShadowVoid,
		Payload: []byte(`{"parent_transaction_id":"parent"}`)}
	ds.On("ClaimPendingOutboxEntries", mock.Anything, 100, 30*time.Second).Return([]model.LineageOutbox{entry}, nil).Once()
	ds.On("GetOutboxByTransactionID", mock.Anything, "parent").Return(&model.LineageOutbox{Status: model.OutboxStatusFailed}, nil).Once()
	ds.On("MarkOutboxFailed", mock.Anything, entry.ID, "initial lineage processing for parent has status failed").Return(nil).Once()
	NewLineageOutboxProcessor(&Blnk{datasource: ds}).processBatch(context.Background())
	ds.AssertNotCalled(t, "GetTransactionsByShadowFor", mock.Anything, mock.Anything)
	ds.AssertNotCalled(t, "MarkOutboxCompleted", mock.Anything, mock.Anything)
	ds.AssertExpectations(t)
}

func TestLineageWorkerPriorSettlementWaitDoesNotExhaustRetries(t *testing.T) {
	ds := new(mocks.MockDataSource)
	entry := model.LineageOutbox{ID: 71, TransactionID: "later_settlement", MaxAttempts: 5,
		LineageType: model.LineageTypeShadowVoid, Payload: []byte(`{"parent_transaction_id":"parent"}`)}
	ds.On("ClaimPendingOutboxEntries", mock.Anything, 100, 30*time.Second).
		Return([]model.LineageOutbox{entry}, nil).Times(6)
	// Preserve the wrapped sentinel across the processing boundary. Waiting
	// six leases for an earlier commit must not exhaust a five-attempt budget.
	ds.On("GetOutboxByTransactionID", mock.Anything, "parent").
		Return((*model.LineageOutbox)(nil), fmt.Errorf("dependency: %w", errPriorShadowCommitPending)).Times(6)
	p := NewLineageOutboxProcessor(&Blnk{datasource: ds})
	for i := 0; i < 6; i++ {
		p.processBatch(context.Background())
	}
	ds.AssertNotCalled(t, "MarkOutboxFailed", mock.Anything, mock.Anything, mock.Anything)
	ds.AssertNotCalled(t, "MarkOutboxCompleted", mock.Anything, mock.Anything)
	ds.AssertExpectations(t)
}
