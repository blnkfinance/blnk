package blnk

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestLineageCreditPreparationFailureDoesNotPost(t *testing.T) {
	for _, stage := range []string{"identity missing", "identity read", "shadow creation", "aggregate creation", "lock canceled", "reference read", "prior credit read"} {
		t.Run(stage, func(t *testing.T) {
			b, ds, txn, destination := newLineageCreditMock(t)
			ctx := context.Background()
			cause := errors.New("injected " + stage)
			switch stage {
			case "identity missing":
				destination.IdentityID = ""
			case "identity read":
				ds.On("GetIdentityByID", "identity").Return((*model.Identity)(nil), cause)
			case "shadow creation", "aggregate creation":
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
				if stage == "lock canceled" {
					canceled, cancel := context.WithCancel(ctx)
					cancel()
					ctx = canceled
				} else if stage == "reference read" {
					ds.On("TransactionExistsByRef", mock.Anything, "deposit_shadow_provider").Return(false, cause)
				} else {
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
