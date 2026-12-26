package blnk

import (
	"context"
	"fmt"
	"testing"

	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestInitialLineageReceiptCannotAdoptAnotherParentHold(t *testing.T) {
	for _, stage := range []string{"execution", "manifest"} {
		for _, parentID := range []string{"", "bulk_unrelated"} {
			t.Run(fmt.Sprintf("%s/parent=%q", stage, parentID), func(t *testing.T) {
				b, ds, _, _ := newPostingFailureBlnk(t)
				parent := dryRunTxn("main-hold", "main-source", "main-destination", 40, StatusInflight)
				planned := initialLineageHold{shadowHoldRecord: shadowHoldRecord{
					Reference: releaseReference(parent.Reference, "provider"),
					Source:    "aggregate", Destination: "shadow", Currency: "USD", Precision: 1,
					Amount: "40", Kind: "release", Provider: "provider",
				}}
				prior := dryRunTxn("existing-hold", planned.Source, planned.Destination, 40, StatusInflight)
				prior.Reference = planned.Reference
				prior.ParentTransaction = parentID
				// This row matches every monetary field and the canonical reference,
				// but a nonempty parent lets a different group settle the same hold.
				ds.On("GetTransactionByRef", mock.Anything, planned.Reference).
					Return(model.Transaction{TransactionID: prior.TransactionID}, nil).Once()
				ds.On("GetTransaction", mock.Anything, prior.TransactionID).Return(prior, nil).Once()
				var err error
				if stage == "execution" {
					ds.On("TransactionExistsByRef", mock.Anything, planned.Reference).Return(true, nil).Once()
					err = b.executeInitialLineageHold(context.Background(), parent, planned)
				} else {
					var records []shadowHoldRecord
					records, err = b.initialPlanShadowHolds(context.Background(), &initialLineagePlan{Holds: []initialLineageHold{planned}})
					if parentID == "" {
						require.Len(t, records, 1)
						require.Equal(t, prior.TransactionID, records[0].ID)
					} else {
						require.Nil(t, records, "a foreign grouped hold must not become this initial plan's manifest")
					}
				}
				if parentID == "" {
					require.NoError(t, err, "genuine parentless shadow retries remain valid")
				} else {
					require.Error(t, err, "matching money and reference cannot prove ownership of another group's hold")
				}
				ds.AssertNotCalled(t, "RecordTransactionWithBalancesAndOutbox", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
				ds.AssertExpectations(t)
			})
		}
	}
}
