package blnk

import (
	"context"
	"fmt"
	"testing"

	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

func TestLineageReceiptsPreserveMappedFundsAfterIdentityRename(t *testing.T) {
	for _, kind := range []string{"deposit", "transfer"} {
		for _, inflight := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/inflight=%t", kind, inflight), func(t *testing.T) {
				f := newLineageReservationFixture(t, AllocationFIFO)
				ctx := context.Background()
				before, err := f.ds.GetLineageMappingByProvider(ctx, f.source.BalanceID, "a")
				require.NoError(t, err)
				require.NotNil(t, before)

				// A worker may prepare a new provider's accounts before the
				// rename and publish its mapping after another worker retries.
				pending, err := f.b.creditLineageMapping(ctx, &f.source, "new")
				require.NoError(t, err)

				from := "@world"
				if kind == "transfer" {
					sender := newLineageReservationFixture(t, AllocationFIFO)
					from = sender.source.BalanceID
				}
				require.NoError(t, f.ds.UpdateIdentity(&model.Identity{IdentityID: f.source.IdentityID, FirstName: model.GenerateUUIDWithSuffix("renamed")}))
				receipt, err := f.b.QueueTransaction(ctx, &model.Transaction{
					Source: from, Destination: f.source.BalanceID, Amount: 10, Precision: 100, Currency: "USD", Inflight: inflight,
					Reference: model.GenerateUUIDWithSuffix("renamed_receipt"), SkipQueue: true, AllowOverdraft: kind == "deposit",
					MetaData: map[string]interface{}{LineageProviderKey: "a"},
				})
				require.NoError(t, err)
				f.processOutbox(t, receipt.TransactionID)
				entry, err := f.ds.GetOutboxByTransactionID(ctx, receipt.TransactionID)
				require.NoError(t, err)
				require.NotNil(t, entry)
				require.NoError(t, f.b.ProcessLineageFromOutbox(ctx, *entry))
				after, err := f.ds.GetLineageMappingByProvider(ctx, f.source.BalanceID, "a")
				require.NoError(t, err)
				require.Equal(t, before, after)
				shadow, err := f.ds.GetBalanceByIDLite(before.ShadowBalanceID)
				require.NoError(t, err)
				if inflight {
					require.Equal(t, "5000", shadow.DebitBalance.String())
					require.Equal(t, "1000", shadow.InflightDebitBalance.String())
				} else {
					require.Equal(t, "6000", shadow.DebitBalance.String())
				}

				// A provider first seen after the rename must credit the same aggregate.
				f.deposit(t, "new", 5)
				added, err := f.ds.GetLineageMappingByProvider(ctx, f.source.BalanceID, "new")
				require.NoError(t, err)
				require.NotNil(t, added)
				require.Equal(t, before.AggregateBalanceID, added.AggregateBalanceID)
				require.Equal(t, pending.ShadowBalanceID, added.ShadowBalanceID)
			})
		}
	}
}
