package blnk

import (
	"context"
	"fmt"
	"math/big"
	"testing"
	"time"

	"github.com/blnkfinance/blnk/database/mocks"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestLineageSourcesReserveProviderInflightCredits(t *testing.T) {
	reservedAmount := func(amount int64) *int64 { return &amount }
	for _, shift := range []uint{0, 70} {
		for _, tc := range []struct {
			name                          string
			debit, credit, pendingDeposit int64
			reserved                      *int64
			want                          int64
		}{
			{name: "no reservations", debit: 100, credit: 20, want: 80},
			{name: "partial reservation", debit: 100, credit: 20, reserved: reservedAmount(30), want: 50},
			{name: "fully reserved", debit: 100, credit: 20, reserved: reservedAmount(80)},
			{name: "over reserved", debit: 100, credit: 20, reserved: reservedAmount(90)},
			{name: "pending deposits are unavailable", pendingDeposit: 100},
			{name: "pending deposits cannot offset reservations", debit: 100, credit: 20, reserved: reservedAmount(90), pendingDeposit: 100},
		} {
			t.Run(fmt.Sprintf("%s/shift=%d", tc.name, shift), func(t *testing.T) {
				scale := func(value int64) *big.Int { return new(big.Int).Lsh(big.NewInt(value), shift) }
				balance := &model.Balance{
					BalanceID: "provider", DebitBalance: scale(tc.debit), CreditBalance: scale(tc.credit),
					InflightDebitBalance: scale(tc.pendingDeposit),
				}
				if tc.reserved != nil {
					balance.InflightCreditBalance = scale(*tc.reserved)
				}
				before := balance.Clone()
				ds := new(mocks.MockDataSource)
				ds.On("GetBalancesByIDsLite", mock.Anything, []string{balance.BalanceID}).
					Return(map[string]*model.Balance{balance.BalanceID: balance}, nil).Once()
				b := &Blnk{datasource: ds}
				mappings := []model.LineageMapping{{ShadowBalanceID: balance.BalanceID}}
				ctx := context.Background()
				sources, err := b.getLineageSources(ctx, mappings)
				require.NoError(t, err)
				if tc.want == 0 {
					require.Empty(t, sources, "reserved and unsettled funds must not be allocated to another debit")
				} else {
					require.Len(t, sources, 1)
					require.Equal(t, scale(tc.want), sources[0].Balance)
				}
				main := &model.Balance{BalanceID: "main", TrackFundLineage: true}
				ds.On("GetBalanceByID", main.BalanceID, []string(nil), false).Return(main, nil).Once()
				ds.On("GetLineageMappings", mock.Anything, main.BalanceID).Return(mappings, nil).Once()
				ds.On("GetBalanceByIDLite", balance.BalanceID).Return(balance, nil).Once()
				lineage, err := b.GetBalanceLineage(ctx, main.BalanceID)
				require.NoError(t, err)
				require.Len(t, lineage.Providers, 1)
				require.Zero(t, lineage.TotalWithLineage.Cmp(scale(tc.want)))
				require.Zero(t, lineage.Providers[0].Available.Cmp(scale(tc.want)))
				require.Zero(t, lineage.Providers[0].Amount.Cmp(scale(tc.debit)))
				require.Zero(t, lineage.Providers[0].Spent.Cmp(scale(tc.credit)))
				require.Equal(t, before, balance, "availability calculation must preserve the stored balance snapshot")
				ds.AssertExpectations(t)
			})
		}
	}
}

func TestLineageAllocationSkipsProviderReservedByAnotherHold(t *testing.T) {
	first := &model.Balance{BalanceID: "first", DebitBalance: big.NewInt(5000), CreditBalance: new(big.Int), InflightCreditBalance: big.NewInt(5000)}
	second := &model.Balance{BalanceID: "second", DebitBalance: big.NewInt(5000), CreditBalance: new(big.Int)}
	mappings := []model.LineageMapping{
		{ShadowBalanceID: first.BalanceID, CreatedAt: time.Unix(1, 0)},
		{ShadowBalanceID: second.BalanceID, CreatedAt: time.Unix(2, 0)},
	}
	ds := new(mocks.MockDataSource)
	ds.On("GetBalancesByIDsLite", mock.Anything, []string{first.BalanceID, second.BalanceID}).
		Return(map[string]*model.Balance{first.BalanceID: first, second.BalanceID: second}, nil).Once()
	b := &Blnk{datasource: ds}
	sources, err := b.getLineageSources(context.Background(), mappings)
	require.NoError(t, err)
	allocations := b.calculateAllocation(sources, big.NewInt(5000), AllocationFIFO)
	require.Equal(t, []Allocation{{BalanceID: second.BalanceID, Amount: big.NewInt(5000)}}, allocations,
		"a second hold must use the next provider while the first provider's settled funds are reserved")
	ds.AssertExpectations(t)
}
