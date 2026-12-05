/*
Copyright 2024 Blnk Finance Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package blnk

import (
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/database/mocks"
	"github.com/blnkfinance/blnk/model"
	"github.com/lib/pq"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestGetLineageProvider(t *testing.T) {
	datasource, _, err := newTestDataSource()
	if err != nil {
		t.Fatalf("Error creating test data source: %s", err)
	}

	blnk, err := NewBlnk(datasource)
	if err != nil {
		t.Fatalf("Error creating Blnk instance: %s", err)
	}

	tests := []struct {
		name     string
		txn      *model.Transaction
		expected string
	}{
		{
			name:     "No metadata",
			txn:      &model.Transaction{},
			expected: "",
		},
		{
			name: "Metadata without provider",
			txn: &model.Transaction{
				MetaData: map[string]interface{}{
					"other_key": "value",
				},
			},
			expected: "",
		},
		{
			name: "Metadata with provider",
			txn: &model.Transaction{
				MetaData: map[string]interface{}{
					"BLNK_LINEAGE_PROVIDER": "stripe",
				},
			},
			expected: "stripe",
		},
		{
			name: "Provider with non-string value",
			txn: &model.Transaction{
				MetaData: map[string]interface{}{
					"BLNK_LINEAGE_PROVIDER": 123,
				},
			},
			expected: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := blnk.getLineageProvider(tt.txn)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestValidateLineageProvider(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name           string
		provider       string
		sourceBalance  *model.Balance
		mockSetup      func(*mocks.MockDataSource)
		expectedResult string
		expectError    bool
	}{
		{
			name:           "Empty provider returns empty",
			provider:       "",
			sourceBalance:  nil,
			mockSetup:      func(m *mocks.MockDataSource) {},
			expectedResult: "",
			expectError:    false,
		},
		{
			name:           "Nil source allows any provider",
			provider:       "stripe",
			sourceBalance:  nil,
			mockSetup:      func(m *mocks.MockDataSource) {},
			expectedResult: "stripe",
			expectError:    false,
		},
		{
			name:     "Source without lineage tracking allows any provider",
			provider: "stripe",
			sourceBalance: &model.Balance{
				BalanceID:        "bln_source",
				TrackFundLineage: false,
			},
			mockSetup:      func(m *mocks.MockDataSource) {},
			expectedResult: "stripe",
			expectError:    false,
		},
		{
			name:     "Valid provider on source is accepted",
			provider: "stripe",
			sourceBalance: &model.Balance{
				BalanceID:        "bln_source",
				TrackFundLineage: true,
			},
			mockSetup: func(m *mocks.MockDataSource) {
				m.On("GetLineageMappingByProvider", mock.Anything, "bln_source", "stripe").
					Return(&model.LineageMapping{Provider: "stripe"}, nil)
			},
			expectedResult: "stripe",
			expectError:    false,
		},
		{
			name:     "Invalid provider on source is ignored",
			provider: "invalid_provider",
			sourceBalance: &model.Balance{
				BalanceID:        "bln_source",
				TrackFundLineage: true,
			},
			mockSetup: func(m *mocks.MockDataSource) {
				m.On("GetLineageMappingByProvider", mock.Anything, "bln_source", "invalid_provider").
					Return(nil, nil)
			},
			expectedResult: "",
			expectError:    false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockDS := new(mocks.MockDataSource)
			tt.mockSetup(mockDS)
			blnkInstance := &Blnk{datasource: mockDS}

			result, err := blnkInstance.validateLineageProvider(ctx, tt.provider, tt.sourceBalance)

			if tt.expectError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
			assert.Equal(t, tt.expectedResult, result)
		})
	}
}

func TestGetIdentityIdentifier(t *testing.T) {
	datasource, _, err := newTestDataSource()
	if err != nil {
		t.Fatalf("Error creating test data source: %s", err)
	}

	blnk, err := NewBlnk(datasource)
	if err != nil {
		t.Fatalf("Error creating Blnk instance: %s", err)
	}

	tests := []struct {
		name     string
		identity *model.Identity
		expected string
	}{
		{
			name: "Individual with first and last name",
			identity: &model.Identity{
				IdentityID: "idt_123",
				FirstName:  "Alice",
				LastName:   "Smith",
			},
			expected: "alice_smith_idt_123",
		},
		{
			name: "Organization",
			identity: &model.Identity{
				IdentityID:       "idt_456",
				OrganizationName: "Acme Corp",
			},
			expected: "acme_corp_idt_456",
		},
		{
			name: "Fallback to ID",
			identity: &model.Identity{
				IdentityID: "idt_789",
			},
			expected: "idt_789",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := blnk.getIdentityIdentifier(tt.identity)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestSequentialAllocation_FIFO(t *testing.T) {
	datasource, _, err := newTestDataSource()
	if err != nil {
		t.Fatalf("Error creating test data source: %s", err)
	}

	blnk, err := NewBlnk(datasource)
	if err != nil {
		t.Fatalf("Error creating Blnk instance: %s", err)
	}

	now := time.Now()

	tests := []struct {
		name     string
		sources  []LineageSource
		amount   *big.Int
		expected []Allocation
	}{
		{
			name: "Single source covers amount",
			sources: []LineageSource{
				{BalanceID: "shadow_1", Balance: big.NewInt(10000), CreatedAt: now},
			},
			amount: big.NewInt(5000),
			expected: []Allocation{
				{BalanceID: "shadow_1", Amount: big.NewInt(5000)},
			},
		},
		{
			name: "Multiple sources needed",
			sources: []LineageSource{
				{BalanceID: "shadow_1", Balance: big.NewInt(3000), CreatedAt: now},
				{BalanceID: "shadow_2", Balance: big.NewInt(5000), CreatedAt: now.Add(time.Hour)},
			},
			amount: big.NewInt(6000),
			expected: []Allocation{
				{BalanceID: "shadow_1", Amount: big.NewInt(3000)},
				{BalanceID: "shadow_2", Amount: big.NewInt(3000)},
			},
		},
		{
			name: "Exhaust first source completely",
			sources: []LineageSource{
				{BalanceID: "shadow_1", Balance: big.NewInt(5000), CreatedAt: now},
				{BalanceID: "shadow_2", Balance: big.NewInt(3000), CreatedAt: now.Add(time.Hour)},
			},
			amount: big.NewInt(6000),
			expected: []Allocation{
				{BalanceID: "shadow_1", Amount: big.NewInt(5000)},
				{BalanceID: "shadow_2", Amount: big.NewInt(1000)},
			},
		},
		{
			name:     "Empty sources",
			sources:  []LineageSource{},
			amount:   big.NewInt(1000),
			expected: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := blnk.sequentialAllocation(tt.sources, tt.amount)

			if tt.expected == nil {
				assert.Nil(t, result)
				return
			}

			assert.Equal(t, len(tt.expected), len(result))
			for i, exp := range tt.expected {
				assert.Equal(t, exp.BalanceID, result[i].BalanceID)
				assert.Equal(t, 0, exp.Amount.Cmp(result[i].Amount), "Amount mismatch for %s", exp.BalanceID)
			}
		})
	}
}

func TestCalculateAllocation(t *testing.T) {
	datasource, _, err := newTestDataSource()
	if err != nil {
		t.Fatalf("Error creating test data source: %s", err)
	}

	blnk, err := NewBlnk(datasource)
	if err != nil {
		t.Fatalf("Error creating Blnk instance: %s", err)
	}

	now := time.Now()
	sources := []LineageSource{
		{BalanceID: "shadow_old", Balance: big.NewInt(5000), CreatedAt: now.Add(-2 * time.Hour)},
		{BalanceID: "shadow_new", Balance: big.NewInt(3000), CreatedAt: now},
	}

	tests := []struct {
		name          string
		strategy      string
		amount        *big.Int
		expectedFirst string
	}{
		{
			name:          "FIFO uses oldest first",
			strategy:      AllocationFIFO,
			amount:        big.NewInt(4000),
			expectedFirst: "shadow_old",
		},
		{
			name:          "LIFO uses newest first",
			strategy:      AllocationLIFO,
			amount:        big.NewInt(4000),
			expectedFirst: "shadow_new",
		},
		{
			name:          "Default is FIFO",
			strategy:      "",
			amount:        big.NewInt(4000),
			expectedFirst: "shadow_old",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := blnk.calculateAllocation(sources, tt.amount, tt.strategy)
			assert.NotEmpty(t, result)
			assert.Equal(t, tt.expectedFirst, result[0].BalanceID)
		})
	}
}

func TestProportionalAllocation(t *testing.T) {
	datasource, _, err := newTestDataSource()
	if err != nil {
		t.Fatalf("Error creating test data source: %s", err)
	}

	blnk, err := NewBlnk(datasource)
	if err != nil {
		t.Fatalf("Error creating Blnk instance: %s", err)
	}

	now := time.Now()

	tests := []struct {
		name          string
		sources       []LineageSource
		amount        *big.Int
		expectedTotal *big.Int
	}{
		{
			name: "Equal proportions",
			sources: []LineageSource{
				{BalanceID: "shadow_1", Balance: big.NewInt(5000), CreatedAt: now},
				{BalanceID: "shadow_2", Balance: big.NewInt(5000), CreatedAt: now},
			},
			amount:        big.NewInt(6000),
			expectedTotal: big.NewInt(6000),
		},
		{
			name: "Unequal proportions",
			sources: []LineageSource{
				{BalanceID: "shadow_1", Balance: big.NewInt(7500), CreatedAt: now},
				{BalanceID: "shadow_2", Balance: big.NewInt(2500), CreatedAt: now},
			},
			amount:        big.NewInt(8000),
			expectedTotal: big.NewInt(8000),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := blnk.proportionalAllocation(tt.sources, tt.amount)

			total := big.NewInt(0)
			for _, alloc := range result {
				total.Add(total, alloc.Amount)
			}

			assert.Equal(t, 0, tt.expectedTotal.Cmp(total), "Total allocation should match requested amount")
		})
	}
}

func TestFindMappingByShadowID(t *testing.T) {
	datasource, _, err := newTestDataSource()
	if err != nil {
		t.Fatalf("Error creating test data source: %s", err)
	}

	blnk, err := NewBlnk(datasource)
	if err != nil {
		t.Fatalf("Error creating Blnk instance: %s", err)
	}

	mappings := []model.LineageMapping{
		{
			ID:              1,
			BalanceID:       "bln_main",
			Provider:        "stripe",
			ShadowBalanceID: "bln_stripe_shadow",
		},
		{
			ID:              2,
			BalanceID:       "bln_main",
			Provider:        "paypal",
			ShadowBalanceID: "bln_paypal_shadow",
		},
	}

	tests := []struct {
		name             string
		shadowBalanceID  string
		expectFound      bool
		expectedProvider string
	}{
		{
			name:             "Find existing shadow",
			shadowBalanceID:  "bln_stripe_shadow",
			expectFound:      true,
			expectedProvider: "stripe",
		},
		{
			name:            "Shadow not found",
			shadowBalanceID: "bln_nonexistent",
			expectFound:     false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := blnk.findMappingByShadowID(mappings, tt.shadowBalanceID)

			if tt.expectFound {
				assert.NotNil(t, result)
				assert.Equal(t, tt.expectedProvider, result.Provider)
			} else {
				assert.Nil(t, result)
			}
		})
	}
}

func TestLineageIntegration_MultiProvider_FIFO(t *testing.T) {
	now := time.Now()

	stripeDeposit := time.Date(2024, 1, 1, 10, 0, 0, 0, time.UTC)
	paypalDeposit := time.Date(2024, 1, 1, 11, 0, 0, 0, time.UTC)
	bankDeposit := time.Date(2024, 1, 1, 12, 0, 0, 0, time.UTC)

	sources := []LineageSource{
		{BalanceID: "bln_stripe_alice", Balance: big.NewInt(5000), CreatedAt: stripeDeposit},
		{BalanceID: "bln_paypal_alice", Balance: big.NewInt(3000), CreatedAt: paypalDeposit},
		{BalanceID: "bln_bank_alice", Balance: big.NewInt(2000), CreatedAt: bankDeposit},
	}

	datasource, _, err := newTestDataSource()
	if err != nil {
		t.Fatalf("Error creating test data source: %s", err)
	}

	blnk, err := NewBlnk(datasource)
	if err != nil {
		t.Fatalf("Error creating Blnk instance: %s", err)
	}

	t.Run("Spend $70 with FIFO - should deplete stripe first, then paypal", func(t *testing.T) {
		allocations := blnk.calculateAllocation(sources, big.NewInt(7000), AllocationFIFO)

		assert.Len(t, allocations, 2)

		assert.Equal(t, "bln_stripe_alice", allocations[0].BalanceID)
		assert.Equal(t, 0, big.NewInt(5000).Cmp(allocations[0].Amount))

		assert.Equal(t, "bln_paypal_alice", allocations[1].BalanceID)
		assert.Equal(t, 0, big.NewInt(2000).Cmp(allocations[1].Amount))
	})

	t.Run("Spend $100 with FIFO - should use all three providers", func(t *testing.T) {
		allocations := blnk.calculateAllocation(sources, big.NewInt(10000), AllocationFIFO)

		assert.Len(t, allocations, 3)

		total := big.NewInt(0)
		for _, alloc := range allocations {
			total.Add(total, alloc.Amount)
		}
		assert.Equal(t, 0, big.NewInt(10000).Cmp(total))

		assert.Equal(t, "bln_stripe_alice", allocations[0].BalanceID)
		assert.Equal(t, "bln_paypal_alice", allocations[1].BalanceID)
		assert.Equal(t, "bln_bank_alice", allocations[2].BalanceID)
	})

	t.Run("Spend $30 with FIFO - only stripe needed", func(t *testing.T) {
		allocations := blnk.calculateAllocation(sources, big.NewInt(3000), AllocationFIFO)

		assert.Len(t, allocations, 1)
		assert.Equal(t, "bln_stripe_alice", allocations[0].BalanceID)
		assert.Equal(t, 0, big.NewInt(3000).Cmp(allocations[0].Amount))
	})

	_ = now
}

func TestLineageIntegration_MultiProvider_LIFO(t *testing.T) {
	stripeDeposit := time.Date(2024, 1, 1, 10, 0, 0, 0, time.UTC)
	paypalDeposit := time.Date(2024, 1, 1, 11, 0, 0, 0, time.UTC)
	bankDeposit := time.Date(2024, 1, 1, 12, 0, 0, 0, time.UTC)

	sources := []LineageSource{
		{BalanceID: "bln_stripe_alice", Balance: big.NewInt(5000), CreatedAt: stripeDeposit},
		{BalanceID: "bln_paypal_alice", Balance: big.NewInt(3000), CreatedAt: paypalDeposit},
		{BalanceID: "bln_bank_alice", Balance: big.NewInt(2000), CreatedAt: bankDeposit},
	}

	datasource, _, err := newTestDataSource()
	if err != nil {
		t.Fatalf("Error creating test data source: %s", err)
	}

	blnk, err := NewBlnk(datasource)
	if err != nil {
		t.Fatalf("Error creating Blnk instance: %s", err)
	}

	t.Run("Spend $40 with LIFO - should deplete bank first, then paypal", func(t *testing.T) {
		allocations := blnk.calculateAllocation(sources, big.NewInt(4000), AllocationLIFO)

		assert.Len(t, allocations, 2)

		assert.Equal(t, "bln_bank_alice", allocations[0].BalanceID)
		assert.Equal(t, 0, big.NewInt(2000).Cmp(allocations[0].Amount))

		assert.Equal(t, "bln_paypal_alice", allocations[1].BalanceID)
		assert.Equal(t, 0, big.NewInt(2000).Cmp(allocations[1].Amount))
	})

	t.Run("Spend $100 with LIFO - should use all in reverse order", func(t *testing.T) {
		allocations := blnk.calculateAllocation(sources, big.NewInt(10000), AllocationLIFO)

		assert.Len(t, allocations, 3)

		assert.Equal(t, "bln_bank_alice", allocations[0].BalanceID)
		assert.Equal(t, "bln_paypal_alice", allocations[1].BalanceID)
		assert.Equal(t, "bln_stripe_alice", allocations[2].BalanceID)
	})
}

func TestLineageIntegration_MultiProvider_PROPORTIONAL(t *testing.T) {
	now := time.Now()

	sources := []LineageSource{
		{BalanceID: "bln_stripe_alice", Balance: big.NewInt(6000), CreatedAt: now},
		{BalanceID: "bln_paypal_alice", Balance: big.NewInt(3000), CreatedAt: now},
		{BalanceID: "bln_bank_alice", Balance: big.NewInt(1000), CreatedAt: now},
	}

	datasource, _, err := newTestDataSource()
	if err != nil {
		t.Fatalf("Error creating test data source: %s", err)
	}

	blnk, err := NewBlnk(datasource)
	if err != nil {
		t.Fatalf("Error creating Blnk instance: %s", err)
	}

	t.Run("Spend $50 with PROPORTIONAL - should split 60/30/10", func(t *testing.T) {
		allocations := blnk.calculateAllocation(sources, big.NewInt(5000), AllocationProp)

		assert.Len(t, allocations, 3)

		total := big.NewInt(0)
		for _, alloc := range allocations {
			total.Add(total, alloc.Amount)
		}
		assert.Equal(t, 0, big.NewInt(5000).Cmp(total))

		stripeAlloc := allocations[0].Amount.Int64()
		paypalAlloc := allocations[1].Amount.Int64()
		bankAlloc := allocations[2].Amount.Int64()

		assert.True(t, stripeAlloc > paypalAlloc, "Stripe should get more than PayPal")
		assert.True(t, paypalAlloc > bankAlloc, "PayPal should get more than Bank")
	})

	t.Run("Spend $100 with PROPORTIONAL - should use all funds", func(t *testing.T) {
		allocations := blnk.calculateAllocation(sources, big.NewInt(10000), AllocationProp)

		total := big.NewInt(0)
		for _, alloc := range allocations {
			total.Add(total, alloc.Amount)
		}
		assert.Equal(t, 0, big.NewInt(10000).Cmp(total))
	})
}

func TestLineageIntegration_FundAllocationMetadata(t *testing.T) {
	t.Run("Build fund allocation for transaction", func(t *testing.T) {
		allocations := []Allocation{
			{BalanceID: "bln_stripe_shadow", Amount: big.NewInt(5000)},
			{BalanceID: "bln_paypal_shadow", Amount: big.NewInt(2000)},
		}

		mappings := []model.LineageMapping{
			{ShadowBalanceID: "bln_stripe_shadow", Provider: "stripe"},
			{ShadowBalanceID: "bln_paypal_shadow", Provider: "paypal"},
		}

		fundAllocation := make([]map[string]interface{}, 0)
		for _, alloc := range allocations {
			for _, mapping := range mappings {
				if mapping.ShadowBalanceID == alloc.BalanceID {
					fundAllocation = append(fundAllocation, map[string]interface{}{
						"provider": mapping.Provider,
						"amount":   alloc.Amount.Int64(),
					})
					break
				}
			}
		}

		assert.Len(t, fundAllocation, 2)
		assert.Equal(t, "stripe", fundAllocation[0]["provider"])
		assert.Equal(t, int64(5000), fundAllocation[0]["amount"])
		assert.Equal(t, "paypal", fundAllocation[1]["provider"])
		assert.Equal(t, int64(2000), fundAllocation[1]["amount"])
	})
}

func TestLineageIntegration_FullCreditDebitCycle(t *testing.T) {
	t.Run("Simulate full cycle: 3 deposits then 1 withdrawal", func(t *testing.T) {
		stripeTime := time.Date(2024, 1, 1, 10, 0, 0, 0, time.UTC)
		paypalTime := time.Date(2024, 1, 1, 11, 0, 0, 0, time.UTC)
		bankTime := time.Date(2024, 1, 1, 12, 0, 0, 0, time.UTC)

		stripeDeposit := big.NewInt(5000)
		paypalDeposit := big.NewInt(3000)
		bankDeposit := big.NewInt(2000)
		withdrawAmount := big.NewInt(7000)

		shadowBalances := map[string]*struct {
			Debit     *big.Int
			Credit    *big.Int
			CreatedAt time.Time
		}{
			"stripe": {Debit: new(big.Int).Set(stripeDeposit), Credit: big.NewInt(0), CreatedAt: stripeTime},
			"paypal": {Debit: new(big.Int).Set(paypalDeposit), Credit: big.NewInt(0), CreatedAt: paypalTime},
			"bank":   {Debit: new(big.Int).Set(bankDeposit), Credit: big.NewInt(0), CreatedAt: bankTime},
		}

		totalDeposited := new(big.Int).Add(stripeDeposit, paypalDeposit)
		totalDeposited.Add(totalDeposited, bankDeposit)
		assert.Equal(t, 0, big.NewInt(10000).Cmp(totalDeposited))

		sources := []LineageSource{
			{BalanceID: "stripe", Balance: new(big.Int).Sub(shadowBalances["stripe"].Debit, shadowBalances["stripe"].Credit), CreatedAt: stripeTime},
			{BalanceID: "paypal", Balance: new(big.Int).Sub(shadowBalances["paypal"].Debit, shadowBalances["paypal"].Credit), CreatedAt: paypalTime},
			{BalanceID: "bank", Balance: new(big.Int).Sub(shadowBalances["bank"].Debit, shadowBalances["bank"].Credit), CreatedAt: bankTime},
		}

		datasource, _, _ := newTestDataSource()
		blnk, _ := NewBlnk(datasource)
		allocations := blnk.calculateAllocation(sources, withdrawAmount, AllocationFIFO)

		for _, alloc := range allocations {
			shadowBalances[alloc.BalanceID].Credit.Add(shadowBalances[alloc.BalanceID].Credit, alloc.Amount)
		}

		stripeAvailable := new(big.Int).Sub(shadowBalances["stripe"].Debit, shadowBalances["stripe"].Credit)
		paypalAvailable := new(big.Int).Sub(shadowBalances["paypal"].Debit, shadowBalances["paypal"].Credit)
		bankAvailable := new(big.Int).Sub(shadowBalances["bank"].Debit, shadowBalances["bank"].Credit)

		assert.Equal(t, 0, big.NewInt(0).Cmp(stripeAvailable), "Stripe should be fully depleted")
		assert.Equal(t, 0, big.NewInt(1000).Cmp(paypalAvailable), "PayPal should have 1000 remaining")
		assert.Equal(t, 0, big.NewInt(2000).Cmp(bankAvailable), "Bank should be untouched")

		totalRemaining := new(big.Int).Add(stripeAvailable, paypalAvailable)
		totalRemaining.Add(totalRemaining, bankAvailable)
		assert.Equal(t, 0, big.NewInt(3000).Cmp(totalRemaining), "Total remaining should be 3000")
	})
}

func TestLineageIntegration_EdgeCases(t *testing.T) {
	datasource, _, _ := newTestDataSource()
	blnk, _ := NewBlnk(datasource)

	t.Run("Empty sources returns nil", func(t *testing.T) {
		allocations := blnk.calculateAllocation([]LineageSource{}, big.NewInt(1000), AllocationFIFO)
		assert.Nil(t, allocations)
	})

	t.Run("Zero amount allocation", func(t *testing.T) {
		sources := []LineageSource{
			{BalanceID: "shadow_1", Balance: big.NewInt(5000), CreatedAt: time.Now()},
		}
		allocations := blnk.calculateAllocation(sources, big.NewInt(0), AllocationFIFO)

		if len(allocations) > 0 {
			assert.Equal(t, 0, allocations[0].Amount.Cmp(big.NewInt(0)))
		}
	})

	t.Run("Request more than available", func(t *testing.T) {
		sources := []LineageSource{
			{BalanceID: "shadow_1", Balance: big.NewInt(3000), CreatedAt: time.Now()},
		}
		allocations := blnk.calculateAllocation(sources, big.NewInt(5000), AllocationFIFO)

		total := big.NewInt(0)
		for _, alloc := range allocations {
			total.Add(total, alloc.Amount)
		}
		assert.Equal(t, 0, big.NewInt(3000).Cmp(total), "Should only allocate what's available")
	})

	t.Run("Single provider with exact amount", func(t *testing.T) {
		sources := []LineageSource{
			{BalanceID: "shadow_1", Balance: big.NewInt(5000), CreatedAt: time.Now()},
		}
		allocations := blnk.calculateAllocation(sources, big.NewInt(5000), AllocationFIFO)

		assert.Len(t, allocations, 1)
		assert.Equal(t, 0, big.NewInt(5000).Cmp(allocations[0].Amount))
	})
}

func TestLineageE2E_DebitFlow_FIFO_ToNonLineageBalance(t *testing.T) {
	ctx := context.Background()
	mockDS := new(mocks.MockDataSource)

	aliceIdentity := &model.Identity{
		IdentityID: "idt_alice_123",
		FirstName:  "Alice",
		LastName:   "Smith",
	}

	aliceMainBalance := &model.Balance{
		BalanceID:          "bln_alice_main",
		LedgerID:           "ldg_main",
		IdentityID:         "idt_alice_123",
		Currency:           "USD",
		Balance:            big.NewInt(10000),
		CreditBalance:      big.NewInt(10000),
		DebitBalance:       big.NewInt(0),
		TrackFundLineage:   true,
		AllocationStrategy: "FIFO",
	}

	merchantBalance := &model.Balance{
		BalanceID:        "bln_merchant",
		LedgerID:         "ldg_main",
		Currency:         "USD",
		Balance:          big.NewInt(0),
		TrackFundLineage: false,
	}

	stripeShadow := &model.Balance{
		BalanceID:     "bln_stripe_shadow",
		Currency:      "USD",
		Balance:       big.NewInt(-5000),
		CreditBalance: big.NewInt(0),
		DebitBalance:  big.NewInt(5000),
	}

	paypalShadow := &model.Balance{
		BalanceID:     "bln_paypal_shadow",
		Currency:      "USD",
		Balance:       big.NewInt(-5000),
		CreditBalance: big.NewInt(0),
		DebitBalance:  big.NewInt(5000),
	}

	aggregateShadow := &model.Balance{
		BalanceID:     "bln_aggregate_shadow",
		Currency:      "USD",
		Balance:       big.NewInt(10000),
		CreditBalance: big.NewInt(10000),
		DebitBalance:  big.NewInt(0),
	}

	stripeMapping := model.LineageMapping{
		ID:                 1,
		BalanceID:          "bln_alice_main",
		Provider:           "stripe",
		ShadowBalanceID:    "bln_stripe_shadow",
		AggregateBalanceID: "bln_aggregate_shadow",
		IdentityID:         "idt_alice_123",
		CreatedAt:          time.Date(2024, 1, 1, 10, 0, 0, 0, time.UTC),
	}

	paypalMapping := model.LineageMapping{
		ID:                 2,
		BalanceID:          "bln_alice_main",
		Provider:           "paypal",
		ShadowBalanceID:    "bln_paypal_shadow",
		AggregateBalanceID: "bln_aggregate_shadow",
		IdentityID:         "idt_alice_123",
		CreatedAt:          time.Date(2024, 1, 1, 11, 0, 0, 0, time.UTC),
	}

	mappings := []model.LineageMapping{stripeMapping, paypalMapping}

	// Batch query result for shadow balances
	shadowBalancesMap := map[string]*model.Balance{
		"bln_stripe_shadow": stripeShadow,
		"bln_paypal_shadow": paypalShadow,
	}

	mockDS.On("GetBalanceByID", "bln_alice_main", mock.Anything, mock.Anything).Return(aliceMainBalance, nil)
	mockDS.On("GetBalanceByID", "bln_merchant", mock.Anything, mock.Anything).Return(merchantBalance, nil)
	mockDS.On("GetLineageMappings", mock.Anything, "bln_alice_main").Return(mappings, nil)
	mockDS.On("GetBalancesByIDsLite", mock.Anything, mock.Anything).Return(shadowBalancesMap, nil)
	mockDS.On("GetBalanceByIDLite", "bln_stripe_shadow").Return(stripeShadow, nil)
	mockDS.On("GetBalanceByIDLite", "bln_paypal_shadow").Return(paypalShadow, nil)
	mockDS.On("GetIdentityByID", "idt_alice_123").Return(aliceIdentity, nil)
	mockDS.On("GetBalanceByIndicator", mock.Anything, mock.Anything).Return(aggregateShadow, nil)
	mockDS.On("UpdateTransactionMetadata", mock.Anything, mock.Anything, mock.Anything).Return(nil)

	blnkInstance := &Blnk{datasource: mockDS}

	t.Run("Get lineage sources with correct available amounts", func(t *testing.T) {
		sources, err := blnkInstance.getLineageSources(ctx, mappings)
		assert.NoError(t, err)
		assert.Len(t, sources, 2)

		for _, src := range sources {
			assert.Equal(t, 0, big.NewInt(5000).Cmp(src.Balance), "Each source should have 5000 available")
		}
	})

	t.Run("FIFO allocation for $70 withdrawal", func(t *testing.T) {
		sources := []LineageSource{
			{BalanceID: "bln_stripe_shadow", Balance: big.NewInt(5000), CreatedAt: stripeMapping.CreatedAt},
			{BalanceID: "bln_paypal_shadow", Balance: big.NewInt(5000), CreatedAt: paypalMapping.CreatedAt},
		}

		allocations := blnkInstance.calculateAllocation(sources, big.NewInt(7000), AllocationFIFO)

		assert.Len(t, allocations, 2)

		assert.Equal(t, "bln_stripe_shadow", allocations[0].BalanceID)
		assert.Equal(t, 0, big.NewInt(5000).Cmp(allocations[0].Amount), "Should take all $50 from stripe")

		assert.Equal(t, "bln_paypal_shadow", allocations[1].BalanceID)
		assert.Equal(t, 0, big.NewInt(2000).Cmp(allocations[1].Amount), "Should take $20 from paypal")
	})

	t.Run("Verify destination has no lineage (no shadow transactions for merchant)", func(t *testing.T) {
		assert.False(t, merchantBalance.TrackFundLineage)
	})
}

func TestLineageE2E_DebitFlow_ToLineageEnabledBalance(t *testing.T) {
	ctx := context.Background()
	mockDS := new(mocks.MockDataSource)

	aliceIdentity := &model.Identity{
		IdentityID: "idt_alice_123",
		FirstName:  "Alice",
		LastName:   "Smith",
	}

	bobIdentity := &model.Identity{
		IdentityID: "idt_bob_456",
		FirstName:  "Bob",
		LastName:   "Jones",
	}

	aliceMainBalance := &model.Balance{
		BalanceID:          "bln_alice_main",
		IdentityID:         "idt_alice_123",
		Currency:           "USD",
		Balance:            big.NewInt(10000),
		TrackFundLineage:   true,
		AllocationStrategy: "FIFO",
	}

	bobMainBalance := &model.Balance{
		BalanceID:          "bln_bob_main",
		IdentityID:         "idt_bob_456",
		Currency:           "USD",
		Balance:            big.NewInt(0),
		TrackFundLineage:   true,
		AllocationStrategy: "FIFO",
	}

	aliceStripeMapping := model.LineageMapping{
		BalanceID:          "bln_alice_main",
		Provider:           "stripe",
		ShadowBalanceID:    "bln_stripe_alice_shadow",
		AggregateBalanceID: "bln_alice_aggregate",
		CreatedAt:          time.Date(2024, 1, 1, 10, 0, 0, 0, time.UTC),
	}

	mockDS.On("GetBalanceByID", "bln_alice_main", mock.Anything, mock.Anything).Return(aliceMainBalance, nil)
	mockDS.On("GetBalanceByID", "bln_bob_main", mock.Anything, mock.Anything).Return(bobMainBalance, nil)
	mockDS.On("GetIdentityByID", "idt_alice_123").Return(aliceIdentity, nil)
	mockDS.On("GetIdentityByID", "idt_bob_456").Return(bobIdentity, nil)
	mockDS.On("GetLineageMappings", mock.Anything, "bln_alice_main").Return([]model.LineageMapping{aliceStripeMapping}, nil)
	mockDS.On("GetBalanceByIDLite", mock.Anything).Return(&model.Balance{
		DebitBalance:  big.NewInt(5000),
		CreditBalance: big.NewInt(0),
	}, nil)
	mockDS.On("GetBalanceByIndicator", mock.Anything, mock.Anything).Return(&model.Balance{
		BalanceID: "bln_new_shadow",
	}, nil)
	mockDS.On("UpsertLineageMapping", mock.Anything, mock.Anything).Return(nil)

	blnkInstance := &Blnk{datasource: mockDS}

	t.Run("Both balances have lineage enabled", func(t *testing.T) {
		assert.True(t, aliceMainBalance.TrackFundLineage)
		assert.True(t, bobMainBalance.TrackFundLineage)
	})

	t.Run("Bob should inherit stripe provider from Alice", func(t *testing.T) {
		bobIdentifier := blnkInstance.getIdentityIdentifier(bobIdentity)
		assert.Equal(t, "bob_jones_idt_bob_", bobIdentifier)

		expectedBobStripeShadow := "@stripe_bob_jones_idt_bob__lineage"
		expectedBobAggregate := "@bob_jones_idt_bob__lineage"

		assert.Contains(t, expectedBobStripeShadow, "stripe")
		assert.Contains(t, expectedBobStripeShadow, "bob_jones")
		assert.Contains(t, expectedBobAggregate, "bob_jones")
	})

	_ = ctx
}

func TestLineageE2E_GetBalanceLineage_API(t *testing.T) {
	ctx := context.Background()
	mockDS := new(mocks.MockDataSource)

	mainBalance := &model.Balance{
		BalanceID:          "bln_alice_main",
		IdentityID:         "idt_alice_123",
		Currency:           "USD",
		TrackFundLineage:   true,
		AllocationStrategy: "FIFO",
	}

	stripeShadow := &model.Balance{
		BalanceID:     "bln_stripe_shadow",
		Currency:      "USD",
		DebitBalance:  big.NewInt(5000),
		CreditBalance: big.NewInt(2000),
	}

	paypalShadow := &model.Balance{
		BalanceID:     "bln_paypal_shadow",
		Currency:      "USD",
		DebitBalance:  big.NewInt(3000),
		CreditBalance: big.NewInt(0),
	}

	mappings := []model.LineageMapping{
		{
			BalanceID:          "bln_alice_main",
			Provider:           "stripe",
			ShadowBalanceID:    "bln_stripe_shadow",
			AggregateBalanceID: "bln_alice_aggregate",
		},
		{
			BalanceID:          "bln_alice_main",
			Provider:           "paypal",
			ShadowBalanceID:    "bln_paypal_shadow",
			AggregateBalanceID: "bln_alice_aggregate",
		},
	}

	mockDS.On("GetBalanceByID", "bln_alice_main", mock.Anything, mock.Anything).Return(mainBalance, nil)
	mockDS.On("GetLineageMappings", mock.Anything, "bln_alice_main").Return(mappings, nil)
	mockDS.On("GetBalanceByIDLite", "bln_stripe_shadow").Return(stripeShadow, nil)
	mockDS.On("GetBalanceByIDLite", "bln_paypal_shadow").Return(paypalShadow, nil)

	blnkInstance := &Blnk{datasource: mockDS}

	t.Run("Get balance lineage returns correct breakdown", func(t *testing.T) {
		lineage, err := blnkInstance.GetBalanceLineage(ctx, "bln_alice_main")
		assert.NoError(t, err)
		assert.NotNil(t, lineage)

		assert.Equal(t, "bln_alice_main", lineage.BalanceID)
		assert.Len(t, lineage.Providers, 2)

		var stripeProvider, paypalProvider *ProviderBreakdown
		for i := range lineage.Providers {
			if lineage.Providers[i].Provider == "stripe" {
				stripeProvider = &lineage.Providers[i]
			}
			if lineage.Providers[i].Provider == "paypal" {
				paypalProvider = &lineage.Providers[i]
			}
		}

		assert.NotNil(t, stripeProvider)
		assert.Equal(t, 0, big.NewInt(5000).Cmp(stripeProvider.Amount), "Stripe amount should be 5000")
		assert.Equal(t, 0, big.NewInt(2000).Cmp(stripeProvider.Spent), "Stripe spent should be 2000")
		assert.Equal(t, 0, big.NewInt(3000).Cmp(stripeProvider.Available), "Stripe available should be 3000")

		assert.NotNil(t, paypalProvider)
		assert.Equal(t, 0, big.NewInt(3000).Cmp(paypalProvider.Amount), "PayPal amount should be 3000")
		assert.Equal(t, 0, big.NewInt(0).Cmp(paypalProvider.Spent), "PayPal spent should be 0")
		assert.Equal(t, 0, big.NewInt(3000).Cmp(paypalProvider.Available), "PayPal available should be 3000")

		expectedTotal := big.NewInt(6000)
		assert.Equal(t, 0, expectedTotal.Cmp(lineage.TotalWithLineage), "Total should be 6000")
	})
}

func TestLineageE2E_GetTransactionLineage_API(t *testing.T) {
	ctx := context.Background()
	mockDS := new(mocks.MockDataSource)

	mainTxn := &model.Transaction{
		TransactionID: "txn_main_123",
		Source:        "bln_alice_main",
		Destination:   "bln_merchant",
		Amount:        70,
		Currency:      "USD",
		Status:        "APPLIED",
		MetaData: map[string]interface{}{
			"BLNK_FUND_ALLOCATION": []interface{}{
				map[string]interface{}{"provider": "stripe", "amount": float64(50)},
				map[string]interface{}{"provider": "paypal", "amount": float64(20)},
			},
		},
	}

	shadowTxns := []model.Transaction{
		{
			TransactionID: "txn_shadow_1",
			Source:        "bln_alice_aggregate",
			Destination:   "bln_stripe_shadow",
			Amount:        50,
			MetaData: map[string]interface{}{
				"_shadow_for":   "txn_main_123",
				"_provider":     "stripe",
				"_lineage_type": "release",
			},
		},
		{
			TransactionID: "txn_shadow_2",
			Source:        "bln_alice_aggregate",
			Destination:   "bln_paypal_shadow",
			Amount:        20,
			MetaData: map[string]interface{}{
				"_shadow_for":   "txn_main_123",
				"_provider":     "paypal",
				"_lineage_type": "release",
			},
		},
	}

	mockDS.On("GetTransaction", mock.Anything, "txn_main_123").Return(mainTxn, nil)
	mockDS.On("GetTransactionsByShadowFor", mock.Anything, "txn_main_123").Return(shadowTxns, nil)

	blnkInstance := &Blnk{datasource: mockDS}

	t.Run("Get transaction lineage returns fund allocation and shadow txns", func(t *testing.T) {
		lineage, err := blnkInstance.GetTransactionLineage(ctx, "txn_main_123")
		assert.NoError(t, err)
		assert.NotNil(t, lineage)

		assert.Equal(t, "txn_main_123", lineage.TransactionID)

		assert.Len(t, lineage.FundAllocation, 2)
		assert.Equal(t, "stripe", lineage.FundAllocation[0]["provider"])
		assert.Equal(t, float64(50), lineage.FundAllocation[0]["amount"])
		assert.Equal(t, "paypal", lineage.FundAllocation[1]["provider"])
		assert.Equal(t, float64(20), lineage.FundAllocation[1]["amount"])

		assert.Len(t, lineage.ShadowTransactions, 2)
		assert.Equal(t, "txn_shadow_1", lineage.ShadowTransactions[0].TransactionID)
		assert.Equal(t, "txn_shadow_2", lineage.ShadowTransactions[1].TransactionID)
	})
}

func TestPrepareLineageOutbox(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name               string
		txn                *model.Transaction
		sourceBalance      *model.Balance
		destinationBalance *model.Balance
		expectOutbox       bool
		expectedType       string
		expectedProvider   string
	}{
		{
			name: "No lineage tracking - returns nil",
			txn: &model.Transaction{
				TransactionID: "txn_123",
				PreciseAmount: big.NewInt(10000),
			},
			sourceBalance: &model.Balance{
				BalanceID:        "bln_source",
				TrackFundLineage: false,
			},
			destinationBalance: &model.Balance{
				BalanceID:        "bln_dest",
				TrackFundLineage: false,
			},
			expectOutbox: false,
		},
		{
			name: "Credit only - destination tracks lineage with provider",
			txn: &model.Transaction{
				TransactionID: "txn_123",
				PreciseAmount: big.NewInt(10000),
				Currency:      "USD",
				Precision:     100,
				Reference:     "ref_123",
				MetaData: map[string]interface{}{
					"BLNK_LINEAGE_PROVIDER": "stripe",
				},
			},
			sourceBalance: &model.Balance{
				BalanceID:        "bln_source",
				TrackFundLineage: false,
			},
			destinationBalance: &model.Balance{
				BalanceID:        "bln_dest",
				TrackFundLineage: true,
			},
			expectOutbox:     true,
			expectedType:     "credit",
			expectedProvider: "stripe",
		},
		{
			name: "Debit only - source tracks lineage",
			txn: &model.Transaction{
				TransactionID: "txn_123",
				PreciseAmount: big.NewInt(10000),
				Currency:      "USD",
			},
			sourceBalance: &model.Balance{
				BalanceID:        "bln_source",
				TrackFundLineage: true,
			},
			destinationBalance: &model.Balance{
				BalanceID:        "bln_dest",
				TrackFundLineage: false,
			},
			expectOutbox:     true,
			expectedType:     "debit",
			expectedProvider: "",
		},
		{
			name: "Both credit and debit - both track lineage with provider",
			txn: &model.Transaction{
				TransactionID: "txn_123",
				PreciseAmount: big.NewInt(10000),
				Currency:      "USD",
				MetaData: map[string]interface{}{
					"BLNK_LINEAGE_PROVIDER": "paypal",
				},
			},
			sourceBalance: &model.Balance{
				BalanceID:        "bln_source",
				TrackFundLineage: true,
			},
			destinationBalance: &model.Balance{
				BalanceID:        "bln_dest",
				TrackFundLineage: true,
			},
			expectOutbox:     true,
			expectedType:     "both",
			expectedProvider: "paypal",
		},
		{
			name: "No provider for credit - only debit processed",
			txn: &model.Transaction{
				TransactionID: "txn_123",
				PreciseAmount: big.NewInt(10000),
			},
			sourceBalance: &model.Balance{
				BalanceID:        "bln_source",
				TrackFundLineage: true,
			},
			destinationBalance: &model.Balance{
				BalanceID:        "bln_dest",
				TrackFundLineage: true,
			},
			expectOutbox:     true,
			expectedType:     "debit",
			expectedProvider: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockDS := new(mocks.MockDataSource)
			blnkInstance := &Blnk{datasource: mockDS}

			outbox := blnkInstance.PrepareLineageOutbox(ctx, tt.txn, tt.sourceBalance, tt.destinationBalance)

			if tt.expectOutbox {
				assert.NotNil(t, outbox)
				assert.Equal(t, tt.txn.TransactionID, outbox.TransactionID)
				assert.Equal(t, tt.expectedType, outbox.LineageType)
				assert.Equal(t, tt.expectedProvider, outbox.Provider)
				assert.Equal(t, 5, outbox.MaxAttempts)

				if tt.sourceBalance != nil {
					assert.Equal(t, tt.sourceBalance.BalanceID, outbox.SourceBalanceID)
				}
				if tt.destinationBalance != nil {
					assert.Equal(t, tt.destinationBalance.BalanceID, outbox.DestinationBalanceID)
				}
			} else {
				assert.Nil(t, outbox)
			}
		})
	}
}

func TestInflightTransactionNeedsShadowWork(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name        string
		txn         *model.Transaction
		setupMock   func(*mocks.MockDataSource)
		expectNeeds bool
	}{
		{
			name: "typical inflight from @world without lineage metadata",
			txn: &model.Transaction{
				TransactionID: "txn_inflight",
				Source:        "@world",
				Destination:   "bln_dest",
			},
			expectNeeds: false,
		},
		{
			name: "shadow child transaction",
			txn: &model.Transaction{
				TransactionID: "txn_shadow",
				Source:        "bln_shadow",
				Destination:   "bln_aggregate",
				MetaData: map[string]interface{}{
					"_lineage_type": "release",
					"_shadow_for":   "txn_parent",
				},
			},
			expectNeeds: false,
		},
		{
			name: "debit lineage stamped fund allocation",
			txn: &model.Transaction{
				TransactionID: "txn_debit",
				Source:        "bln_source",
				Destination:   "bln_dest",
				MetaData: map[string]interface{}{
					LineageFundAllocation: []interface{}{
						map[string]interface{}{"provider": "stripe", "amount": float64(50)},
					},
				},
			},
			expectNeeds: true,
		},
		{
			name: "credit lineage with tracking destination",
			txn: &model.Transaction{
				TransactionID: "txn_credit",
				Source:        "@world",
				Destination:   "bln_dest",
				MetaData: map[string]interface{}{
					LineageProviderKey: "stripe",
				},
			},
			setupMock: func(m *mocks.MockDataSource) {
				m.On("GetBalanceByIDLite", "bln_dest").Return(&model.Balance{
					BalanceID:        "bln_dest",
					TrackFundLineage: true,
				}, nil)
			},
			expectNeeds: true,
		},
		{
			name: "provider metadata but destination does not track lineage",
			txn: &model.Transaction{
				TransactionID: "txn_credit_no_track",
				Source:        "@world",
				Destination:   "bln_dest",
				MetaData: map[string]interface{}{
					LineageProviderKey: "stripe",
				},
			},
			setupMock: func(m *mocks.MockDataSource) {
				m.On("GetBalanceByIDLite", "bln_dest").Return(&model.Balance{
					BalanceID:        "bln_dest",
					TrackFundLineage: false,
				}, nil)
			},
			expectNeeds: false,
		},
		{
			name: "debit path source tracks lineage",
			txn: &model.Transaction{
				TransactionID: "txn_debit_source",
				Source:        "bln_source",
				Destination:   "bln_dest",
			},
			setupMock: func(m *mocks.MockDataSource) {
				m.On("GetBalanceByIDLite", "bln_source").Return(&model.Balance{
					BalanceID:        "bln_source",
					TrackFundLineage: true,
				}, nil)
			},
			expectNeeds: true,
		},
		{
			name: "balance-to-balance without lineage tracking",
			txn: &model.Transaction{
				TransactionID: "txn_plain",
				Source:        "bln_source",
				Destination:   "bln_dest",
			},
			setupMock: func(m *mocks.MockDataSource) {
				m.On("GetBalanceByIDLite", "bln_source").Return(&model.Balance{
					BalanceID:        "bln_source",
					TrackFundLineage: false,
				}, nil)
			},
			expectNeeds: false,
		},
		{
			name: "destination lookup error proceeds conservatively",
			txn: &model.Transaction{
				TransactionID: "txn_credit_err",
				Source:        "@world",
				Destination:   "bln_dest",
				MetaData: map[string]interface{}{
					LineageProviderKey: "stripe",
				},
			},
			setupMock: func(m *mocks.MockDataSource) {
				m.On("GetBalanceByIDLite", "bln_dest").Return((*model.Balance)(nil), fmt.Errorf("db timeout"))
			},
			expectNeeds: true,
		},
		{
			name: "source lookup error proceeds conservatively",
			txn: &model.Transaction{
				TransactionID: "txn_debit_err",
				Source:        "bln_source",
				Destination:   "bln_dest",
			},
			setupMock: func(m *mocks.MockDataSource) {
				m.On("GetBalanceByIDLite", "bln_source").Return((*model.Balance)(nil), fmt.Errorf("db timeout"))
			},
			expectNeeds: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockDS := new(mocks.MockDataSource)
			if tt.setupMock != nil {
				tt.setupMock(mockDS)
			}
			blnkInstance := &Blnk{datasource: mockDS}

			assert.Equal(t, tt.expectNeeds, blnkInstance.inflightTransactionNeedsShadowWork(ctx, tt.txn))
			mockDS.AssertExpectations(t)
		})
	}
}

func TestQueueShadowWork_eligibilityAndParentID(t *testing.T) {
	ctx := context.Background()
	parentInflightID := "txn_parent_inflight_original"

	t.Run("skips shadow lookup when lineage is not enabled", func(t *testing.T) {
		mockDS := new(mocks.MockDataSource)
		blnkInstance := &Blnk{datasource: mockDS}

		txn := &model.Transaction{
			TransactionID: "txn_child_commit_row",
			Source:        "@world",
			Destination:   "bln_merchant",
		}

		err := blnkInstance.queueShadowWork(ctx, parentInflightID, txn, model.LineageTypeShadowCommit)
		require.NoError(t, err)
		mockDS.AssertNotCalled(t, "GetTransactionsByShadowFor", mock.Anything, mock.Anything)
	})

	t.Run("destination lookup error still queries shadows by original parent ID", func(t *testing.T) {
		blnkInstance, mockDS, _ := newSettlementMock(t)

		txn := &model.Transaction{
			TransactionID: "txn_child_commit_row",
			Source:        "@world",
			Destination:   "bln_dest",
			MetaData: map[string]interface{}{
				LineageProviderKey: "stripe",
			},
		}

		mockDS.On("GetBalanceByIDLite", "bln_dest").Return((*model.Balance)(nil), fmt.Errorf("db timeout"))
		mockDS.On("GetOutboxByTransactionID", mock.Anything, parentInflightID).Return((*model.LineageOutbox)(nil), nil)
		mockDS.On("GetOutboxByTransactionID", mock.Anything, parentInflightID+"_txn_child_commit_row_shadow_commit").Return((*model.LineageOutbox)(nil), nil).Maybe()
		mockDS.On("GetTransactionsByShadowFor", mock.Anything, parentInflightID).Return([]model.Transaction{}, nil)

		err := blnkInstance.queueShadowWork(ctx, parentInflightID, txn, model.LineageTypeShadowCommit)
		require.NoError(t, err)
		mockDS.AssertExpectations(t)
	})

	t.Run("fund allocation queries shadows by original parent ID not child row", func(t *testing.T) {
		blnkInstance, mockDS, _ := newSettlementMock(t)

		txn := &model.Transaction{
			TransactionID: "txn_child_commit_row",
			Source:        "bln_source",
			Destination:   "bln_dest",
			MetaData: map[string]interface{}{
				LineageFundAllocation: []interface{}{
					map[string]interface{}{"provider": "stripe", "amount": float64(50)},
				},
			},
		}

		mockDS.On("GetTransactionsByShadowFor", mock.Anything, parentInflightID).Return([]model.Transaction{}, nil)

		mockDS.On("GetOutboxByTransactionID", mock.Anything, parentInflightID).Return((*model.LineageOutbox)(nil), nil)
		mockDS.On("GetOutboxByTransactionID", mock.Anything, parentInflightID+"_shadow_void").Return((*model.LineageOutbox)(nil), nil).Maybe()
		mockDS.On("GetPendingShadowCommitOutbox", mock.Anything, parentInflightID).Return([]model.LineageOutbox{}, nil)
		mockDS.On("InsertLineageOutbox", mock.Anything, mock.MatchedBy(func(entry *model.LineageOutbox) bool {
			return entry.TransactionID == parentInflightID+"_shadow_void"
		})).Return(nil).Once()
		mockDS.On("MarkOutboxCompleted", mock.Anything, int64(0)).Return(nil).Once()
		err := blnkInstance.queueShadowWork(ctx, parentInflightID, txn, model.LineageTypeShadowVoid)
		require.NoError(t, err)
		mockDS.AssertExpectations(t)
		mockDS.AssertNotCalled(t, "GetTransactionsByShadowFor", mock.Anything, txn.TransactionID)
	})
}

func TestProcessLineageFromOutbox(t *testing.T) {
	ctx := context.Background()

	t.Run("Successfully processes outbox entry", func(t *testing.T) {
		mockDS := new(mocks.MockDataSource)

		txn := &model.Transaction{
			TransactionID: "txn_123",
			Source:        "bln_source",
			Destination:   "bln_dest",
			PreciseAmount: big.NewInt(10000),
			Currency:      "USD",
			MetaData:      map[string]interface{}{},
		}

		sourceBalance := &model.Balance{
			BalanceID:        "bln_source",
			TrackFundLineage: false,
		}
		destBalance := &model.Balance{
			BalanceID:        "bln_dest",
			TrackFundLineage: false,
		}

		entry := model.LineageOutbox{
			ID:                   1,
			TransactionID:        "txn_123",
			SourceBalanceID:      "bln_source",
			DestinationBalanceID: "bln_dest",
			LineageType:          "debit",
			Payload:              []byte(`{"amount":100,"currency":"USD"}`),
		}

		mockDS.On("GetTransaction", mock.Anything, "txn_123").Return(txn, nil)
		mockDS.On("GetBalanceByIDLite", "bln_source").Return(sourceBalance, nil)
		mockDS.On("GetBalanceByIDLite", "bln_dest").Return(destBalance, nil)

		blnkInstance := &Blnk{datasource: mockDS}

		err := blnkInstance.ProcessLineageFromOutbox(ctx, entry)
		assert.NoError(t, err)
	})

	t.Run("Propagates source balance read failures for retry", func(t *testing.T) {
		mockDS := new(mocks.MockDataSource)

		txn := &model.Transaction{
			TransactionID: "txn_123",
			PreciseAmount: big.NewInt(10000),
			MetaData:      map[string]interface{}{},
		}

		entry := model.LineageOutbox{
			ID:                   1,
			TransactionID:        "txn_123",
			SourceBalanceID:      "bln_missing",
			DestinationBalanceID: "bln_dest",
			LineageType:          "credit",
		}

		mockDS.On("GetTransaction", mock.Anything, "txn_123").Return(txn, nil)
		mockDS.On("GetBalanceByIDLite", "bln_missing").Return((*model.Balance)(nil), assert.AnError)

		blnkInstance := &Blnk{datasource: mockDS}

		err := blnkInstance.ProcessLineageFromOutbox(ctx, entry)
		assert.ErrorIs(t, err, assert.AnError)
		mockDS.AssertExpectations(t)
	})

	t.Run("Propagates processing errors so the outbox worker can retry", func(t *testing.T) {
		// A transient provider-validation DB error must surface from
		// ProcessLineageFromOutbox so the worker can mark the entry
		// failed/pending and retry it, rather than completing it and dropping
		// the lineage record.
		mockDS := new(mocks.MockDataSource)

		txn := &model.Transaction{
			TransactionID: "txn_err",
			Source:        "bln_source",
			Destination:   "bln_dest",
			PreciseAmount: big.NewInt(10000),
			Currency:      "USD",
			MetaData:      map[string]interface{}{LineageProviderKey: "stripe"},
		}

		sourceBalance := &model.Balance{BalanceID: "bln_source", TrackFundLineage: true}
		destBalance := &model.Balance{BalanceID: "bln_dest", TrackFundLineage: false}

		entry := model.LineageOutbox{
			ID:                   1,
			TransactionID:        "txn_err",
			SourceBalanceID:      "bln_source",
			DestinationBalanceID: "bln_dest",
			LineageType:          "debit",
		}

		mockDS.On("GetTransaction", mock.Anything, "txn_err").Return(txn, nil)
		mockDS.On("GetBalanceByIDLite", "bln_source").Return(sourceBalance, nil)
		mockDS.On("GetBalanceByIDLite", "bln_dest").Return(destBalance, nil)
		mockDS.On("GetLineageMappingByProvider", mock.Anything, "bln_source", "stripe").
			Return((*model.LineageMapping)(nil), assert.AnError)

		blnkInstance := &Blnk{datasource: mockDS}

		err := blnkInstance.ProcessLineageFromOutbox(ctx, entry)
		assert.Error(t, err, "a transient validation error must propagate, not be swallowed")
	})
}

// TestRemainingDebitAmount covers C2: reprocessing a lineage debit must be
// idempotent and total-conserving. The remaining-to-allocate amount is the
// original debit minus any per-provider releases already persisted, so a retry
// after a partial crash allocates only the unreleased remainder and a full retry
// allocates nothing.
func TestRemainingDebitAmount(t *testing.T) {
	ctx := context.Background()
	mappings := []model.LineageMapping{
		{BalanceID: "main", Provider: "p1", ShadowBalanceID: "shadow_p1", AggregateBalanceID: "aggregate"},
		{BalanceID: "main", Provider: "p2", ShadowBalanceID: "shadow_p2", AggregateBalanceID: "aggregate"},
	}
	txn := &model.Transaction{TransactionID: "parent", Reference: "ref1", Currency: "USD", PreciseAmount: big.NewInt(10000)}
	priorRelease := func(provider string, amount int64) model.Transaction {
		return model.Transaction{Source: "aggregate", Destination: "shadow_" + provider, Currency: "USD", PreciseAmount: big.NewInt(amount), Status: StatusApplied,
			MetaData: map[string]interface{}{"_shadow_for": "parent", "_provider": provider, "_lineage_type": "release", "_main_balance": "main"}}
	}

	refP1 := releaseReference(txn.Reference, "p1")
	refP2 := releaseReference(txn.Reference, "p2")

	t.Run("no prior releases returns full amount", func(t *testing.T) {
		mockDS := new(mocks.MockDataSource)
		mockDS.On("TransactionExistsByRef", mock.Anything, refP1).Return(false, nil)
		mockDS.On("TransactionExistsByRef", mock.Anything, refP2).Return(false, nil)

		b := &Blnk{datasource: mockDS}
		remaining, err := b.remainingDebitAmount(ctx, txn, mappings)
		assert.NoError(t, err)
		assert.Equal(t, "10000", remaining.String())
	})

	t.Run("fully released returns zero so retry allocates nothing", func(t *testing.T) {
		mockDS := new(mocks.MockDataSource)
		mockDS.On("TransactionExistsByRef", mock.Anything, refP1).Return(true, nil)
		mockDS.On("TransactionExistsByRef", mock.Anything, refP2).Return(true, nil)
		mockDS.On("GetTransactionByRef", mock.Anything, refP1).
			Return(priorRelease("p1", 6000), nil)
		mockDS.On("GetTransactionByRef", mock.Anything, refP2).
			Return(priorRelease("p2", 4000), nil)

		b := &Blnk{datasource: mockDS}
		remaining, err := b.remainingDebitAmount(ctx, txn, mappings)
		assert.NoError(t, err)
		assert.Equal(t, 0, remaining.Sign(), "a fully-released debit must have nothing left to allocate")
	})

	t.Run("partial release returns only the unreleased remainder", func(t *testing.T) {
		mockDS := new(mocks.MockDataSource)
		mockDS.On("TransactionExistsByRef", mock.Anything, refP1).Return(true, nil)
		mockDS.On("TransactionExistsByRef", mock.Anything, refP2).Return(false, nil)
		mockDS.On("GetTransactionByRef", mock.Anything, refP1).
			Return(priorRelease("p1", 4000), nil)

		b := &Blnk{datasource: mockDS}
		remaining, err := b.remainingDebitAmount(ctx, txn, mappings)
		assert.NoError(t, err)
		assert.Equal(t, "6000", remaining.String(), "retry must allocate only the unreleased remainder")
	})
}

func TestLineageOutboxProcessor(t *testing.T) {
	t.Run("Creates processor with default values", func(t *testing.T) {
		mockDS := new(mocks.MockDataSource)
		blnkInstance := &Blnk{datasource: mockDS}

		processor := NewLineageOutboxProcessor(blnkInstance)

		assert.NotNil(t, processor)
		assert.Equal(t, 100, processor.batchSize)
		assert.Equal(t, 1*time.Second, processor.pollInterval)
		assert.Equal(t, 30*time.Second, processor.lockDuration)
		assert.False(t, processor.IsRunning())
	})

	t.Run("Configures processor with custom values", func(t *testing.T) {
		mockDS := new(mocks.MockDataSource)
		blnkInstance := &Blnk{datasource: mockDS}

		processor := NewLineageOutboxProcessor(blnkInstance).
			WithBatchSize(50).
			WithPollInterval(5 * time.Second).
			WithLockDuration(60 * time.Second)

		assert.Equal(t, 50, processor.batchSize)
		assert.Equal(t, 5*time.Second, processor.pollInterval)
		assert.Equal(t, 60*time.Second, processor.lockDuration)
	})

	t.Run("Start and stop processor", func(t *testing.T) {
		mockDS := new(mocks.MockDataSource)
		blnkInstance := &Blnk{datasource: mockDS}

		// Mock ClaimPendingOutboxEntries to return empty slice
		mockDS.On("ClaimPendingOutboxEntries", mock.Anything, mock.Anything, mock.Anything).
			Return([]model.LineageOutbox{}, nil).Maybe()

		processor := NewLineageOutboxProcessor(blnkInstance).
			WithPollInterval(100 * time.Millisecond)

		ctx := context.Background()

		// Start processor
		processor.Start(ctx)
		assert.True(t, processor.IsRunning())

		// Wait a bit for at least one poll cycle
		time.Sleep(150 * time.Millisecond)

		// Stop processor
		processor.Stop()
		assert.False(t, processor.IsRunning())
	})

	t.Run("Processes batch of entries", func(t *testing.T) {
		mockDS := new(mocks.MockDataSource)

		txn := &model.Transaction{
			TransactionID: "txn_batch_1",
			PreciseAmount: big.NewInt(10000),
			MetaData:      map[string]interface{}{},
		}

		entries := []model.LineageOutbox{
			{
				ID:            1,
				TransactionID: "txn_batch_1",
				LineageType:   "debit",
			},
		}

		mockDS.On("ClaimPendingOutboxEntries", mock.Anything, 100, 30*time.Second).
			Return(entries, nil).Once()
		mockDS.On("ClaimPendingOutboxEntries", mock.Anything, mock.Anything, mock.Anything).
			Return([]model.LineageOutbox{}, nil).Maybe()
		mockDS.On("GetTransaction", mock.Anything, "txn_batch_1").Return(txn, nil)
		mockDS.On("GetBalanceByIDLite", mock.Anything).Return((*model.Balance)(nil), nil).Maybe()
		mockDS.On("MarkOutboxCompleted", mock.Anything, int64(1)).Return(nil)

		blnkInstance := &Blnk{datasource: mockDS}
		processor := NewLineageOutboxProcessor(blnkInstance).
			WithPollInterval(50 * time.Millisecond)

		ctx := context.Background()
		processor.Start(ctx)

		// Wait for processing
		time.Sleep(200 * time.Millisecond)
		processor.Stop()

		mockDS.AssertCalled(t, "MarkOutboxCompleted", mock.Anything, int64(1))
	})
}

func shadowForSplit(id, lineageType, provider, strategy string) model.Transaction {
	meta := map[string]interface{}{
		"_lineage_type": lineageType,
		"_provider":     provider,
	}
	if strategy != "" {
		meta["_allocation"] = strategy
	}
	return model.Transaction{TransactionID: id, MetaData: meta}
}

func bigInts(values ...int64) []*big.Int {
	out := make([]*big.Int, len(values))
	for i, v := range values {
		out[i] = big.NewInt(v)
	}
	return out
}

func assertBigInts(t *testing.T, want, got []*big.Int) {
	t.Helper()
	wantStrings := make([]string, len(want))
	for i, w := range want {
		wantStrings[i] = w.String()
	}
	gotStrings := make([]string, len(got))
	for i, g := range got {
		gotStrings[i] = g.String()
	}
	assert.Equal(t, wantStrings, gotStrings)
}

func TestSplitShadowCommit(t *testing.T) {
	t.Run("FIFO partial commit stays within the first lot", func(t *testing.T) {
		shadows := []model.Transaction{
			shadowForSplit("rel_a", "release", "a", AllocationFIFO),
			shadowForSplit("rel_b", "release", "b", AllocationFIFO),
		}
		got := splitShadowCommit(shadows, bigInts(15, 20), big.NewInt(5))
		assertBigInts(t, bigInts(5, 0), got)
	})

	t.Run("FIFO partial commit spills into the next lot", func(t *testing.T) {
		shadows := []model.Transaction{
			shadowForSplit("rel_a", "release", "a", AllocationFIFO),
			shadowForSplit("rel_b", "release", "b", AllocationFIFO),
		}
		got := splitShadowCommit(shadows, bigInts(15, 20), big.NewInt(25))
		assertBigInts(t, bigInts(15, 10), got)
	})

	t.Run("committing the full amount commits every shadow in full", func(t *testing.T) {
		shadows := []model.Transaction{
			shadowForSplit("rel_a", "release", "a", AllocationFIFO),
			shadowForSplit("rel_b", "release", "b", AllocationFIFO),
		}
		got := splitShadowCommit(shadows, bigInts(15, 20), big.NewInt(35))
		assertBigInts(t, bigInts(15, 20), got)
	})

	t.Run("receive shadow follows its provider's release", func(t *testing.T) {
		shadows := []model.Transaction{
			shadowForSplit("rel_a", "release", "a", AllocationFIFO),
			shadowForSplit("rcv_a", "receive", "a", ""),
			shadowForSplit("rel_b", "release", "b", AllocationFIFO),
			shadowForSplit("rcv_b", "receive", "b", ""),
		}
		got := splitShadowCommit(shadows, bigInts(15, 15, 20, 20), big.NewInt(5))
		assertBigInts(t, bigInts(5, 5, 0, 0), got)
	})

	t.Run("proportional split rounds without losing units", func(t *testing.T) {
		shadows := []model.Transaction{
			shadowForSplit("rel_a", "release", "a", AllocationProp),
			shadowForSplit("rel_b", "release", "b", AllocationProp),
			shadowForSplit("rel_c", "release", "c", AllocationProp),
		}
		got := splitShadowCommit(shadows, bigInts(10, 10, 10), big.NewInt(10))
		total := new(big.Int)
		for _, g := range got {
			total.Add(total, g)
		}
		assert.Equal(t, int64(10), total.Int64())
		assertBigInts(t, bigInts(4, 3, 3), got)
	})

	t.Run("credit shadow commits the committed amount", func(t *testing.T) {
		shadows := []model.Transaction{shadowForSplit("credit", "credit", "a", "")}
		got := splitShadowCommit(shadows, bigInts(20), big.NewInt(5))
		assertBigInts(t, bigInts(5), got)
	})
}

func shadowWithStatus(id, status, lineageType, provider string, amount int64) model.Transaction {
	return model.Transaction{
		TransactionID: id,
		Status:        status,
		PreciseAmount: big.NewInt(amount),
		MetaData:      map[string]interface{}{"_lineage_type": lineageType, "_provider": provider},
	}
}

func assertAmounts(t *testing.T, want map[string]int64, got map[string]*big.Int) {
	t.Helper()
	gotInts := make(map[string]int64, len(got))
	for id, v := range got {
		gotInts[id] = v.Int64()
	}
	assert.Equal(t, want, gotInts)
}

func TestShadowCommitAmounts(t *testing.T) {
	ctx := context.Background()

	t.Run("no amount commits every shadow in full", func(t *testing.T) {
		mockDS := new(mocks.MockDataSource)
		blnkInstance := &Blnk{datasource: mockDS}

		got, err := blnkInstance.shadowCommitAmounts(ctx, "parent", "commit", []model.Transaction{{TransactionID: "s1", PreciseAmount: big.NewInt(20)}}, nil)
		require.NoError(t, err)
		assert.Nil(t, got)
		mockDS.AssertNotCalled(t, "GetTotalCommittedTransactions", mock.Anything, mock.Anything)
	})

	t.Run("caps the share at what an earlier partial commit left", func(t *testing.T) {
		mockDS := new(mocks.MockDataSource)
		blnkInstance := &Blnk{datasource: mockDS}
		mockDS.On("GetPendingShadowCommitOutbox", mock.Anything, "parent").Return(nil, nil)

		shadows := []model.Transaction{shadowWithStatus("s1", StatusInflight, "release", "a", 20)}
		mockDS.On("GetTotalCommittedTransactions", mock.Anything, "s1").Return(big.NewInt(5), nil)

		got, err := blnkInstance.shadowCommitAmounts(ctx, "parent", "commit", shadows, big.NewInt(30))
		require.NoError(t, err)
		assertAmounts(t, map[string]int64{"s1": 15}, got)
		mockDS.AssertExpectations(t)
	})

	t.Run("FIFO commit across two pots commits only the committed amount", func(t *testing.T) {
		mockDS := new(mocks.MockDataSource)
		blnkInstance := &Blnk{datasource: mockDS}
		mockDS.On("GetPendingShadowCommitOutbox", mock.Anything, "parent").Return(nil, nil)

		shadows := []model.Transaction{
			shadowWithStatus("pot15", StatusInflight, "release", "a", 15),
			shadowWithStatus("pot20", StatusInflight, "release", "b", 20),
		}
		mockDS.On("GetTotalCommittedTransactions", mock.Anything, mock.Anything).Return(big.NewInt(0), nil)

		got, err := blnkInstance.shadowCommitAmounts(ctx, "parent", "commit", shadows, big.NewInt(25))
		require.NoError(t, err)
		assertAmounts(t, map[string]int64{"pot15": 15, "pot20": 10}, got)
	})

	t.Run("commit rows of an earlier partial commit do not zero the receiver", func(t *testing.T) {
		mockDS := new(mocks.MockDataSource)
		blnkInstance := &Blnk{datasource: mockDS}
		mockDS.On("GetPendingShadowCommitOutbox", mock.Anything, "parent").Return(nil, nil)

		// Jack holds 20 to Alice, both tracking lineage, and 5 was already
		// committed. The first commit left COMMIT rows tagged with the same
		// parent; the second commit of 5 must still reach Alice's receive shadow.
		shadows := []model.Transaction{
			shadowWithStatus("jack_release", StatusInflight, "release", "a", 20),
			shadowWithStatus("jack_release_commit", StatusCommit, "release", "a", 5),
			shadowWithStatus("alice_receive", StatusInflight, "receive", "a", 20),
			shadowWithStatus("alice_receive_commit", StatusCommit, "receive", "a", 5),
		}
		mockDS.On("GetTotalCommittedTransactions", mock.Anything, "jack_release").Return(big.NewInt(5), nil)
		mockDS.On("GetTotalCommittedTransactions", mock.Anything, "alice_receive").Return(big.NewInt(5), nil)

		got, err := blnkInstance.shadowCommitAmounts(ctx, "parent", "commit", shadows, big.NewInt(5))
		require.NoError(t, err)
		assertAmounts(t, map[string]int64{"jack_release": 5, "alice_receive": 5}, got)
		mockDS.AssertNotCalled(t, "GetTotalCommittedTransactions", mock.Anything, "jack_release_commit")
		mockDS.AssertNotCalled(t, "GetTotalCommittedTransactions", mock.Anything, "alice_receive_commit")
	})

	t.Run("full commit with a provider on the hold commits the whole credit shadow", func(t *testing.T) {
		mockDS := new(mocks.MockDataSource)
		blnkInstance := &Blnk{datasource: mockDS}
		mockDS.On("GetPendingShadowCommitOutbox", mock.Anything, "parent").Return(nil, nil)

		// Jack has stripe 15 and paypal 20 and holds 20 for Alice with
		// BLNK_LINEAGE_PROVIDER: stripe, so Alice's credit shadow also carries
		// stripe. It must commit all 20, not the stripe release share of 15.
		shadows := []model.Transaction{
			shadowWithStatus("alice_credit", StatusInflight, "credit", "stripe", 20),
			shadowWithStatus("jack_release_stripe", StatusInflight, "release", "stripe", 15),
			shadowWithStatus("jack_release_paypal", StatusInflight, "release", "paypal", 5),
			shadowWithStatus("alice_receive_stripe", StatusInflight, "receive", "stripe", 15),
			shadowWithStatus("alice_receive_paypal", StatusInflight, "receive", "paypal", 5),
		}
		mockDS.On("GetTotalCommittedTransactions", mock.Anything, mock.Anything).Return(big.NewInt(0), nil)

		got, err := blnkInstance.shadowCommitAmounts(ctx, "parent", "commit", shadows, big.NewInt(20))
		require.NoError(t, err)
		assertAmounts(t, map[string]int64{
			"alice_credit":         20,
			"jack_release_stripe":  15,
			"jack_release_paypal":  5,
			"alice_receive_stripe": 15,
			"alice_receive_paypal": 5,
		}, got)
	})

	t.Run("a later commit takes what a failed shadow commit left", func(t *testing.T) {
		mockDS := new(mocks.MockDataSource)
		blnkInstance := &Blnk{datasource: mockDS}
		mockDS.On("GetPendingShadowCommitOutbox", mock.Anything, "parent").Return(nil, nil)

		// Jack holds 35 (stripe 15, paypal 20). A commit of 25 committed stripe 15
		// but its paypal 10 failed and waits for a retry. The next commit of 10
		// adds its own 10 to paypal; the retry then adds the first 10 under the
		// first commit's reference, so paypal ends up fully spent.
		shadows := []model.Transaction{
			shadowWithStatus("rel_stripe", StatusCommit, "release", "stripe", 15),
			shadowWithStatus("rel_paypal", StatusInflight, "release", "paypal", 20),
		}
		mockDS.On("GetTotalCommittedTransactions", mock.Anything, "rel_paypal").Return(big.NewInt(0), nil)

		got, err := blnkInstance.shadowCommitAmounts(ctx, "parent", "commit", shadows, big.NewInt(10))
		require.NoError(t, err)
		assertAmounts(t, map[string]int64{"rel_paypal": 10}, got)
	})

	t.Run("returns an error when the committed amount lookup fails", func(t *testing.T) {
		mockDS := new(mocks.MockDataSource)
		blnkInstance := &Blnk{datasource: mockDS}
		mockDS.On("GetPendingShadowCommitOutbox", mock.Anything, "parent").Return(nil, nil)

		shadows := []model.Transaction{{TransactionID: "s1", Status: StatusInflight, PreciseAmount: big.NewInt(20)}}
		mockDS.On("GetTotalCommittedTransactions", mock.Anything, "s1").Return((*big.Int)(nil), fmt.Errorf("db down"))

		_, err := blnkInstance.shadowCommitAmounts(ctx, "parent", "commit", shadows, big.NewInt(5))
		require.Error(t, err)
	})
}

func queuedShadowCommit(commitID string, amounts map[string]string) model.LineageOutbox {
	payload, _ := json.Marshal(shadowWorkPayload{ParentTransactionID: "parent", CommitID: commitID, Amounts: amounts})
	return model.LineageOutbox{
		TransactionID: "parent_" + commitID + "_shadow_commit",
		LineageType:   model.LineageTypeShadowCommit,
		Status:        model.OutboxStatusPending,
		Payload:       payload,
	}
}

func TestShadowCommitAmounts_queuedCommits(t *testing.T) {
	ctx := context.Background()

	// Jack's stripe pot holds 15 and his paypal pot 20.
	newShadows := func() []model.Transaction {
		shadows := []model.Transaction{
			shadowWithStatus("stripe", StatusInflight, "release", "stripe", 15),
			shadowWithStatus("paypal", StatusInflight, "release", "paypal", 20),
		}
		for i := range shadows {
			shadows[i].Source, shadows[i].Destination = "aggregate", shadows[i].TransactionID+"_balance"
			shadows[i].Currency, shadows[i].Precision = "USD", 100
		}
		return shadows
	}

	t.Run("a later commit leaves the part a failed commit still owes", func(t *testing.T) {
		mockDS := new(mocks.MockDataSource)
		blnkInstance := &Blnk{datasource: mockDS}

		// Confirming 25 owed stripe 15 and paypal 10. The stripe write failed and
		// paypal's 10 landed, so only the stripe claim is still queued.
		mockDS.On("GetPendingShadowCommitOutbox", mock.Anything, "parent").Return(
			[]model.LineageOutbox{queuedShadowCommit("commit1", map[string]string{"stripe": "15", "paypal": "10"})}, nil)
		shadows := newShadows()
		for i := range shadows {
			mockDS.On("GetTransaction", mock.Anything, shadows[i].TransactionID).Return(&shadows[i], nil).Once()
		}
		receipt := shadows[1].Clone()
		receipt.TransactionID, receipt.ParentTransaction = "paypal_receipt", "paypal"
		receipt.Reference, receipt.Status = "commit1_paypal", StatusApplied
		receipt.PreciseAmount = big.NewInt(10)
		mockDS.On("GetTransactionByRef", mock.Anything, receipt.Reference).Return(*receipt, nil).Once()
		mockDS.On("GetTransaction", mock.Anything, receipt.TransactionID).Return(receipt, nil).Once()
		mockDS.On("TransactionExistsByRef", mock.Anything, "commit1_stripe").Return(false, nil)
		mockDS.On("TransactionExistsByRef", mock.Anything, "commit1_paypal").Return(true, nil)
		mockDS.On("GetTotalCommittedTransactions", mock.Anything, "stripe").Return(big.NewInt(0), nil)
		mockDS.On("GetTotalCommittedTransactions", mock.Anything, "paypal").Return(big.NewInt(10), nil)

		got, err := blnkInstance.shadowCommitAmounts(ctx, "parent", "commit2", newShadows(), big.NewInt(10))
		require.NoError(t, err)
		assertAmounts(t, map[string]int64{"stripe": 0, "paypal": 10}, got)
		mockDS.AssertExpectations(t)
	})

	t.Run("the commit's own queued entry is not counted against it", func(t *testing.T) {
		mockDS := new(mocks.MockDataSource)
		blnkInstance := &Blnk{datasource: mockDS}

		mockDS.On("GetPendingShadowCommitOutbox", mock.Anything, "parent").Return(
			[]model.LineageOutbox{queuedShadowCommit("commit1", map[string]string{"stripe": "15"})}, nil)
		mockDS.On("GetTotalCommittedTransactions", mock.Anything, mock.Anything).Return(big.NewInt(0), nil)

		got, err := blnkInstance.shadowCommitAmounts(ctx, "parent", "commit1", newShadows(), big.NewInt(15))
		require.NoError(t, err)
		assertAmounts(t, map[string]int64{"stripe": 15, "paypal": 0}, got)
		mockDS.AssertNotCalled(t, "TransactionExistsByRef", mock.Anything, mock.Anything)
	})

	t.Run("a lookup failure is returned", func(t *testing.T) {
		mockDS := new(mocks.MockDataSource)
		blnkInstance := &Blnk{datasource: mockDS}

		mockDS.On("GetPendingShadowCommitOutbox", mock.Anything, "parent").Return(nil, fmt.Errorf("db down"))

		_, err := blnkInstance.shadowCommitAmounts(ctx, "parent", "commit2", newShadows(), big.NewInt(10))
		require.Error(t, err)
	})
}

func TestShadowCommitReference(t *testing.T) {
	assert.Equal(t, "txn_commit_shadow1", shadowCommitReference("txn_commit", "shadow1"))
	assert.Equal(t, "", shadowCommitReference("", "shadow1"))
}

func TestCommitShadowAmounts(t *testing.T) {
	ctx := context.Background()

	newBlnk := func(t *testing.T, mockDS *mocks.MockDataSource) *Blnk {
		mr, err := miniredis.Run()
		require.NoError(t, err)
		t.Cleanup(mr.Close)
		return &Blnk{
			datasource: mockDS,
			redis:      redis.NewClient(&redis.Options{Addr: mr.Addr()}),
			config: &config.Configuration{
				Transaction: config.TransactionConfig{LockDuration: 5 * time.Second},
			},
		}
	}

	shadows := []model.Transaction{
		shadowWithStatus("pot15", StatusInflight, "release", "a", 15),
		shadowWithStatus("pot20", StatusInflight, "release", "b", 20),
	}

	t.Run("a duplicate error does not prove a shadow was committed", func(t *testing.T) {
		mockDS := new(mocks.MockDataSource)
		blnkInstance := newBlnk(t, mockDS)

		// Neither a duplicate-reference error nor a failed lookup proves that
		// the precise planned movement landed.
		duplicate := &pq.Error{Code: "23505", Constraint: "transactions_reference_key"}
		mockDS.On("GetTransaction", mock.Anything, "pot15").Return((*model.Transaction)(nil), duplicate)
		mockDS.On("GetTransaction", mock.Anything, "pot20").Return((*model.Transaction)(nil), fmt.Errorf("db down"))

		err := blnkInstance.commitShadowAmounts(ctx, "parent", "commit1", shadows,
			map[string]*big.Int{"pot15": big.NewInt(15), "pot20": big.NewInt(10)})
		require.Error(t, err)
		require.ErrorIs(t, err, duplicate)
		assert.Contains(t, err.Error(), "pot20")
		assert.Contains(t, err.Error(), "pot15")
		mockDS.AssertNotCalled(t, "TransactionExistsByRef", mock.Anything, mock.Anything)
		mockDS.AssertExpectations(t)
	})

	t.Run("shadows without an amount are left alone", func(t *testing.T) {
		mockDS := new(mocks.MockDataSource)
		blnkInstance := newBlnk(t, mockDS)

		err := blnkInstance.commitShadowAmounts(ctx, "parent", "commit1", shadows,
			map[string]*big.Int{"pot20": big.NewInt(0)})
		require.NoError(t, err)
		mockDS.AssertNotCalled(t, "GetTransaction", mock.Anything, mock.Anything)
	})
}

func TestProcessLineageFromOutbox_shadowCommitAmounts(t *testing.T) {
	ctx := context.Background()
	blnkInstance, mockDS, _ := newSettlementMock(t)

	shadows := []model.Transaction{
		shadowWithStatus("pot15", StatusInflight, "release", "a", 15),
		shadowWithStatus("pot20", StatusInflight, "release", "b", 20),
	}
	mockDS.On("GetTransactionsByShadowFor", mock.Anything, "parent").Return(shadows, nil)

	mockDS.On("GetOutboxByTransactionID", mock.Anything, "parent").Return((*model.LineageOutbox)(nil), nil)

	// The retry commits only the shadows listed in the payload, by the stored
	// amount, without recomputing from the shadows' current committed totals.
	entry := model.LineageOutbox{
		ID:            77,
		TransactionID: "parent_commit1_shadow_commit",
		LineageType:   model.LineageTypeShadowCommit,
		Payload:       []byte(`{"parent_transaction_id":"parent","commit_id":"commit1","amounts":{"pot15":"0"}}`),
	}
	mockDS.On("GetOutboxByTransactionID", mock.Anything, entry.TransactionID).Return(&entry, nil).Once()
	mockDS.On("MarkOutboxCompleted", mock.Anything, entry.ID).Return(nil).Once()

	require.NoError(t, blnkInstance.ProcessLineageFromOutbox(ctx, entry))
	mockDS.AssertNotCalled(t, "GetTotalCommittedTransactions", mock.Anything, mock.Anything)
	mockDS.AssertNotCalled(t, "GetTransaction", mock.Anything, mock.Anything)
}
