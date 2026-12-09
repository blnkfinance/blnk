package blnk

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/blnkfinance/blnk/database/mocks"
	"github.com/blnkfinance/blnk/internal/apierror"
	"github.com/blnkfinance/blnk/model"
)

// A matched external transaction must never also be reported as unmatched when
// the cancelled search reports a wrapped cancellation error that errors.Is does
// not recognise (as database APIErrors do).
func TestRecon_OneToOne_WrappedCancelAfterMatchIsNotUnmatched(t *testing.T) {
	storeReconEngineConfig()
	ctx := context.Background()

	rules := []model.MatchingRule{{Criteria: []model.MatchingCriteria{{Field: "reference", Operator: "equals"}}}}
	ext := &model.Transaction{TransactionID: "ext_1", Reference: "same-ref", Amount: 10, Currency: "USD", CreatedAt: time.Now()}

	for _, tc := range []struct {
		name        string
		afterMatch  func() error
		wantMatches int
		wantUnmatch int
	}{
		{
			name: "wrapped cancellation after match",
			afterMatch: func() error {
				return apierror.NewAPIError(apierror.ErrInternalServer, "Error occurred while iterating over transactions", context.Canceled)
			},
			wantMatches: 1, wantUnmatch: 0,
		},
		{
			name:        "plain cancellation after match",
			afterMatch:  func() error { return context.Canceled },
			wantMatches: 1, wantUnmatch: 0,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mockDS := new(mocks.MockDataSource)
			// First page: a full page whose first row matches; the search is then cancelled.
			full := make([]*model.Transaction, 100)
			for i := range full {
				ref := fmt.Sprintf("other-%d", i)
				if i == 0 {
					ref = "same-ref"
				}
				full[i] = &model.Transaction{TransactionID: fmt.Sprintf("int_%d", i), Reference: ref, Amount: 10, Currency: "USD", CreatedAt: time.Now()}
			}
			mockDS.On("GetTransactionsByCriteria", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, int64(0)).
				Return(full, nil)
			mockDS.On("GetTransactionsByCriteria", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
				Return([]*model.Transaction(nil), tc.afterMatch())

			b := &Blnk{datasource: mockDS}
			matchChan := make(chan model.Match, 4)
			unmatchChan := make(chan string, 4)
			err := b.findMatchingInternalTransactionWithClaims(ctx, ext, rules, newInternalClaimSet(), matchChan, unmatchChan)
			require.NoError(t, err)
			close(matchChan)
			close(unmatchChan)
			m, u := 0, 0
			for range matchChan {
				m++
			}
			for range unmatchChan {
				u++
			}
			assert.Equal(t, tc.wantMatches, m, "matches")
			assert.Equal(t, tc.wantUnmatch, u, "unmatched")
		})
	}
}
