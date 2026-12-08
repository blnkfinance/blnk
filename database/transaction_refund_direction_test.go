package database

import (
	"context"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

func TestRefundDetectionMatchesTheReversalDirection(t *testing.T) {
	for _, status := range []string{"APPLIED", "VOID"} {
		t.Run(status, func(t *testing.T) {
			db, expectation, err := sqlmock.New()
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			txn := &model.Transaction{TransactionID: "original", Source: "source", Destination: "destination", Status: status}
			source, destination := "destination", "source"
			if status == "VOID" {
				source, destination = "source", "destination"
			}
			expectation.ExpectQuery("SELECT EXISTS").WithArgs(txn.TransactionID, source, destination).
				WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(true))
			refunded, err := (Datasource{Conn: db}).IsTransactionRefunded(context.Background(), txn)
			require.NoError(t, err)
			require.True(t, refunded)
			require.NoError(t, expectation.ExpectationsWereMet())
		})
	}
}

// A voided transaction is refundable on its own id, as a child of its hold, and
// as a leg linked to a batch: each of the three cases of the fan-out query
// must accept VOID next to APPLIED, or one of those entry points would answer
// "nothing to refund" for a void.
func TestRefundableTransactionsQueryIncludesVoidInEveryCase(t *testing.T) {
	query := refundableTransactionsByParentIDSQL()
	require.Equal(t, 3, strings.Count(query, "status IN ('APPLIED', 'VOID')"))
	require.NotContains(t, query, "status = 'APPLIED'")
}
