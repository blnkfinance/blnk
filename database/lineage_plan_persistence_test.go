package database

import (
	"context"
	"database/sql/driver"
	"errors"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/blnkfinance/blnk/internal/apierror"
	"github.com/blnkfinance/blnk/model"
	"github.com/stretchr/testify/require"
)

func TestLineageAllocationPlanMustUpdateExactlyOneExistingRow(t *testing.T) {
	failure := errors.New("outbox write unavailable")
	for _, tc := range []struct {
		name        string
		result      driver.Result
		err         error
		wantCause   error
		wantMessage string
	}{
		{name: "saved", result: sqlmock.NewResult(0, 1)},
		{name: "absent work", result: sqlmock.NewResult(0, 0), wantMessage: "updated 0"},
		{name: "ambiguous work", result: sqlmock.NewResult(0, 2), wantMessage: "updated 2"},
		{name: "write failed", err: failure, wantCause: failure},
		{name: "unconfirmed write", result: sqlmock.NewErrorResult(failure), wantCause: failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, expectations, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			payload := []byte(`{"parent_transaction_id":"hold","amounts":{"shadow":"27"}}`)
			// Exact SQL also prevents resetting attempts/status while recording
			// an allocation plan for a claimed or previously failed delivery.
			write := expectations.ExpectExec("UPDATE blnk.lineage_outbox SET payload = $1 WHERE transaction_id = $2").WithArgs(payload, "commit-shadow-work")
			if tc.err != nil {
				write.WillReturnError(tc.err)
			} else {
				write.WillReturnResult(tc.result)
			}
			err = (Datasource{Conn: db}).UpdateLineageOutboxPayload(context.Background(), "commit-shadow-work", payload)
			switch {
			case tc.wantCause != nil:
				require.ErrorIs(t, err, tc.wantCause)
			case tc.wantMessage != "":
				require.ErrorContains(t, err, tc.wantMessage)
			default:
				require.NoError(t, err)
			}
			require.NoError(t, expectations.ExpectationsWereMet())
		})
	}
}

const unfinishedShadowCommitQuery = `
	SELECT id, transaction_id, lineage_type, payload, status, attempts, max_attempts, created_at
	FROM blnk.lineage_outbox
	WHERE lineage_type = $1
	  AND status IN ($2, $3, $4)
	  AND payload->>'parent_transaction_id' = $5
	ORDER BY created_at ASC, id ASC
`

func TestUnfinishedShadowCommitClaimsIncludeFailedDeliveries(t *testing.T) {
	db, expectations, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	rows := sqlmock.NewRows([]string{"id", "transaction_id", "lineage_type", "payload", "status", "attempts", "max_attempts", "created_at"})
	created := time.Now()
	for i, status := range []string{model.OutboxStatusPending, model.OutboxStatusProcessing, model.OutboxStatusFailed} {
		rows.AddRow(i+1, status+"-commit", model.LineageTypeShadowCommit, []byte(`{"parent_transaction_id":"hold"}`), status, 5, 5, created)
	}
	// Equal timestamps must have a stable ID ordering. Exhausted attempts
	// must still reserve their planned units for the unfinished commitment.
	expectations.ExpectQuery(unfinishedShadowCommitQuery).
		WithArgs(model.LineageTypeShadowCommit, model.OutboxStatusPending, model.OutboxStatusProcessing, model.OutboxStatusFailed, "hold").
		WillReturnRows(rows)
	entries, err := (Datasource{Conn: db}).GetPendingShadowCommitOutbox(context.Background(), "hold")
	require.NoError(t, err)
	require.Len(t, entries, 3)
	for i, entry := range entries {
		require.Equal(t, int64(i+1), entry.ID)
		require.Equal(t, 5, entry.Attempts)
		require.Equal(t, 5, entry.MaxAttempts)
	}
	require.Equal(t, model.OutboxStatusFailed, entries[2].Status)
	require.NoError(t, expectations.ExpectationsWereMet())
}

func TestUnfinishedShadowCommitReadFailuresAreNotEmptyClaims(t *testing.T) {
	for _, stage := range []string{"query", "scan", "iteration"} {
		t.Run(stage, func(t *testing.T) {
			db, expectations, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			failure := errors.New("outbox read unavailable")
			query := expectations.ExpectQuery(unfinishedShadowCommitQuery).
				WithArgs(model.LineageTypeShadowCommit, model.OutboxStatusPending, model.OutboxStatusProcessing, model.OutboxStatusFailed, "hold")
			if stage == "query" {
				query.WillReturnError(failure)
			} else {
				rows := sqlmock.NewRows([]string{"id", "transaction_id", "lineage_type", "payload", "status", "attempts", "max_attempts", "created_at"})
				var id interface{} = int64(1)
				if stage == "scan" {
					id = "invalid ID"
				}
				rows.AddRow(id, "commit", model.LineageTypeShadowCommit, []byte(`{}`), model.OutboxStatusFailed, 5, 5, time.Now())
				if stage == "iteration" {
					rows.RowError(0, failure)
				}
				query.WillReturnRows(rows)
			}
			entries, err := (Datasource{Conn: db}).GetPendingShadowCommitOutbox(context.Background(), "hold")
			require.Nil(t, entries, "unreadable claims cannot be treated as free shadow funds")
			var apiErr apierror.APIError
			require.ErrorAs(t, err, &apiErr)
			if stage != "scan" {
				require.Equal(t, failure, apiErr.Details)
			}
			require.NoError(t, expectations.ExpectationsWereMet())
		})
	}
}
