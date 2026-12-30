package database

import (
	"database/sql"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestRecoveryWriteOnlyUpdatesTheOriginal(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()
	ds := Datasource{Conn: db}
	patch := map[string]interface{}{
		"recovery_attempts": 1, "recovery_status": "failed",
		"recovery_last_attempt": "2026-01-12T10:03:45Z", "note": "stale snapshot",
	}
	// Never include customer metadata or apply a parent's attempt to its children.
	const update = `UPDATE blnk.transactions SET meta_data = .* WHERE transaction_id = \$1 AND status IN \('QUEUED', 'SCHEDULED'\)$`
	mock.ExpectExec(update).WithArgs("txn_a", 1, "failed", "2026-01-12T10:03:45Z").WillReturnResult(sqlmock.NewResult(0, 1))
	require.NoError(t, ds.UpdateQueuedRecoveryMetadata(t.Context(), "txn_a", patch))
	mock.ExpectExec(update).WillReturnError(sql.ErrConnDone)
	require.ErrorIs(t, ds.UpdateQueuedRecoveryMetadata(t.Context(), "txn_a", patch), sql.ErrConnDone)
	require.NoError(t, mock.ExpectationsWereMet())
}
