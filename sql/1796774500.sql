-- +migrate Up
-- Remove guards from databases that applied the earlier draft of 1796688300.sql.
DROP TRIGGER IF EXISTS guard_finalized_external_transactions ON blnk.external_transactions;
DROP TRIGGER IF EXISTS guard_finalized_unmatched ON blnk.unmatched;
DROP TRIGGER IF EXISTS guard_finalized_matches ON blnk.matches;
DROP FUNCTION IF EXISTS blnk.guard_finalized_reconciliation_upload();
DROP FUNCTION IF EXISTS blnk.guard_finalized_reconciliation_results();

-- +migrate Down
-- The draft-only guards are intentionally not restored.
