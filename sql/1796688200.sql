-- +migrate Up
ALTER TABLE blnk.reconciliations ADD COLUMN strategy TEXT, ADD COLUMN is_dry_run BOOLEAN;
CREATE INDEX idx_reconciliations_reconciliation_id ON blnk.reconciliations (reconciliation_id);
CREATE INDEX idx_matches_reconciliation_id ON blnk.matches (reconciliation_id);
CREATE INDEX idx_unmatched_reconciliation_page ON blnk.unmatched (reconciliation_id, id);

-- +migrate Down
DROP INDEX blnk.idx_unmatched_reconciliation_page;
DROP INDEX blnk.idx_matches_reconciliation_id;
DROP INDEX blnk.idx_reconciliations_reconciliation_id;
ALTER TABLE blnk.reconciliations DROP COLUMN is_dry_run, DROP COLUMN strategy;
