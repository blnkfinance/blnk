-- +migrate Up
ALTER TABLE blnk.reconciliations
    ADD COLUMN result_validation TEXT CHECK (result_validation IN ('valid', 'inconsistent', 'empty'));

-- +migrate Down
ALTER TABLE blnk.reconciliations DROP COLUMN result_validation;
