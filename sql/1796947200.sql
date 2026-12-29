-- +migrate Up
-- The precision a balance's integer amounts are held in. It is set by the
-- balance's first posting and never changes. NULL means not set yet: a balance
-- with earlier postings takes theirs the next time it is updated, so no
-- backfill of a large table is needed.
ALTER TABLE blnk.balances ADD COLUMN IF NOT EXISTS precision BIGINT;

-- +migrate Down
ALTER TABLE blnk.balances DROP COLUMN IF EXISTS precision;
