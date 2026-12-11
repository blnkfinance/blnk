-- +migrate Up
-- GetBalancePairLite checks for monitors with every balance pair it loads, and
-- GetBalanceMonitors filters on balance_id; both use this index.
CREATE INDEX IF NOT EXISTS idx_balance_monitors_balance_id ON blnk.balance_monitors (balance_id);

-- +migrate Down
DROP INDEX IF EXISTS blnk.idx_balance_monitors_balance_id;
