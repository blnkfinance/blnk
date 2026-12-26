-- Copyright 2024 Blnk Finance Authors.
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
--     http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

-- Hold timers used to exist only as Redis tasks. Nullable columns without a
-- default are added without rewriting the table, and both indexes are partial:
-- a transaction that is neither scheduled nor a timed hold is in neither.
-- Uses CREATE INDEX CONCURRENTLY (requires notransaction). If a concurrent
-- build is interrupted, it may leave an INVALID index; drop it and re-run.

-- +migrate Up notransaction
ALTER TABLE blnk.transactions
    ADD COLUMN IF NOT EXISTS inflight_expiry_date TIMESTAMP,
    ADD COLUMN IF NOT EXISTS inflight_commit_date TIMESTAMP;

-- Recovery query: WHERE status = 'SCHEDULED' AND scheduled_for < cutoff
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_txn_scheduled_recovery
ON blnk.transactions (scheduled_for)
WHERE status = 'SCHEDULED';

-- Recovery query: WHERE status = 'INFLIGHT' AND <first timer> < cutoff
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_txn_inflight_timer
ON blnk.transactions ((LEAST(inflight_expiry_date, inflight_commit_date)))
WHERE status = 'INFLIGHT' AND LEAST(inflight_expiry_date, inflight_commit_date) IS NOT NULL;

-- +migrate Down notransaction
DROP INDEX CONCURRENTLY IF EXISTS blnk.idx_txn_inflight_timer;
DROP INDEX CONCURRENTLY IF EXISTS blnk.idx_txn_scheduled_recovery;
ALTER TABLE blnk.transactions
    DROP COLUMN IF EXISTS inflight_commit_date,
    DROP COLUMN IF EXISTS inflight_expiry_date;
