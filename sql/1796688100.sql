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

-- GetPendingShadowCommitOutbox runs on every inflight commit and void with
-- lineage, and failed entries stay in the outbox:
-- WHERE payload->>'parent_transaction_id' = $1
-- Uses CREATE INDEX CONCURRENTLY (requires notransaction). If a concurrent
-- build is interrupted, it may leave an INVALID index; drop it and re-run.

-- +migrate Up notransaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_lineage_outbox_parent_transaction
ON blnk.lineage_outbox ((payload->>'parent_transaction_id'), created_at, id)
WHERE payload->>'parent_transaction_id' IS NOT NULL;

-- +migrate Down notransaction
DROP INDEX CONCURRENTLY IF EXISTS blnk.idx_lineage_outbox_parent_transaction;
