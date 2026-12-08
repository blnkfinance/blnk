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

-- BatchHasRejectedTransaction runs for every queued atomic item:
-- WHERE status = 'REJECTED' AND meta_data->>'QUEUED_PARENT_TRANSACTION' = $1
-- WHERE status = 'REJECTED' AND parent_transaction = $1
-- Both partial indexes only hold REJECTED rows, so they stay small and the
-- probes do not grow with the batch or with the ledger's history.
-- Uses CREATE INDEX CONCURRENTLY (requires notransaction). If a concurrent
-- build is interrupted, it may leave an INVALID index; drop it and re-run.

-- +migrate Up notransaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_txn_rejected_queued_parent
ON blnk.transactions ((meta_data->>'QUEUED_PARENT_TRANSACTION'))
WHERE status = 'REJECTED';

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_txn_rejected_parent
ON blnk.transactions (parent_transaction)
WHERE status = 'REJECTED';

-- +migrate Down notransaction
DROP INDEX CONCURRENTLY IF EXISTS blnk.idx_txn_rejected_parent;
DROP INDEX CONCURRENTLY IF EXISTS blnk.idx_txn_rejected_queued_parent;
