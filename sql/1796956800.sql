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

-- Case-insensitive exact-reference reconciliation looks up lower(reference)
-- and, for references joined with " | ", the split lowercased parts.
-- Uses CREATE INDEX CONCURRENTLY (requires notransaction) to avoid locking
-- writes on large transactions tables. If a concurrent build is interrupted,
-- it may leave an INVALID index; drop it and re-run the migration.

-- +migrate Up notransaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_transactions_reference_lower
ON blnk.transactions (lower(reference));

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_transactions_reference_parts
ON blnk.transactions USING gin (string_to_array(lower(reference), ' | '))
WHERE reference LIKE '% | %';

-- +migrate Down notransaction
DROP INDEX CONCURRENTLY IF EXISTS blnk.idx_transactions_reference_parts;
DROP INDEX CONCURRENTLY IF EXISTS blnk.idx_transactions_reference_lower;
