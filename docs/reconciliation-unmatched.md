# Unmatched external reconciliation records

Use `GET /reconciliation/{id}/unmatched` with a key that has `reconciliation:read`. This route covers completed, non-dry-run `one_to_one` runs validated at finalization. The existing `GET /reconciliation/{id}` summary keeps its fields and legacy dry-run value.

The endpoint lists rows recorded as `unmatched`, which the current `one_to_one` engine can also assign to an external row when its ledger-candidate query fails.

Pass `limit` from 1 to 100 (default 50). A successful response contains `items` and `next_cursor`. Each item contains `id`, `reference`, `amount` (a JSON number with the precision stored in PostgreSQL), and `currency`. Reuse a returned cursor with the same run. The end of the list has a null cursor. A verified run with zero unmatched transactions returns `{"items":[],"next_cursor":null}`.

The `completed` summary status means processing finished and the counters were saved. Finalization checks coverage, counters, and unique classifications, then commits the summary and validation marker together. A completion retry with the same counters is idempotent for a verified run. Normal application writes protect verified result rows and their uploads. Retention and administrative operations can change these records directly. Keep the run summary, results, and upload consistent when performing maintenance.

The endpoint returns HTTP 404 for an unknown run and HTTP 400 for invalid pagination. It returns HTTP 409 with a specific error code for unfinished runs, dry runs, unsupported strategies, or runs without validated details. A run stored as inconsistent keeps its `completed` summary and returns HTTP 409 with `error_detail.code: "RECON_RESULTS_INCONSISTENT"` from the unmatched endpoint. Start a new reconciliation to regenerate the results for an inconsistent run.
