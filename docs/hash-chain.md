# Transaction hash chain

Blnk seals every transaction into a tamper-evident hash chain. The chain is **on by default**.

## What it does

A background worker, which runs inside `blnk start`, links each transaction row to the one before it:

`hash = SHA256(previous hash | transaction_id | source | destination | amount | precise_amount | currency | status | reference | created_at)`

The hash, the previous hash and a position number (`chain_seq`) are stored on the row. One bookmark row, `blnk.chain_state`, holds the current head. If anyone edits, deletes or reorders a sealed row in the database, the chain no longer replays and `blnk verify-chain` reports the first broken position.

- There is one global chain, in the order rows were sealed.
- Every row is sealed: queued, inflight, applied, voided, committed and refund rows each have their own hash. Rows are never changed after they are written, so a hash never has to be recomputed.
- Sealing never touches balances and is never on the request path. A transaction is sealed a few seconds after it is written (see the trailing delay below).
- Each batch is one database transaction that also moves the bookmark, so a crash loses nothing: the next run continues from the bookmark.
- Several Blnk instances can run the worker at once. They take turns on a lock on the bookmark row, so every row is sealed exactly once.

## Verifying

```
blnk verify-chain
```

This replays the chain from the start and exits non-zero on the first broken link. It checks only sealed rows, so rows that are still waiting to be sealed never count as a break. If older rows are still waiting, the command says how many.

## Settings

| JSON (`transaction.hash_chain`) | Environment variable | Default |
| --- | --- | --- |
| `enabled` | `BLNK_TRANSACTION_HASHCHAIN_ENABLED` | `true` |
| `poll_interval` | `BLNK_TRANSACTION_HASHCHAIN_POLL_INTERVAL` | `5s` |
| `batch_size` | `BLNK_TRANSACTION_HASHCHAIN_BATCH_SIZE` | `1000` |
| `trailing_delay` | `BLNK_TRANSACTION_HASHCHAIN_TRAILING_DELAY` | `30s` |

The trailing delay keeps the worker away from rows that were just written. In `blnk.json`, set `poll_interval` and `trailing_delay` in whole seconds. For compatibility, values of `1000000000` and above still count as nanoseconds. Environment variables accept Go durations such as `5s` or `500ms`.

To turn the chain off:

```json
{ "transaction": { "hash_chain": { "enabled": false } } }
```

or set `BLNK_TRANSACTION_HASHCHAIN_ENABLED=false`. Setting only the tuning values leaves the chain on.

## Upgrading an existing install

The first time the worker runs on a database that already has transactions, it seals that history too, oldest first, and then the new rows. Nothing needs to be done by hand.

- The chain starts at its genesis hash, and the existing rows are sealed as they are on that day. The chain proves nothing about changes made before that point.
- Sealing history writes the three chain columns on every existing row, so expect extra database writes and table growth while it catches up. The worker seals up to 50 batches per poll, which is 10,000 rows per 5 seconds with the defaults. In a local test (8 cores, local Postgres), sealing 200,000 existing rows took about 24 seconds when run flat out.
- Run `blnk migrate up` before starting the new version, as usual. Without the migration the worker logs an error (at most once every 5 minutes) and does nothing.
- Updates that only write the chain columns are not copied into `blnk.transaction_journal`. Every other update is still journaled.

## Metrics

`blnk.chain.backlog` (capped at 100,000), `blnk.chain.head_seq` and `blnk.chain.lag_seconds`.
