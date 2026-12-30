# Throughput benchmark harness

This directory holds the harness used for the numbers on the Benchmarks page in the Blnk docs.
It drives Blnk through its HTTP API with a closed-loop Go load generator, then reads PostgreSQL
directly to count what was actually applied and to check correctness.

It is separate from `tests/loadtest`, which uses k6.

## What is here

| File | Purpose |
| :-- | :-- |
| `loadgen/` | Go load generator. Each of `-c` workers sends one request, waits for the response, and repeats until the time is up. Prints a JSON summary with throughput and p50/p95/p99 latency. |
| `setup/` | Creates a ledger, `N` balances and one hot balance, and funds each from `@world`. Writes `balances.json` and `hot.txt`. |
| `run_case.py` | Runs one case: samples applied-row counts in PostgreSQL, runs `loadgen`, waits for queued work to drain, and writes `runs/<label>-r<round>-<case>.json`. |
| `contend.py` | Runs single direct postings out of the hot balance alone, then while 100-item atomic bulk batches debit the same balance. |
| `check.sql` | Correctness checks: double-entry nets to zero, balances equal the sum of applied transactions, no duplicate references, no lost or double-applied queued transactions. |
| `run.sh` | Runs the full suite for one or more rounds. |
| `reset-remote.sh` | Optional helper for the server host: recreates the database, flushes Redis, restarts Blnk. |

## Requirements

- Go (same version as `go.mod` in the repository root)
- Python 3
- `psql` on the machine that runs the suite
- A running Blnk server and worker, with Typesense not configured (search indexing off)

Set two environment variables on the load-generator machine:

```bash
export BLNK_URL=http://<blnk-server-private-ip>:5001
export PGURI='postgres://<user>:<password>@<postgres-host>:25060/blnk?sslmode=require'
```

## Run the full suite

```bash
cd tests/bench
bash run.sh 2 defaults
```

The first argument is the number of rounds, the second is a label used in result file names.
To start every round from a fresh ledger, set `RESET_CMD` to a command that resets the server, for example:

```bash
RESET_CMD="ssh root@<blnk-server-private-ip> 'PGURI_ADMIN=... REDIS_URI=... bash ~/reset-remote.sh'" bash run.sh 2 defaults
```

## Run one case

```bash
./bin/setup -url "$BLNK_URL" -n 2000

# Direct spread, 32 concurrent clients
python3 run_case.py --build defaults --round 1 --name spread-c32 -scenario spread -c 32 -d 20s -warmup 3s

# Queued spread, 32 concurrent clients
python3 run_case.py --build defaults --round 1 --name qspread-c32 --queued -scenario spread -skip-queue=false -c 32 -d 20s -warmup 3s

# Queued hot-in
python3 run_case.py --build defaults --round 1 --name qhot-in-c32 --queued -scenario hot-in -skip-queue=false -c 32 -d 20s -warmup 3s

# 4-leg split
python3 run_case.py --build defaults --round 1 --name split4-c16 -legs 4 -scenario split -c 16 -d 20s -warmup 3s

# Atomic bulk, 100 items
python3 run_case.py --build defaults --round 1 --name bulk100-c4 -legs 100 -scenario bulk -c 4 -d 20s -warmup 3s

# Atomic bulk with skip_queue, every item debits the hot balance
python3 run_case.py --build defaults --round 1 --name bulkhot100-c8 -legs 100 -scenario bulk-hot -c 8 -d 20s -warmup 3s
```

Build the binaries first with `(cd loadgen && go build -o ../bin/loadgen .) && (cd setup && go build -o ../bin/setup .)`, or run `run.sh`, which builds them.

## Scenarios

| Scenario | Traffic |
| :-- | :-- |
| `spread` | Random source and random destination from the pre-funded balances |
| `hot-in` | Random source, always the hot balance as destination |
| `hot-out` | Always the hot balance as source, random destination |
| `world-hot` | `@world` to the hot balance |
| `split` | One source split across `-legs` destinations |
| `bulk` | Atomic bulk of `-legs` items between random balances (`-bulk-queued` sends it through the queue) |
| `bulk-hot` | Atomic bulk with `skip_queue`, every item debits the hot balance |

Direct cases send `skip_queue: true`, so the response returns after the posting is applied.
Queued cases send `skip_queue: false`, so the response returns after the transaction is queued.
Every request uses `allow_overdraft: true` and an amount of 1.

## How the numbers are computed

- **Accepted or completed requests per second**: successful (2xx) responses divided by the measurement duration, from `loadgen`.
- **Applied legs per second**: rows with status `APPLIED` whose insert time in `blnk.transaction_journal` falls inside the measurement window, divided by the duration.
- **Applied per second including drain** (queued): applied rows for the case divided by the time from the start of measurement until the queue drained.
- **Drain time** (queued): seconds from the last response until every accepted transaction has an `APPLIED` or `REJECTED` outcome.
- **End-to-end apply latency** (queued): time from the `QUEUED` parent row's `created_at` to the insert of its `APPLIED` outcome.
- Latencies are client-side request latencies. Multiply per-second rates by 60 for per-minute rates.

## Correctness

```bash
psql "$PGURI" -f check.sql
```

Every problem count should be 0, and the sum of all balances should be 0.
