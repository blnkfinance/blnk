#!/bin/bash
# run.sh [rounds] [label]
#
# Runs the Blnk throughput suite from the load-generator machine.
#
# Required environment:
#   BLNK_URL  Base URL of the Blnk server, e.g. http://<blnk-server-ip>:5001
#   PGURI     PostgreSQL URI of the same Blnk database, used for applied counts and correctness
#
# Optional environment:
#   RESET_CMD Command run before each round to give the round a fresh ledger, e.g.
#             RESET_CMD="ssh root@<blnk-server-ip> 'bash ~/reset-remote.sh'"
#             If unset, rounds reuse the current ledger (references stay unique per case).
#   BALANCES  Number of pre-funded balances (default 2000)
#   DURATION  Measurement duration per case (default 20s)
#   WARMUP    Warmup excluded from each measurement (default 3s)
#
# Results: runs/<label>-r<round>-<case>.json and runs/<label>-r<round>-check.txt
set -u
cd "$(dirname "$0")"
ROUNDS=${1:-2}
LABEL=${2:-blnk}
: "${BLNK_URL:?set BLNK_URL, e.g. http://localhost:5001}"
: "${PGURI:?set PGURI, e.g. postgres://postgres@localhost:5432/blnk?sslmode=disable}"
export BLNK_URL PGURI
D="-d ${DURATION:-20s} -warmup ${WARMUP:-3s}"

mkdir -p bin runs
(cd loadgen && go build -o ../bin/loadgen .)
(cd setup && go build -o ../bin/setup .)

for r in $(seq 1 "$ROUNDS"); do
  if [ -n "${RESET_CMD:-}" ]; then
    bash -c "$RESET_CMD" || { echo "RESET_FAILED"; exit 1; }
    sleep 2
  fi
  ./bin/setup -url "$BLNK_URL" -n "${BALANCES:-2000}" -out balances.json -hot-out hot.txt || { echo "SETUP_FAILED"; exit 1; }
  echo "setup round $r: $(cat hot.txt)"
  R="--build $LABEL --round $r"
  for c in 1 4 8 16 32 64 128; do python3 run_case.py $R --name spread-c$c -scenario spread -c $c $D; done
  for c in 8 32 64 128; do python3 run_case.py $R --name qspread-c$c --queued -scenario spread -skip-queue=false -c $c $D; done
  for s in hot-in hot-out world-hot; do
    for c in 8 32; do python3 run_case.py $R --name $s-c$c -scenario $s -c $c $D; done
    python3 run_case.py $R --name q$s-c32 --queued -scenario $s -skip-queue=false -c 32 $D
  done
  for c in 4 16; do python3 run_case.py $R --name split4-c$c -legs 4 -scenario split -legs 4 -c $c $D; done
  for c in 1 8; do python3 run_case.py $R --name bulk20-c$c -legs 20 -scenario bulk -legs 20 -c $c $D; done
  for c in 1 4; do python3 run_case.py $R --name bulk100-c$c -legs 100 -scenario bulk -legs 100 -c $c $D; done
  python3 run_case.py $R --name qbulk20-c4 -legs 20 --queued -scenario bulk -legs 20 -bulk-queued -c 4 $D
  for n in 20 100; do
    for c in 1 4 8; do python3 run_case.py $R --name bulkhot$n-c$c -legs $n -scenario bulk-hot -legs $n -c $c $D; done
  done
  python3 contend.py "$LABEL" "$r"
  echo "== correctness round $r"
  psql "$PGURI" -f check.sql > "runs/$LABEL-r$r-check.txt" 2>&1
  cat "runs/$LABEL-r$r-check.txt"
done
echo SUITE_DONE
