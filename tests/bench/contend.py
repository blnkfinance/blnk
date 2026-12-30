#!/usr/bin/env python3
"""Contention case: single direct postings out of the hot balance (hot-out, fixed concurrency),
first alone (baseline), then while one client loops 100-item atomic bulk requests that each
debit the same hot balance. Reports single-posting TPS and latency in both phases, plus batch latency.
usage: contend.py <build> <round> [single-concurrency]
"""
import json, os, subprocess, sys, time
BASE = os.path.dirname(os.path.abspath(__file__))
build, rnd = sys.argv[1], sys.argv[2]
sc = sys.argv[3] if len(sys.argv) > 3 else "16"
hot = open(f"{BASE}/hot.txt").read().strip()
stamp = str(int(time.time()))

def lg(tag, *args, bg=False):
    cmd = [f"{BASE}/bin/loadgen", "-url", os.environ.get("BLNK_URL", "http://localhost:5001"), "-tag", tag, "-balances", f"{BASE}/balances.json", "-hot", hot] + list(args)
    if bg:
        return subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True, cwd=BASE)
    return json.loads(subprocess.run(cmd, capture_output=True, text=True, cwd=BASE, check=True).stdout.strip().splitlines()[-1])

# Phase A: singles alone, 15 s
a = lg(f"cta{build}{rnd}{stamp}", "-scenario", "hot-out", "-c", sc, "-d", "15s", "-warmup", "3s")
time.sleep(1)
# Phase B: batches loop for 3 s warmup + 15 s + margin, singles measured in the middle
bp = lg(f"ctb{build}{rnd}{stamp}", "-scenario", "bulk-hot", "-legs", "100", "-c", "1", "-d", "17s", "-warmup", "3s", bg=True)
time.sleep(4)
b = lg(f"cts{build}{rnd}{stamp}", "-scenario", "hot-out", "-c", sc, "-d", "12s", "-warmup", "1s")
batch = json.loads(bp.communicate()[0].strip().splitlines()[-1])

def pick(d):
    return {k: round(d[k], 1) for k in ("ok_per_s", "p50_ms", "p95_ms", "p99_ms", "max_ms")} | {"codes": d["codes"]}
res = {"build": build, "round": rnd, "single_concurrency": int(sc),
       "singles_alone": pick(a), "singles_with_batches": pick(b), "batches": pick(batch),
       "batch_legs_per_s": round(batch["ok_per_s"] * 100, 1)}
json.dump(res, open(f"{BASE}/runs/{build}-r{rnd}-contention.json", "w"), indent=1)
print(json.dumps(res))
