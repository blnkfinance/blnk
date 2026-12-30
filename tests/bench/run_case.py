#!/usr/bin/env python3
"""Run one benchmark case against a Blnk server.

usage: run_case.py --build LABEL --round N --name NAME [loadgen args...]

Starts a Postgres sampler (applied-row counts every 0.25 s), runs loadgen, then for
queued workloads waits until every accepted transaction has an APPLIED (or REJECTED)
outcome, and records drain time. Writes runs/<build>-r<round>-<name>.json.
"""
import argparse, json, os, subprocess, sys, time, threading

BASE = os.path.dirname(os.path.abspath(__file__))
PSQL = ["psql", os.environ["PGURI"], "-At", "-F", "|"]

def q(sql):
    out = subprocess.run(PSQL + ["-c", sql], capture_output=True, text=True, check=True).stdout.strip()
    return out

class Sampler(threading.Thread):
    def __init__(self, tag):
        super().__init__(daemon=True)
        self.tag = tag
        self.samples = []
        self.stop = False
    def run(self):
        self.base = int(q("select coalesce(max(id),0) from blnk.transactions"))
        sql = (f"select extract(epoch from clock_timestamp()), "
               f"count(*) filter (where status='APPLIED'), "
               f"count(*) filter (where status='QUEUED'), "
               f"count(*) filter (where status='REJECTED') "
               f"from blnk.transactions where id > {self.base}")
        p = subprocess.Popen(PSQL + ["-c", sql], stdout=subprocess.PIPE, text=True)
        # one psql per sample is too slow; use a persistent session instead
        p.kill()
        proc = subprocess.Popen(["stdbuf", "-oL"] + PSQL, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, bufsize=1)
        while not self.stop:
            proc.stdin.write(sql + ";\n")
            proc.stdin.flush()
            line = proc.stdout.readline().strip()
            if line:
                t, a, qd, rj = line.split("|")
                self.samples.append((float(t), int(a), int(qd), int(rj)))
            time.sleep(0.25)
        proc.stdin.close()
        proc.terminate()

def counts(tag):
    r = q(f"select count(*) filter (where status='APPLIED'), count(*) filter (where status='QUEUED'), "
          f"count(*) filter (where status='REJECTED') from blnk.transactions where reference like '{tag}-%'")
    return tuple(int(x) for x in r.split("|"))

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--build", required=True)
    ap.add_argument("--round", required=True)
    ap.add_argument("--name", required=True)
    ap.add_argument("--queued", action="store_true", help="workload goes through the queue; wait for drain")
    ap.add_argument("--legs", type=int, default=1)
    ap.add_argument("--drain-timeout", type=float, default=600)
    args, rest = ap.parse_known_args()
    tag = f"{args.build}r{args.round}{args.name}".replace("-", "").replace("_", "") + str(int(time.time() * 1000) % 100000000)
    hot = open(os.path.join(BASE, "hot.txt")).read().strip()
    cmd = [os.path.join(BASE, "bin", "loadgen"), "-url", os.environ.get("BLNK_URL", "http://localhost:5001"),
           "-tag", tag, "-balances", os.path.join(BASE, "balances.json"), "-hot", hot] + rest
    s = Sampler(tag)
    s.start()
    time.sleep(0.6)
    lg = subprocess.run(cmd, capture_output=True, text=True, cwd=BASE)
    if lg.returncode != 0:
        print(lg.stderr, file=sys.stderr)
        sys.exit(1)
    summ = json.loads(lg.stdout.strip().splitlines()[-1])
    load_end = summ["last_response_unix"]
    drain_done = None
    if args.queued:
        expected = counts(tag)[1] * args.legs  # every QUEUED row accepted, warmup included
        t0 = time.time()
        stable = 0
        while time.time() - t0 < args.drain_timeout:
            a, qd, rj = counts(tag)
            if a + rj >= expected:
                drain_done = time.time()
                break
            time.sleep(0.25)
    time.sleep(0.6)
    s.stop = True
    s.join(timeout=5)
    a, qd, rj = counts(tag)
    res = {"build": args.build, "round": args.round, "name": args.name, "tag": tag,
           "queued": args.queued, "legs_per_request": args.legs, "loadgen": summ,
           "db_applied": a, "db_queued": qd, "db_rejected": rj, "samples": s.samples}
    if args.queued:
        res["drain_done_unix"] = drain_done
        res["drain_lag_s"] = (drain_done - load_end) if drain_done else None
        if drain_done:
            span = drain_done - summ["measure_start_unix"]
            res["applied_per_s_incl_drain"] = a / span
        # applied rows visible by the end of the load window, from samples
        end = summ["measure_end_unix"]
        during = [x for x in s.samples if x[0] <= end]
        if during:
            res["applied_by_load_end"] = during[-1][1]
            res["applied_per_s_during_load"] = during[-1][1] / summ["duration_s"]
    # Apply-time based metrics from the transaction journal (insert time of each APPLIED row).
    rows = q("select extract(epoch from j.timestamp at time zone current_setting('TimeZone')) from blnk.transaction_journal j "
             f"where j.action_type='INSERT' and j.new_data->>'status'='APPLIED' and j.new_data->>'reference' like '{tag}-%' order by 1")
    ats = [float(x) for x in rows.splitlines() if x]
    ms, me = summ["measure_start_unix"], summ["measure_end_unix"]
    inwin = [t for t in ats if ms <= t <= me]
    res["applied_legs_total"] = len(ats)
    res["applied_legs_in_window"] = len(inwin)
    res["applied_legs_per_s_in_window"] = len(inwin) / summ["duration_s"]
    if ats:
        res["first_apply_unix"] = ats[0]
        res["last_apply_unix"] = ats[-1]
    if args.queued and ats:
        span = ats[-1] - ms
        res["applied_legs_per_s_to_last_apply"] = len([t for t in ats if t >= ms]) / span if span > 0 else None
        res["drain_lag_from_apply_s"] = ats[-1] - load_end
        # end-to-end latency: applied child insert time minus QUEUED parent created_at
        lag = q("select percentile_cont(0.5) within group (order by d), percentile_cont(0.95) within group (order by d), "
                "percentile_cont(0.99) within group (order by d), max(d) from (select extract(epoch from (j.timestamp at time zone current_setting('TimeZone'))) - "
                "extract(epoch from (p.created_at at time zone current_setting('TimeZone'))) as d from blnk.transaction_journal j "
                "join blnk.transactions p on p.transaction_id = j.new_data->>'parent_transaction' "
                f"where j.action_type='INSERT' and j.new_data->>'status'='APPLIED' and j.new_data->>'reference' like '{tag}-%' "
                f"and extract(epoch from (p.created_at at time zone current_setting('TimeZone'))) >= {ms} and extract(epoch from (p.created_at at time zone current_setting('TimeZone'))) <= {me}) x")
        try:
            p50, p95, p99, mx = [float(x) * 1000 for x in lag.split("|")]
            res["e2e_ms"] = {"p50": p50, "p95": p95, "p99": p99, "max": mx}
        except Exception as e:
            res["e2e_ms"] = {"error": lag}
    path = os.path.join(BASE, "runs", f"{args.build}-r{args.round}-{args.name}.json")
    json.dump(res, open(path, "w"))
    brief = {k: res[k] for k in ("build", "round", "name", "db_applied", "db_queued", "db_rejected")}
    brief.update({k: round(summ[k], 1) for k in ("ok_per_s", "p50_ms", "p95_ms", "p99_ms")})
    brief["codes"] = summ["codes"]
    brief["applied_legs_per_s_in_window"] = round(res["applied_legs_per_s_in_window"], 1)
    if args.queued:
        brief["e2e_ms"] = {k: round(v) for k, v in res.get("e2e_ms", {}).items()} if "p50" in res.get("e2e_ms", {}) else res.get("e2e_ms")
        brief["drain_lag_s"] = None if res["drain_lag_s"] is None else round(res["drain_lag_s"], 2)
        brief["applied_per_s_incl_drain"] = round(res.get("applied_per_s_incl_drain", 0), 1)
        brief["applied_per_s_during_load"] = round(res.get("applied_per_s_during_load", 0), 1)
    print(json.dumps(brief))

main()
