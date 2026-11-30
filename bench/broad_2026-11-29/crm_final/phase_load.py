"""Phase B (steady writes) and phase C (staleness) driver.
Starts the sampler and the rate-limited pgbench mix (pgb.sh B 16 720 2000, 12 minutes), waits 30 s, then for each
setting runs every dashboard statement 5 times under route=auto on one persistent connection; then heap under load
(3 runs per statement); then phase C (two sessions, every 2 s for 120 s, max_lag 16MB). Output: read/B.jsonl,
read/B_summary.json, read/C.jsonl, read/C_summary.json. Stops pgbench by pid only if it is still running at the end."""
import json, os, signal, statistics, subprocess, sys, time
D = "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/fan/crm2/work"
from collections import Counter
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from dash import STMTS, run_one, median, set_route  # noqa
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/fan/crm2/work")
from h import conn, SPORT  # noqa

ROOT = D + "/bc"
READ = os.path.join(ROOT, "read")
LOAD = D

SETTINGS = [
    ("i_defaults", []),
    ("ii_max_lag_1MB", ["SET quicksilver.max_lag = '1MB'"]),
    ("iii_max_lag_16MB", ["SET quicksilver.max_lag = '16MB'"]),
    ("iv_max_lag_256MB", ["SET quicksilver.max_lag = '256MB'"]),
    ("v_defaults_wait_500ms", ["SET quicksilver.freshness_wait = '500ms'"]),
    ("vi_max_lag_16MB_wait_500ms", ["SET quicksilver.max_lag = '16MB'", "SET quicksilver.freshness_wait = '500ms'"]),
]


def log(msg):
    print(time.strftime("%H:%M:%S"), msg, flush=True)


def apply_setting(c, stmts):
    c.execute("RESET quicksilver.max_lag")
    c.execute("RESET quicksilver.freshness_wait")
    for s in stmts:
        c.execute(s)


def summarize(runs):
    n = len(runs)
    mir = [r for r in runs if r["side"] == "mirror"]
    hp = [r for r in runs if r["side"] == "heap"]
    reasons = Counter((r["side"], (r["reason"] or r["err"] or "")[:160]) for r in runs)
    return {
        "n": n,
        "pct_mirror": round(100.0 * len(mir) / n, 1) if n else None,
        "median_ms_mirror": median([r["ms"] for r in mir]),
        "median_ms_heap": median([r["ms"] for r in hp]),
        "median_ms_all": median([r["ms"] for r in runs]),
        "errors": sum(1 for r in runs if r["err"]),
        "top_reasons": [[k[0], k[1], v] for k, v in reasons.most_common(6)],
    }


pg_proc = None
samp = None
B = open(os.path.join(READ, "B.jsonl"), "w", buffering=1)
summary = {}

# sampler: 5 s, sidecar side on, until read/B_stop exists
stop_b = os.path.join(READ, "B_stop")
if os.path.exists(stop_b):
    os.remove(stop_b)
samp = subprocess.Popen([sys.executable, os.path.join(LOAD, "sampler.py"), os.path.join(READ, "B_samples.jsonl"),
                         stop_b, "5", "1"], stdout=subprocess.DEVNULL, stderr=open(os.path.join(READ, "B_sampler.err"), "w"))
pgb_t0 = time.time()
pg_proc = subprocess.Popen(["bash", os.path.join(LOAD, "pgb.sh"), "B", "16", "720", "2000"],
                           stdout=open(os.path.join(READ, "B_pgb_wrapper.out"), "w"), stderr=subprocess.STDOUT,
                           start_new_session=True)
log(f"pgbench started pid {pg_proc.pid}")
time.sleep(30)
log("warm-up done")

for label, stmts in SETTINGS:
    c = conn(SPORT)
    apply_setting(c, stmts)
    runs_all = []
    for name, sql in STMTS:
        for i in range(5):
            r = run_one(c, "auto", sql)
            r.update({"setting": label, "stmt": name, "i": i, "phase": "B_auto"})
            B.write(json.dumps(r) + "\n")
            runs_all.append(r)
    summary[label] = summarize(runs_all)
    log(f"{label}: {summary[label]['pct_mirror']}% mirror, median mirror {summary[label]['median_ms_mirror']} ms, "
        f"heap {summary[label]['median_ms_heap']} ms")
    c.close()

# heap under load, once (3 runs per statement)
c = conn(SPORT)
heap_runs = []
for name, sql in STMTS:
    for i in range(3):
        r = run_one(c, "heap", sql)
        r.update({"setting": "heap_under_load", "stmt": name, "i": i, "phase": "B_heap"})
        B.write(json.dumps(r) + "\n")
        heap_runs.append(r)
summary["heap_under_load"] = summarize(heap_runs)
log(f"heap under load median {summary['heap_under_load']['median_ms_all']} ms")
c.close()

# phase C: two sessions, max_lag 16MB, every 2 s for 120 s. Heap session first, then the auto session, back to back.
def q_dec(c, route):
    set_route(c, route)
    t = time.perf_counter()
    row = c.execute(Q).fetchone()
    ms = (time.perf_counter() - t) * 1000.0
    side, reason = c.execute("SELECT side, reason FROM quicksilver.last_decision()").fetchone()
    return row, round(ms, 2), side, reason


Q = "SELECT count(*), max(changed_at) FROM crm.opportunity_stage_history"
C = open(os.path.join(READ, "C.jsonl"), "w", buffering=1)
hc = conn(SPORT)
ac = conn(SPORT)
apply_setting(hc, [])
apply_setting(ac, ["SET quicksilver.max_lag = '16MB'"])
t0 = time.time()
k = 0
while time.time() - t0 < 120:
    tick = time.time()
    try:
        (hcnt, hmax), hms, hside, hreason = q_dec(hc, "heap")
        (acnt, amax), ams, aside, areason = q_dec(ac, "auto")
        rec = {"k": k, "t": round(time.time() - t0, 2),
               "heap_count": hcnt, "heap_max": str(hmax), "heap_ms": hms, "heap_side": hside,
               "auto_count": acnt, "auto_max": str(amax), "auto_ms": ams, "auto_side": aside, "auto_reason": areason}
    except Exception as e:
        rec = {"k": k, "t": round(time.time() - t0, 2), "err": str(e).strip()[:300]}
        hc = conn(SPORT); ac = conn(SPORT)
        apply_setting(hc, []); apply_setting(ac, ["SET quicksilver.max_lag = '16MB'"])
    C.write(json.dumps(rec) + "\n")
    k += 1
    time.sleep(max(0.0, 2.0 - (time.time() - tick)))
C.close()
log(f"phase C: {k} ticks")
hc.close()
ac.close()


# phase C2: DEFAULT strict freshness, 2 minutes. Heap count read first, then the routed count (auto, defaults).
STRICT = open(os.path.join(READ, "C_strict.jsonl"), "w", buffering=1)
sc = conn(SPORT)
apply_setting(sc, [])
hc2 = conn(SPORT)
apply_setting(hc2, [])
t1 = time.time(); k2 = 0
while time.time() - t1 < 120:
    tick = time.time()
    try:
        (hc_cnt, hc_max), hms2, hside2, hreason2 = q_dec(hc2, "heap")
        (ac_cnt, ac_max), ams2, aside2, areason2 = q_dec(sc, "auto")
        rec = {"k": k2, "t": round(time.time() - t1, 2), "heap_before_count": hc_cnt, "heap_before_max": str(hc_max),
               "routed_count": ac_cnt, "routed_max": str(ac_max), "routed_side": aside2, "routed_reason": areason2,
               "heap_ms": hms2, "routed_ms": ams2, "violation": ac_cnt < hc_cnt}
    except Exception as e:
        rec = {"k": k2, "t": round(time.time() - t1, 2), "err": str(e).strip()[:300]}
        hc2 = conn(SPORT); sc = conn(SPORT)
        apply_setting(hc2, []); apply_setting(sc, [])
    STRICT.write(json.dumps(rec) + "\n")
    k2 += 1
    time.sleep(max(0.0, 2.0 - (time.time() - tick)))
STRICT.close()
log(f"phase C2 (strict): {k2} ticks")
sc.close(); hc2.close()

# stop pgbench if it is still running (by pid: the wrapper's session)
rc = pg_proc.poll()
log(f"pgb.sh rc before wait: {rc}")
try:
    pg_proc.wait(timeout=max(1, 720 - (time.time() - pgb_t0)) + 60)
except subprocess.TimeoutExpired:
    os.kill(pg_proc.pid, signal.SIGINT)
    log("pgb.sh still running at end; SIGINT sent to its session")
    pg_proc.wait(timeout=120)
log(f"pgb.sh finished rc={pg_proc.returncode} after {round(time.time() - pgb_t0)} s")
open(stop_b, "w").close()
samp.wait(timeout=60)

json.dump(summary, open(os.path.join(READ, "B_summary.json"), "w"), indent=1)
B.close()
log("DONE phase B and C")
