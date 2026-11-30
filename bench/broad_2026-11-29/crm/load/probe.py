"""Commit-to-visible lag, adapted from bench/owed_live_2026-11-28/lag.py to the CRM cluster.
One INSERT into crm.tags per probe (every 100 ms) on the primary (:8360), autocommit; the standby (:8361,
quicksilver.route = auto) is polled every 5 ms for count(*) of probe rows. crm.tags is a mirrored table that the
pgbench mix never writes, so the count of its probe rows is the only signal (the history/activities tables
move under load and would need an unambiguous marker).
Lag of probe i = (first poll that shows count >= base + i + 1) - (time the commit returned on the primary).
usage: probe.py OUT.json LABEL SECONDS"""
import json, os, statistics, sys, threading, time, uuid
from h import *
ROUTE = os.environ.get('PROBE_ROUTE', 'mirror')  # 'auto' picks heap for these small tag counts (planner), so mirror is forced

out, label, secs = sys.argv[1], sys.argv[2], float(sys.argv[3])
P = conn(PPORT)
S = conn(SPORT)
S.execute(f"SET quicksilver.route = '{ROUTE}'")
plan = S.execute("EXPLAIN SELECT count(*) FROM crm.tags WHERE name LIKE 'probe-%'").fetchall()
plan_txt = " | ".join(r[0] for r in plan)
base = S.execute("SELECT count(*) FROM crm.tags WHERE name LIKE 'probe-%'").fetchone()[0]
tag = label.replace(" ", "_")
commit_end, samples = [], []
stop = threading.Event()


route_marks = []  # one entry per 100 polls: True if EXPLAIN says this poll's query is served by the mirror


def reader():
    k = 0
    while not stop.is_set():
        t = time.perf_counter()
        try:
            n = S.execute("SELECT count(*) FROM crm.tags WHERE name LIKE 'probe-%'").fetchone()[0]
            samples.append((t, n))
        except Exception as e:
            samples.append((t, -1))
        k += 1
        if k % 100 == 0:
            txt = " ".join(r[0] for r in S.execute("EXPLAIN SELECT count(*) FROM crm.tags WHERE name LIKE 'probe-%'").fetchall())
            route_marks.append("Quicksilver: mirror" in txt)
        time.sleep(0.005)


th = threading.Thread(target=reader, daemon=True)
th.start()
end = time.perf_counter() + secs
i = 0
while time.perf_counter() < end:
    P.execute("INSERT INTO crm.tags (name) VALUES (%s)", (f"probe-{tag}-{i}-{uuid.uuid4().hex[:8]}",))
    commit_end.append(time.perf_counter())
    i += 1
    time.sleep(0.1)
# let the last probes arrive (up to 10 s), then stop the poller
deadline = time.perf_counter() + 10
while time.perf_counter() < deadline and samples and samples[-1][1] < base + len(commit_end):
    time.sleep(0.1)
stop.set()
th.join()
lags, not_visible, j = [], 0, 0
for k, ct in enumerate(commit_end):
    want = base + k + 1
    while j < len(samples) and samples[j][1] < want:
        j += 1
    if j >= len(samples):
        not_visible += 1
        continue
    lags.append((samples[j][0] - ct) * 1000)
lags_sorted = sorted(lags)


def pct(p):
    return round(lags_sorted[int(p * (len(lags_sorted) - 1))], 1) if lags_sorted else None


res = {"label": label, "route": ROUTE, "polls_route_sampled": len(route_marks), "share_polls_served_by_mirror": round(sum(route_marks) / len(route_marks), 3) if route_marks else None, "plan_routed": "Quicksilver: mirror" in plan_txt, "plan": plan_txt[:200],
       "probes": len(commit_end), "seen": len(lags), "not_visible_at_end": not_visible,
       "over_5s": sum(1 for x in lags if x > 5000) + not_visible,
       "median_ms": round(statistics.median(lags), 1) if lags else None,
       "p95_ms": pct(0.95), "p99_ms": pct(0.99), "max_ms": pct(1.0), "min_ms": pct(0.0)}
json.dump(res, open(out, "w"), indent=1)
print(json.dumps(res))
