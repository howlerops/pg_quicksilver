"""usage: verify.py LABEL OUT.json  - per mirrored table: heap count vs routed (mirror) count on the standby,
EXPLAIN route line for the mirror run, and sum(amount)/sum(lead_score) where asked. Waits for the standby to reach
the primary's current LSN first (up to 120 s) so the heap side is not behind."""
import json, sys, time
from h import *
label, out = sys.argv[1], sys.argv[2]
P = conn(PPORT); S = conn(SPORT)
want = P.execute("SELECT pg_current_wal_lsn()::text").fetchone()[0]
t0 = time.time()
while time.time() - t0 < 120:
    if S.execute("SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn", (want,)).fetchone()[0]:
        break
    time.sleep(0.5)
res = {"label": label, "primary_lsn": want, "standby_caught_up_s": round(time.time() - t0, 1), "tables": {}}
def run(route, sql):
    S.execute(f"SET quicksilver.route = '{route}'")
    return S.execute(sql).fetchone()[0]
for tbl in MIRROR_TABLES:
    r = {}
    r["heap_count"] = run("heap", f"SELECT count(*) FROM {tbl}")
    try:
        r["mirror_count"] = run("mirror", f"SELECT count(*) FROM {tbl}")
    except Exception as e:
        r["mirror_count"] = None; r["mirror_error"] = str(e).strip()[:300]
    S.execute("SET quicksilver.route = 'mirror'")
    try:
        plan = " | ".join(x[0] for x in S.execute(f"EXPLAIN SELECT count(*) FROM {tbl}").fetchall())
    except Exception as e:
        plan = "EXPLAIN error: " + str(e).strip()[:300]
    r["explain"] = plan[:400]
    r["route_mirror"] = "Quicksilver: mirror" in plan
    r["equal"] = (r["heap_count"] == r.get("mirror_count"))
    res["tables"][tbl] = r
for tbl, col in [("crm.opportunities", "amount"), ("crm.contacts", "lead_score")]:
    try:
        h = run("heap", f"SELECT sum({col})::text FROM {tbl}")
        m = run("mirror", f"SELECT sum({col})::text FROM {tbl}")
        res["tables"][tbl][f"sum_{col}"] = {"heap": h, "mirror": m, "equal": h == m}
    except Exception as e:
        res["tables"][tbl][f"sum_{col}_error"] = str(e).strip()[:300]
res["all_equal"] = all(v["equal"] for v in res["tables"].values())
json.dump(res, open(out, "w"), indent=1)
print(json.dumps(res, indent=1))
