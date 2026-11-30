import sys, json
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p3")
import bench
from bench import *
con = duckdb.connect()
con.execute(f"ATTACH 'ducklake:sqlite:{CAT}' AS lake (READ_ONLY)")
con.execute("SET threads=4"); con.execute("SET TimeZone='UTC'")
out = {}
inner15 = c15(MIN15)
for name, sql in (("B0", B0), ("C1_15min", C1_15)):
    con.execute(sql).fetchall()  # warm
    txt = con.execute("EXPLAIN ANALYZE " + sql).fetchall()[0][1]
    out[name] = txt
    print("=====", name, flush=True); print(txt, flush=True)
n_groups = con.execute(f"SELECT count(*) FROM ({inner15})").fetchall()[0][0]
out["inner_15min_groups"] = n_groups
print("inner 15-min groups:", n_groups, flush=True)
out["tz_sanity"] = {}
for zone in ("UTC", "America/New_York"):
    con.execute(f"SET TimeZone='{zone}'")
    out["tz_sanity"][zone] = con.execute(f"SELECT count(*), min(date_trunc('month', created_at))::VARCHAR FROM {M} WHERE created_at >= TIMESTAMPTZ '2025-01-01 00:00+00' AND created_at < TIMESTAMPTZ '2025-02-01 00:00+00'").fetchall()
con.execute("SET TimeZone='UTC'")
print(out["tz_sanity"], flush=True)
json.dump(out, open(f"{P3}/explain.json", "w"), indent=1, default=str)
