import sys, json, statistics, time
import duckdb
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1")
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p4")
from common import conn, timeit
from variants import P5, Q_JOIN
OUT = "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p4/confirm_results.json"
out = {}
c = conn(); c.execute("SET quicksilver.route='auto'")
for k, sql in [("PG_P0_routed", Q_JOIN), ("PG_P5_duckdb_query", "SELECT * FROM duckdb.query($$" + P5 + "$$)")]:
    xs = timeit(c, sql, n=7); out[k] = {"min": min(xs), "median": statistics.median(xs)}
    print(k, out[k], flush=True)
CAT = "/var/lib/postgresql/prof/mirror/_ducklake/catalog.sqlite"
con = duckdb.connect(); con.execute(f"ATTACH 'ducklake:sqlite:{CAT}' AS lake (READ_ONLY)")
con.execute("SET threads=4"); con.execute("SET TimeZone='UTC'")
for k, mem in [("IN_I1_P5_mem_default", None), ("IN_I1_P5_mem_4GB", "4GB")]:
    if mem: con.execute(f"SET memory_limit='{mem}'")
    con.execute(P5).fetchall()
    xs = []
    for _ in range(7):
        t0 = time.perf_counter(); con.execute(P5).fetchall(); xs.append((time.perf_counter()-t0)*1000)
    out[k] = {"min": min(xs), "median": statistics.median(xs), "memory_limit": con.execute("SELECT current_setting('memory_limit')").fetchone()[0]}
    print(k, out[k], flush=True)
json.dump(out, open(OUT, "w"), indent=1)
