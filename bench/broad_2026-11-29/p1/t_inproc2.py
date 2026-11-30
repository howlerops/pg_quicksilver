import sys, json, time
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1")
import duckdb
from common import stats, pct
from duck_sql import DUCK_SQL_INPROC
CAT = "/var/lib/postgresql/prof/mirror/_ducklake/catalog.sqlite"
OUT = "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1"
res = {}
def conn_attached():
    c = duckdb.connect(":memory:")
    c.execute(f"ATTACH 'ducklake:sqlite:{CAT}' AS lake (READ_ONLY)")
    return c
c = conn_attached()
# planning-only proxy: EXPLAIN (no execution), repeated, same connection
for q, sql in DUCK_SQL_INPROC.items():
    c.execute("EXPLAIN " + sql).fetchall()
    xs = []
    for _ in range(30):
        t0 = time.perf_counter(); c.execute("EXPLAIN " + sql).fetchall(); xs.append((time.perf_counter()-t0)*1000)
    res[q+"|explain_only_inproc"] = {**stats(xs), "raw": xs}
    print(q, "EXPLAIN only median", round(stats(xs)["median"],3), "min", round(stats(xs)["min"],3), flush=True)
# EXPLAIN ANALYZE text once per query (fresh connection so the catalog load is included once in the first call only)
for q, sql in DUCK_SQL_INPROC.items():
    c2 = conn_attached()
    c2.execute("EXPLAIN ANALYZE " + sql).fetchall()
    txt = "\n".join(r[1] for r in c2.execute("EXPLAIN ANALYZE " + sql).fetchall())
    res[q+"|explain_analyze"] = txt
    print("=====", q, "\n", txt[:2500], flush=True)
    c2.close()
# file opens and row groups via DuckDB logging (FileSystem log type), fresh connection per query
for q, sql in DUCK_SQL_INPROC.items():
    c3 = conn_attached()
    c3.execute("SET enable_logging = true"); c3.execute("SET logging_level = 'DEBUG'")
    c3.execute("SELECT count(*) FROM duckdb_logs").fetchall()
    c3.execute(sql).fetchall()
    rows = c3.execute("SELECT type, message FROM duckdb_logs WHERE type IN ('FileSystem','ducklake','DuckLake','Parquet') ORDER BY timestamp").fetchall()
    types = {}
    for t, m in rows: types[t] = types.get(t, 0) + 1
    opens = [m for t, m in rows if 'open' in m.lower()]
    res[q+"|logs"] = {"type_counts": types, "open_lines": len(opens), "sample": [m[:200] for m in rows[:12]]}
    print(q, "log types:", types, "open-like:", len(opens), flush=True)
    c3.close()
json.dump(res, open(f"{OUT}/raw_inproc2.json", "w"), indent=1, default=str)
