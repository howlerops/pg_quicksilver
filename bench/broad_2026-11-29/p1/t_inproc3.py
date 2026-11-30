import sys, json, time
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1")
import duckdb
from common import stats, pct
from duck_sql import DUCK_SQL_INPROC
CAT = "/var/lib/postgresql/prof/mirror/_ducklake/catalog.sqlite"
OUT = "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1"
def conn_attached():
    c = duckdb.connect(":memory:")
    c.execute(f"ATTACH 'ducklake:sqlite:{CAT}' AS lake (READ_ONLY)")
    return c
res = {}
c = conn_attached()
# wrapper-shaped in-process variants: same aggregate, but the scan is a subquery that selects *
variants = {
 "count_star_direct": DUCK_SQL_INPROC["Q_COUNT_STAR"],
 "count_star_select_star_subquery": 'SELECT count(*) AS count FROM (SELECT * FROM lake."public"."orders") orders',
 "count_by_status_select_star_subquery": 'SELECT status, count(*) AS count FROM (SELECT * FROM lake."public"."orders") orders GROUP BY status',
 "one_month_select_star_subquery": "SELECT count(*) AS count, sum(amount) AS sum FROM (SELECT * FROM lake.\"public\".\"orders\") orders WHERE created_at >= TIMESTAMPTZ '2025-06-01 00:00:00+00' AND created_at < TIMESTAMPTZ '2025-07-01 00:00:00+00'",
}
for name, sql in variants.items():
    c.execute(sql).fetchall()
    xs = []
    for _ in range(30):
        t0 = time.perf_counter(); c.execute(sql).fetchall(); xs.append((time.perf_counter()-t0)*1000)
    s = stats(xs)
    res[name] = {**s, "raw": xs}
    print(f"{name:40s} min={s['min']:.3f} median={s['median']:.3f} p95={s['p95']:.3f}", flush=True)
# logging: which log types exist, and the catalog/query log for one statement
c4 = conn_attached()
c4.execute("SET enable_logging = true"); c4.execute("SET logging_level = 'DEBUG'")
c4.execute("SELECT 1").fetchall()
print("log types after DEBUG:", c4.execute("SELECT type, count(*) FROM duckdb_logs GROUP BY type").fetchall(), flush=True)
for q, sql in DUCK_SQL_INPROC.items():
    c4.execute("SELECT count(*) FROM duckdb_logs").fetchall()
    n0 = c4.execute("SELECT count(*) FROM duckdb_logs").fetchone()[0]
    c4.execute(sql).fetchall()
    rows = c4.execute("SELECT type, message FROM duckdb_logs ORDER BY timestamp").fetchall()[n0:]
    kinds = {}
    for t, m in rows: kinds[t] = kinds.get(t, 0) + 1
    print(q, "new log rows by type:", kinds, flush=True)
    res[q+"|log_rows"] = kinds
    qlog = [m for t, m in rows if t == "QueryLog"]
    res[q+"|querylog"] = [m[:300] for m in qlog]
    for m in qlog: print("   ", m[:160].replace("\n"," "), flush=True)
json.dump(res, open(f"{OUT}/raw_inproc3.json", "w"), indent=1, default=str)
