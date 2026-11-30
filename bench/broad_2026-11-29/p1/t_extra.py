import sys, json, time
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1")
from common import conn, timeit, stats, QS
from duck_sql import DUCK_SQL, DUCK_SQL_INPROC
import duckdb
CAT = "/var/lib/postgresql/prof/mirror/_ducklake/catalog.sqlite"
res = {}
def rec(k, xs):
    s = stats(xs); s["raw"] = xs; res[k] = s
    print(f"{k:50s} min={s['min']:.3f} median={s['median']:.3f} p95={s['p95']:.3f}", flush=True)
c = conn()
c.execute("SET quicksilver.route='auto'")
c.execute("SELECT count(*) FROM public.orders").fetchall()  # attach
# per-statement fixed DuckDB work the extension issues (qs_duck_end sends SELECT 1 and COMMIT)
rec("pg_session: SELECT duckdb.raw_query('SELECT 1')", timeit(c, "SELECT duckdb.raw_query($x$ SELECT 1 $x$)", n=30, fetch=True))
rec("pg_session: SELECT * FROM duckdb.query('SELECT 1')", timeit(c, "SELECT * FROM duckdb.query($x$ SELECT 1 AS one $x$) r", n=30))
rec("pg_session: SELECT 1 (PostgreSQL)", timeit(c, "SELECT 1", n=30))
# wrapper shape, in-process: replace pg_duckdb's system.main.query(...) with a plain subquery of the same SELECT *
wrap_inproc = {}
for q, s in DUCK_SQL.items():
    s2 = s.replace("FROM system.main.query(' SELECT * FROM lake.\"public\".\"orders\" '::text) r", "FROM (SELECT * FROM lake.\"public\".\"orders\") r")
    assert s2 != s, q
    wrap_inproc[q] = s2
d = duckdb.connect(":memory:")
d.execute(f"ATTACH 'ducklake:sqlite:{CAT}' AS lake (READ_ONLY)")
for q, s in wrap_inproc.items():
    v = d.execute(s).fetchall()
    d.execute(s).fetchall()
    xs = []
    for _ in range(30):
        t0 = time.perf_counter(); d.execute(s).fetchall(); xs.append((time.perf_counter()-t0)*1000)
    rec(f"inproc wrapper-shape (casts + subquery) {q}", xs)
    res[f"{q}|wrapper_shape_value"] = str(v)
json.dump(res, open("/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1/raw_extra.json", "w"), indent=1, default=str)
