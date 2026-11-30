import sys, json
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1")
from common import *
from duck_sql import DUCK_SQL
CAT = "/var/lib/postgresql/prof/mirror/_ducklake/catalog.sqlite"
res = {}
def rec(key, xs):
    st = stats(xs); st["raw"] = xs; res[key] = st
    print(f"{key:44s} n={st['n']} min={st['min']:.3f} median={st['median']:.3f} p95={st['p95']:.3f}", flush=True)
c = conn()
c.execute("SET quicksilver.route='auto'")
print("pid", c.execute("SELECT pg_backend_pid()").fetchone()[0], flush=True)
# same attach the extension issues (qs_attach_lakes), then make sure it is attached
c.execute("SELECT duckdb.raw_query($x$ ATTACH IF NOT EXISTS 'ducklake:sqlite:%s' AS lake (READ_ONLY) $x$)" % CAT).fetchall()
print("threads (pg_duckdb):", c.execute("SELECT r['t'] FROM duckdb.query($x$ SELECT current_setting('threads') AS t $x$) r").fetchone()[0], flush=True)
print("duckdb.threads GUC:", c.execute("SHOW duckdb.threads").fetchone()[0], " worker_threads:", c.execute("SHOW duckdb.worker_threads").fetchone()[0], flush=True)
for q, sql in QS.items():
    # routed result for the cross-check, and the same SQL through duckdb.query
    routed_val = c.execute(sql).fetchall()
    dsql = DUCK_SQL[q]
    wrapped = f"SELECT * FROM duckdb.query($q$ {dsql} $q$)"
    duck_val = c.execute(wrapped).fetchall()
    print(q, "routed rows:", str(routed_val)[:120], "| duckdb.query rows:", str(duck_val)[:120], flush=True)
    res[q + "|check"] = {"routed": str(routed_val), "duck": str(duck_val)}
    # (c') routed, same session, for a like-for-like comparison with item 3
    rec(f"{q}|routed_same_session", timeit(c, sql, n=30))
    rec(f"{q}|duckdb_query_same_sql", timeit(c, wrapped, n=30))
# item 2: planner only
for q, sql in QS.items():
    c.execute("SET quicksilver.route='heap'")
    rec(f"{q}|explain_heap", timeit(c, "EXPLAIN " + sql, n=30))
    c.execute("SET quicksilver.route='auto'")
    rec(f"{q}|explain_routed", timeit(c, "EXPLAIN " + sql, n=30))
json.dump(res, open("/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1/raw_pg_mid.json", "w"), indent=1)
