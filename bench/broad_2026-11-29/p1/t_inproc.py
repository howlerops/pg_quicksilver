import sys, json, time, os, statistics
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1")
import duckdb
from common import stats, pct
from duck_sql import DUCK_SQL_INPROC
CAT = "/var/lib/postgresql/prof/mirror/_ducklake/catalog.sqlite"
DATA = "/var/lib/postgresql/prof/mirror/_ducklake/data"
OUT = "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1"
res = {}
def run_timed(con, sql, n=30):
    t0 = time.perf_counter(); first = con.execute(sql).fetchall(); t_first = (time.perf_counter() - t0) * 1000
    xs = []
    for _ in range(n):
        t0 = time.perf_counter(); con.execute(sql).fetchall(); xs.append((time.perf_counter() - t0) * 1000)
    return t_first, xs, first
con = duckdb.connect(":memory:")
print("duckdb", duckdb.__version__, "default threads", con.execute("SELECT current_setting('threads')").fetchone()[0], flush=True)
t0 = time.perf_counter()
con.execute(f"INSTALL ducklake; LOAD ducklake;") if False else None
con.execute(f"ATTACH 'ducklake:sqlite:{CAT}' AS lake (READ_ONLY)")
print("attach ms", round((time.perf_counter()-t0)*1000,3), flush=True)
con.execute("SET threads = 4") if False else None
for q, sql in DUCK_SQL_INPROC.items():
    # first statement after attach, in a fresh connection each time, then 30 repeats
    c2 = duckdb.connect(":memory:")
    c2.execute(f"ATTACH 'ducklake:sqlite:{CAT}' AS lake (READ_ONLY)")
    tf, xs, val = run_timed(c2, sql, n=30)
    res[q] = {"first_after_attach_ms": tf, **{k: v for k, v in stats(xs).items()}, "raw": xs, "value": str(val)}
    print(f"{q:20s} first={tf:.3f} n={len(xs)} min={min(xs):.3f} median={statistics.median(xs):.3f} p95={pct(xs,0.95):.3f} value={val}", flush=True)
    c2.close()
# same connection, repeated statements (no re-attach): already covered by run_timed on c2
# profiling: one run per query with JSON profiling written to a file
for q, sql in DUCK_SQL_INPROC.items():
    c3 = duckdb.connect(":memory:")
    c3.execute(f"ATTACH 'ducklake:sqlite:{CAT}' AS lake (READ_ONLY)")
    c3.execute(sql).fetchall()  # warm
    pf = f"{OUT}/prof_{q}.json"
    c3.execute("PRAGMA enable_profiling='json'")
    c3.execute(f"PRAGMA profiling_output='{pf}'")
    c3.execute(sql).fetchall()
    c3.execute("PRAGMA disable_profiling")
    try:
        d = json.load(open(pf))
        keep = {k: d[k] for k in d if k not in ("children",) and not isinstance(d[k], (list, dict))}
        print(q, "profile scalars:", keep, flush=True)
        res[q+"|profile"] = keep
    except Exception as e:
        print(q, "profile read error", e, open(pf).read()[:300] if os.path.exists(pf) else "no file", flush=True)
    c3.close()
json.dump(res, open(f"{OUT}/raw_inproc.json", "w"), indent=1, default=str)
