import sys, json, hashlib, statistics, time
from decimal import Decimal
from datetime import timezone
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1")
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p4")
from common import conn, timeit
from variants import P1, P2, P3, P4, P5, Q_JOIN

OUT = "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p4/pg_results.json"
def norm(rows):
    out = []
    for m, rev, o in rows:
        if getattr(m, "tzinfo", None) is not None:
            m = m.astimezone(timezone.utc)
        out.append(f"{m:%Y-%m-%d %H:%M:%S}|{Decimal(rev):.2f}|{int(o)}")
    return len(out), hashlib.md5("\n".join(sorted(out)).encode()).hexdigest()

def dq(sql):
    return "SELECT * FROM duckdb.query($$" + sql + "$$)"

c = conn()
res = {"settings": {}, "variants": {}}
c.execute("SET quicksilver.route = 'auto'")
# routed run first: attaches the lake in this backend so duckdb.query can see it
c.execute(Q_JOIN).fetchall()
def S(q):
    return c.execute(q).fetchall()
res["settings"]["duckdb_threads_memory_tz_version"] = S("SELECT * FROM duckdb.query($$SELECT current_setting('threads') AS threads, current_setting('memory_limit') AS memory_limit, current_setting('TimeZone') AS tz, version() AS duckdb_version$$)")[0]
res["settings"]["pg_TimeZone"] = S("SHOW TimeZone")[0][0]
res["settings"]["quicksilver.route"] = S("SHOW quicksilver.route")[0][0]
res["settings"]["duckdb.confined_file_access"] = S("SHOW duckdb.confined_file_access")[0][0]
res["settings"]["duckdb.allowed_directories"] = S("SHOW duckdb.allowed_directories")[0][0]
res["settings"]["lake_visible_in_duckdb_query"] = S("SELECT * FROM duckdb.query($$SELECT database_name, type, readonly FROM duckdb_databases() WHERE database_name='lake'$$)")
print("settings", res["settings"], flush=True)

def run(key, sql, route, n=7):
    c.execute(f"SET quicksilver.route = '{route}'")
    xs = timeit(c, sql, n=n)
    rows = c.execute(sql).fetchall()
    cnt, md5 = norm(rows) if len(rows[0]) == 3 else (len(rows), None)
    st = {"min": min(xs), "median": statistics.median(xs), "raw": xs, "rows": len(rows), "row_md5": md5}
    res["variants"][key] = st
    print(f"{key:28s} min={st['min']:9.2f} median={st['median']:9.2f} rows={st['rows']} md5={md5}", flush=True)
    json.dump(res, open(OUT, "w"), indent=1, default=str)
    return st

run("P0_routed", Q_JOIN, "auto")
c.execute("SET quicksilver.route = 'auto'")
res["settings"]["P0_explain_first_lines"] = [r[0] for r in c.execute("EXPLAIN " + Q_JOIN).fetchall()][:3]
print(res["settings"]["P0_explain_first_lines"], flush=True)
run("P1_captured_duckdb_query", dq(P1), "heap")
run("P2_direct_ref_all_cols", dq(P2), "heap")
run("P3_direct_ref_needed_cols", dq(P3), "heap")
run("P4_direct_ref_no_casts", dq(P4), "heap")
run("P5_minimal_handwritten", dq(P5), "heap")
# result conversion: P5 with count(*) wrapped around it
st = run("P5_wrapped_count", "SELECT count(*) FROM (" + dq(P5) + ") x", "heap")
st = run("P5_plain_again", dq(P5), "heap")

# plans
plans = {}
for k, sql in [("P1", P1), ("P5", P5)]:
    plans[k + "_explain_analyze"] = [r[0] for r in c.execute("SELECT * FROM duckdb.query($$EXPLAIN ANALYZE " + sql + "$$)").fetchall()] if False else None
    try:
        rows = c.execute("SELECT * FROM duckdb.query($$EXPLAIN ANALYZE " + sql + "$$)").fetchall()
        plans[k + "_explain_analyze"] = ["\n".join(str(x) for x in r) for r in rows]
    except Exception as e:
        plans[k + "_explain_analyze"] = "ERR " + str(e)[:400]
    try:
        rows = c.execute("SELECT * FROM duckdb.query($$EXPLAIN " + sql + "$$)").fetchall()
        plans[k + "_explain"] = ["\n".join(str(x) for x in r) for r in rows]
    except Exception as e:
        plans[k + "_explain"] = "ERR " + str(e)[:400]
res["plans"] = plans
json.dump(res, open(OUT, "w"), indent=1, default=str)
print("done", flush=True)
