import sys, json, hashlib, statistics, time
from decimal import Decimal
from datetime import timezone
import duckdb
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p4")
from variants import P2, P3, P5
CAT = "/var/lib/postgresql/prof/mirror/_ducklake/catalog.sqlite"
OUT = "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p4/inproc_results.json"
def norm(rows):
    out = []
    for m, rev, o in rows:
        if getattr(m, "tzinfo", None) is not None:
            m = m.astimezone(timezone.utc)
        out.append(f"{m:%Y-%m-%d %H:%M:%S}|{Decimal(rev):.2f}|{int(o)}")
    return len(out), hashlib.md5("\n".join(sorted(out)).encode()).hexdigest()
con = duckdb.connect()
con.execute(f"ATTACH 'ducklake:sqlite:{CAT}' AS lake (READ_ONLY)")
con.execute("SET threads=4"); con.execute("SET TimeZone='UTC'")
res = {"settings": {
  "threads": con.execute("SELECT current_setting('threads')").fetchone()[0],
  "memory_limit": con.execute("SELECT current_setting('memory_limit')").fetchone()[0],
  "TimeZone": con.execute("SELECT current_setting('TimeZone')").fetchone()[0],
  "version": duckdb.__version__}, "variants": {}}
print(res["settings"], flush=True)
def run(key, sql, n=7):
    con.execute(sql).fetchall()
    xs = []
    for _ in range(n):
        t0 = time.perf_counter(); con.execute(sql).fetchall(); xs.append((time.perf_counter()-t0)*1000)
    rows = con.execute(sql).fetchall()
    cnt, md5 = norm(rows)
    st = {"min": min(xs), "median": statistics.median(xs), "raw": xs, "rows": cnt, "row_md5": md5}
    res["variants"][key] = st
    print(f"{key:28s} min={st['min']:9.2f} median={st['median']:9.2f} rows={cnt} md5={md5}", flush=True)
    json.dump(res, open(OUT, "w"), indent=1)
run("I1_P5_text", P5)
run("I2_P3_text", P3)
run("I3_P2_text", P2)
