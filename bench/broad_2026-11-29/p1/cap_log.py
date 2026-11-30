import sys, json
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1")
from common import *
c = conn()
c.execute("SELECT duckdb.raw_query($x$ SET enable_logging = true $x$)").fetchall()
c.execute("SELECT duckdb.raw_query($x$ SET logging_level = 'DEBUG' $x$)").fetchall()
c.execute("SET quicksilver.route='auto'")
out = {}
for q, sql in QS.items():
    c.execute("SELECT duckdb.raw_query($x$ CALL truncate_duckdb_logs() $x$)") if False else None
    n0 = c.execute("SELECT count(*) FROM duckdb.query($x$ SELECT 1 AS one FROM duckdb_logs $x$) r").fetchone()[0]
    c.execute(sql).fetchall()
    rows = c.execute("SELECT r['message'] FROM duckdb.query($x$ SELECT message, timestamp FROM duckdb_logs WHERE type='QueryLog' ORDER BY timestamp $x$) r").fetchall()
    msgs = [r[0] for r in rows]
    out[q] = msgs[-6:]
    print("==", q, "log rows total", len(msgs), flush=True)
    for m in msgs[-6:]:
        print("   ", m[:600].replace("\n", " "), flush=True)
json.dump(out, open("/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1/captured_queries_log.json", "w"), indent=1)
