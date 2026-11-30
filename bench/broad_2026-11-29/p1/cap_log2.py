import sys, json
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1")
from common import *
c = conn()
c.execute("SET quicksilver.route='auto'")
res = {}
for q, sql in QS.items():
    c.execute("SELECT duckdb.raw_query($x$ SET enable_logging = true $x$)").fetchall()
    c.execute(sql).fetchall()
    rows = c.execute("SELECT r['message'] FROM duckdb.query($x$ SELECT message, timestamp FROM duckdb_logs WHERE type='QueryLog' ORDER BY timestamp $x$) r").fetchall()
    msgs = [r[0] for r in rows]
    # the statement that scans the lake for the user query: mention of lake.public.orders or a projection of orders
    main = [m for m in msgs if ('lake' in m and 'public' in m and 'orders' in m and 'ducklake_' not in m and 'duckdb_logs' not in m)]
    res[q] = {"n_querylog_rows_total": len(msgs), "matching_main_statements": main}
    print("==", q, "total querylog rows:", len(msgs), "main-matches:", len(main), flush=True)
    for m in main:
        print("---- BEGIN\n" + m + "\n---- END", flush=True)
json.dump(res, open("/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1/captured_queries_log.json", "w"), indent=1)
