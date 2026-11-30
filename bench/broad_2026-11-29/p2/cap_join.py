import sys, json
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1")
from common import conn
Q = "SELECT date_trunc('month', o.created_at) AS month, sum(o.amount) AS revenue, count(*) AS orders FROM public.orders o JOIN public.customers c ON c.id = o.customer_id GROUP BY 1"
c = conn()
c.execute("SET quicksilver.route='auto'")
c.execute("SELECT duckdb.raw_query($x$ SET enable_logging = true $x$)").fetchall()
c.execute("SELECT duckdb.raw_query($x$ SET logging_level = 'DEBUG' $x$)").fetchall()
c.execute(Q).fetchall()
rows = c.execute("SELECT r['message'] FROM duckdb.query($x$ SELECT message, timestamp FROM duckdb_logs WHERE type='QueryLog' ORDER BY timestamp $x$) r").fetchall()
msgs = [r[0] for r in rows]
main = [m for m in msgs if 'lake' in m and 'orders' in m and 'ducklake_' not in m and 'duckdb_logs' not in m]
print("querylog rows", len(msgs), "main", len(main))
for m in main:
    print("----BEGIN\n" + m + "\n----END")
json.dump({"querylog_total": len(msgs), "main": main}, open("captured_join.json", "w"), indent=1)
