import sys
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1")
from common import conn, QS
c = conn()
c.execute("SET quicksilver.route='auto'")
print("routed rows:", len(c.execute("SELECT date_trunc('month', o.created_at) AS month, sum(o.amount) AS revenue, count(*) AS orders FROM public.orders o JOIN public.customers c ON c.id = o.customer_id GROUP BY 1").fetchall()))
c.execute("SET quicksilver.route='heap'")
for q in [
 "SELECT * FROM duckdb.query($$SELECT database_name, type, readonly FROM duckdb_databases()$$)",
 "SELECT * FROM duckdb.query($$SELECT count(*) AS n FROM lake.\"public\".\"customers\"$$)",
 "SELECT * FROM duckdb.query($$SELECT count(*) AS n FROM lake.\"public\".\"orders\"$$)",
]:
    try:
        print(c.execute(q).fetchall()[:6])
    except Exception as e:
        print("ERR", type(e).__name__, str(e)[:300])
