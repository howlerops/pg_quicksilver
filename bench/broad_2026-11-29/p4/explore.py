import sys
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1")
from common import conn
c = conn()
c.execute("SET quicksilver.route='heap'")
for q in [
 "SELECT * FROM duckdb.query($$SELECT current_setting('threads') AS t, current_setting('memory_limit') AS m, current_setting('TimeZone') AS tz, version() AS v$$)",
 "SELECT * FROM duckdb.query($$SELECT count(*) AS n FROM lake.\"public\".\"customers\"$$)",
 "SELECT * FROM duckdb.query($$SELECT date_trunc('month', created_at) AS month, sum(amount) AS revenue FROM lake.\"public\".\"orders\" GROUP BY 1 ORDER BY 1 LIMIT 2$$)",
]:
    try:
        print(c.execute(q).fetchall())
    except Exception as e:
        print("ERR", type(e).__name__, str(e)[:500])
        c.execute("ROLLBACK") if c.info.transaction_status else None
