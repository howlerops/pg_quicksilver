import sys
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1")
from common import conn
c = conn()
c.execute("SET quicksilver.route='heap'")
for q in [
 "SELECT * FROM duckdb.query($$SELECT database_name, schema_name, table_name FROM duckdb_tables() WHERE database_name <> 'system' LIMIT 5$$)",
 "SELECT * FROM duckdb.query($$SELECT database_name, type, readonly FROM duckdb_databases()$$)",
 "SELECT * FROM duckdb.query($$SELECT count(*) AS n FROM system.main.query('SELECT 1 AS x')$$)",
 "SELECT * FROM duckdb.query($$SELECT count(*) AS n FROM lake.public.customers$$)",
 "SELECT * FROM duckdb.query($$SELECT count(*) AS n FROM system.main.query(' SELECT * FROM lake.\"public\".\"customers\" '::text) r$$)",
]:
    try:
        print(c.execute(q).fetchall()[:6])
    except Exception as e:
        print("ERR", type(e).__name__, str(e)[:400])
