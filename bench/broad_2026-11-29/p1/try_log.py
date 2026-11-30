import sys
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1")
from common import *
c = conn()
def tryx(s):
    try:
        r = c.execute(s).fetchall(); print("OK", s[:70], str(r)[:200])
    except Exception as e:
        print("ERR", s[:70], str(e)[:300]); c.rollback() if not c.autocommit else None
tryx("SELECT duckdb.raw_query($x$ SET enable_logging = true $x$)")
tryx("SELECT duckdb.raw_query($x$ SET logging_level = 'DEBUG' $x$)")
tryx("SELECT duckdb.raw_query($x$ SELECT count(*) FROM lake.public.orders $x$)")
c.execute("SET quicksilver.route='auto'")
c.execute("SELECT count(*) FROM public.orders").fetchall()
tryx("SELECT count(*) FROM duckdb.query($x$ SELECT type, message FROM duckdb_logs WHERE type IN ('QueryLog') $x$) r")
tryx("SELECT r['message'] FROM duckdb.query($x$ SELECT message FROM duckdb_logs WHERE type='QueryLog' ORDER BY timestamp DESC LIMIT 5 $x$) r")
