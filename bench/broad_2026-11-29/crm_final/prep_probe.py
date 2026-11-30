import sys, psycopg
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/fan/crm2/work")
from dash import STMTS
sql = dict(STMTS)["d2.1"]
for label, kw in [("default prepare_threshold", {}), ("prepare_threshold=None", {"prepare_threshold": None})]:
    c = psycopg.connect("host=/tmp port=8361 dbname=app user=postgres", autocommit=True, **kw)
    c.execute("SET quicksilver.route='auto'")
    out = []
    for i in range(8):
        c.execute(sql).fetchall()
        out.append(c.execute("select side, left(reason,40) from quicksilver.last_decision()").fetchone()[0])
    print(label, out)
    c.close()
