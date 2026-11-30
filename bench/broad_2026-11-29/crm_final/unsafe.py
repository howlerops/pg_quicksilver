import sys, json
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/fan/crm2/work")
from h import conn, SPORT
from dash import STMTS
c = conn(SPORT)
out = {}
for name, sql in STMTS:
    rows = c.execute("SELECT * FROM quicksilver.unsafe_constructs($q$" + sql.rstrip().rstrip(";") + "$q$)").fetchall()
    cols = [d.name for d in c.execute("SELECT * FROM quicksilver.unsafe_constructs($q$SELECT 1$q$) LIMIT 0").description]
    out[name] = [dict(zip(cols, r)) for r in rows]
    print(name, len(rows), "rows; cols", cols)
    for r in rows:
        print("   ", r)
json.dump(out, open(sys.argv[1], "w"), indent=1, default=str)
