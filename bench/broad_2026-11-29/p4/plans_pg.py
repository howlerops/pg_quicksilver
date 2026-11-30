import sys, json
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1")
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p4")
from common import conn
from variants import P1, P5, Q_JOIN
OUT = "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p4/pg_plans.json"
c = conn()
c.execute("SET quicksilver.route = 'auto'")
c.execute(Q_JOIN).fetchall()
c.execute("SET quicksilver.route = 'heap'")
notes = []
c.add_notice_handler(lambda n: notes.append(str(n.message_primary) if n.message_primary else str(n)))
res = {}
for k, sql in [("P1", P1), ("P5", P5)]:
    for mode in ["EXPLAIN", "EXPLAIN ANALYZE"]:
        notes.clear()
        try:
            c.execute("SELECT duckdb.raw_query($x$ " + mode + " " + sql.replace("$x$", "") + " $x$)")
            err = None
        except Exception as e:
            err = str(e)[:500]
        res[f"{k}|{mode}"] = {"error": err, "notices": list(notes)}
        print("=====", k, mode, "error=", err, "notices=", len(notes), flush=True)
        for n in notes:
            print(n[:12000], flush=True)
json.dump(res, open(OUT, "w"), indent=1)
