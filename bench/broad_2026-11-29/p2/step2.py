import sys, json
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p2")
from dk import *
import psycopg
# reference from heap answer (pg), normalized the same way
c = psycopg.connect("host=127.0.0.1 port=8301 user=postgres dbname=app", autocommit=True)
c.execute("SET TimeZone='UTC'"); c.execute("SET quicksilver.route='heap'")
rows = c.execute("SELECT date_trunc('month', o.created_at), sum(o.amount), count(*) FROM public.orders o JOIN public.customers c ON c.id = o.customer_id GROUP BY 1").fetchall()
ref = md5n(rows); print("reference (heap, normalized):", ref, flush=True)
res = {"reference": {"rows": ref[0], "md5": ref[1]}, "attach_ms": [], "variants": {}}
con, a = attach(); res["attach_ms"].append(a); print("attach ms", a, flush=True)
con.execute("SET TimeZone='UTC'")
print("threads default", con.execute("SELECT current_setting('threads')").fetchone(), flush=True)
for thr in (4, 1, 2):
    con.execute(f"SET threads={thr}")
    for name, sql in (("a_companion_bigint", SQL_A), ("b_uuid_join", SQL_B)):
        ans = md5n(con.execute(sql).fetchall())
        st = timeit(con, sql, 7)
        st["answer_rows"], st["answer_md5"], st["answer_equal"] = ans[0], ans[1], ans[1] == ref[1]
        res["variants"][f"{name}|threads={thr}"] = st
        print(f"{name:20s} thr={thr} min={st['min']:.1f} median={st['median']:.1f} equal={st['answer_equal']}", flush=True)
json.dump(res, open("/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p2/step2.json", "w"), indent=1)
