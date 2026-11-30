import sys, json, hashlib
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1")
from common import conn, timeit, stats, explain_text
OUT = "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p2/step1.json"
Q = "SELECT date_trunc('month', o.created_at) AS month, sum(o.amount) AS revenue, count(*) AS orders FROM public.orders o JOIN public.customers c ON c.id = o.customer_id GROUP BY 1"
def md5rows(c, sql):
    rows = c.execute(sql).fetchall()
    return len(rows), hashlib.md5("\n".join(sorted(repr(r) for r in rows)).encode()).hexdigest()
res = {"sql": Q}
c = conn()
c.execute("SET quicksilver.route = 'heap'")
n, ref = md5rows(c, Q)
res["reference"] = {"rows": n, "md5": ref}
print("reference heap rows", n, ref, flush=True)
def rec(key, xs):
    st = stats(xs); st["raw"] = xs; res[key] = st
    print(f"{key:28s} min={st['min']:.3f} median={st['median']:.3f}", flush=True)
c.execute("SET quicksilver.route = 'heap'")
rec("1_heap", timeit(c, Q, n=7))
c.execute("SET quicksilver.route = 'auto'")
ex = explain_text(c, Q)
res["explain_auto"] = ex
print(ex, flush=True)
n2, h2 = md5rows(c, Q)
res["routed_answer"] = {"rows": n2, "md5": h2, "equal": h2 == ref}
rec("1_routed", timeit(c, Q, n=7))
json.dump(res, open(OUT, "w"), indent=1)
print("routed equal:", h2 == ref)
