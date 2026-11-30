import sys, json
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1")
from common import *
res = {}
c = conn()
print("backend pid", c.execute("SELECT pg_backend_pid()").fetchone()[0], flush=True)
# (a) SELECT 1
res["select1"] = stats(timeit(c, "SELECT 1", n=40)); res["select1"]["raw"] = None
def rec(key, xs):
    st = stats(xs); st["raw"] = xs; res[key] = st
    print(f"{key:40s} n={st['n']} min={st['min']:.3f} median={st['median']:.3f} p95={st['p95']:.3f}", flush=True)
rec("select1", timeit(c, "SELECT 1", n=40))
for q, sql in QS.items():
    c.execute("SET quicksilver.route = 'heap'")
    rec(f"{q}|b_heap", timeit(c, sql, n=30))
    c.execute("SET quicksilver.route = 'auto'")
    ex = explain_text(c, sql)
    res[f"{q}|explain_auto_first_line"] = ex.splitlines()[0] + " || " + [l for l in ex.splitlines() if "Quicksilver:" in l][0].strip()
    print(q, res[f"{q}|explain_auto_first_line"], flush=True)
    rec(f"{q}|c_routed", timeit(c, sql, n=30))
    rec(f"{q}|d_routed_prepared", timeit(c, sql, n=30, prepare=True))
json.dump(res, open("/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1/raw_pg_baselines.json", "w"), indent=1)
