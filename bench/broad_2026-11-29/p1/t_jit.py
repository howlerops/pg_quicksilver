import sys, json
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1")
from common import conn, timeit, stats, QS, explain_text
res = {}
c = conn(); c.execute("SET quicksilver.route='auto'")
print("jit GUC:", c.execute("SHOW jit").fetchone()[0], flush=True)
for q, sql in QS.items():
    for jit in ("on", "off"):
        c.execute(f"SET jit = {jit}")
        xs = timeit(c, sql, n=30)
        s = stats(xs); s["raw"] = xs; res[f"{q}|jit_{jit}"] = s
        print(f"{q:20s} jit={jit:3s} min={s['min']:.3f} median={s['median']:.3f} p95={s['p95']:.3f}", flush=True)
c.execute("SET jit = on")
json.dump(res, open("/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1/raw_jit.json", "w"), indent=1)
