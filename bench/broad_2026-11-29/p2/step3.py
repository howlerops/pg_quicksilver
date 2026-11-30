import sys, json
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p2")
from dk import *
con, _ = attach(); con.execute("SET TimeZone='UTC'"); con.execute("SET threads=4")
con.execute(SQL_A).fetchall()  # warm
out = {}
txt = con.execute("EXPLAIN ANALYZE " + SQL_A).fetchall()
out["explain_analyze_text"] = txt[0][1]
print(txt[0][1], flush=True)
# JSON profile for per-operator timing and cardinalities
con.execute("PRAGMA enable_profiling='json'")
con.execute("PRAGMA profile_output='/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p2/step3_profile.json'")
con.execute(SQL_A).fetchall()
con.execute("PRAGMA disable_profiling")
json.dump(out, open("/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p2/step3.json", "w"), indent=1)
