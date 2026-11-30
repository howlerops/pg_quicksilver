import sys, os
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/crm/read")
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/crm/load")
from dash import STMTS, run_one
from h import conn, SPORT
c = conn(SPORT)
sql = dict(STMTS)["d1"]
for i in range(3):
    r = run_one(c, "auto", sql)
    print(i, r["side"], r["ms"], r["reason"], (r["detail"] or "")[:160], r["err"])
