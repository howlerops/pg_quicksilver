import sys, hashlib
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/fan/crm2/work")
from h import conn, SPORT
sql = open("/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/fan/crm2/work/d3_activities_per_rep_week.sql").read().strip().rstrip(";")
c = conn(SPORT)
for route in ["heap", "mirror", "heap", "mirror"]:
    c.execute(f"SET quicksilver.route='{route}'")
    rows = c.execute(sql).fetchall()
    side = c.execute("select side, reason from quicksilver.last_decision()").fetchone()
    print(route, side, hashlib.sha1(repr(rows).encode()).hexdigest()[:12], len(rows), rows[:2] if route=="heap" else "")
    if route == "heap": h = rows
    else:
        diffs = [(a, b) for a, b in zip(h, rows) if a != b]
        print("  diffs", len(diffs), diffs[:3])
