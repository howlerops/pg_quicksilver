import sys, time, os
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1")
from common import conn, QS
D = "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1"
c = conn()
c.execute("SET quicksilver.route='auto'")
pid = c.execute("SELECT pg_backend_pid()").fetchone()[0]
open(f"{D}/loop_pid.txt", "w").write(str(pid))
sql = QS["Q_COUNT_STAR"]
t0 = time.time(); i = 0
while not os.path.exists(f"{D}/stop_loop.txt") and i < 50000:
    c.execute(sql).fetchall(); i += 1
open(f"{D}/loop_done.txt", "w").write(f"pid={pid} elapsed={time.time()-t0:.1f}s iterations={i}\n")
