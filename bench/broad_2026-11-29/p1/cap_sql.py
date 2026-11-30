import subprocess, time, sys
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1")
from common import *
c = conn()
pid = c.execute("SELECT pg_backend_pid()").fetchone()[0]
c.execute("SET quicksilver.route='auto'")
for q, sql in QS.items():
    g = subprocess.Popen(["gdb", "-p", str(pid), "-batch", "-x", "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1/gdb_parse.gdb"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    time.sleep(3)
    c.execute(sql).fetchall()
    try:
        out, _ = g.communicate(timeout=60)
    except subprocess.TimeoutExpired:
        g.kill(); out = "TIMEOUT"
    print("==", q, flush=True)
    print(out[-1500:], flush=True)
