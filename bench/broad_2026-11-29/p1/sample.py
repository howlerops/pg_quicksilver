import subprocess, time, os
D = "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1"
while not os.path.exists(f"{D}/loop_pid.txt"): time.sleep(0.2)
pid = open(f"{D}/loop_pid.txt").read().strip()
ok = 0
for i in range(60):
    r = subprocess.run(["gdb", "-p", pid, "-batch", "-ex", "bt"], capture_output=True, text=True, timeout=120)
    txt = r.stdout + r.stderr
    open(f"{D}/samples/s_{i:02d}.txt", "w").write(txt)
    if "#0" in txt: ok += 1
    time.sleep(0.2)
open(f"{D}/stop_loop.txt", "w").write("stop\n")
print("good samples:", ok, flush=True)
