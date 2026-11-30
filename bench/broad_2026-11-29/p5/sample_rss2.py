# usage: sample_rss2.py ROOT_PID OUT_JSONL STOPFILE MAX_SECONDS -- appends one line per sample; stops at STOPFILE or when ROOT_PID exits
import os, sys, time, json
root, out, stopf, maxs = int(sys.argv[1]), sys.argv[2], sys.argv[3], float(sys.argv[4])
def tree(root):
    kids = {}
    for p in os.listdir('/proc'):
        if not p.isdigit(): continue
        try:
            st = open(f'/proc/{p}/stat').read().rsplit(')', 1)[1].split()
            kids.setdefault(int(st[1]), []).append(int(p))
        except Exception: pass
    seen, stack = [], [root]
    while stack:
        x = stack.pop(); seen.append(x); stack += kids.get(x, [])
    return seen
def rss(pid):
    try:
        for line in open(f'/proc/{pid}/status'):
            if line.startswith('VmRSS:'): return int(line.split()[1])
    except Exception: pass
    return 0
t0 = time.time(); peak = 0
with open(out, 'a') as f:
    while time.time() - t0 < maxs and not os.path.exists(stopf) and os.path.exists(f'/proc/{root}'):
        pids = tree(root); tot = sum(rss(p) for p in pids); peak = max(peak, tot)
        f.write(json.dumps({'t': round(time.time() - t0, 2), 'rss_kb': tot, 'procs': len(pids), 'peak_kb': peak}) + '\n'); f.flush()
        time.sleep(0.25)
