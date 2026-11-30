# usage: sample_rss.py ROOT_PID OUT_JSON SECONDS  -- samples RSS of ROOT_PID and descendants
import os, sys, time, json
root, out, secs = int(sys.argv[1]), sys.argv[2], float(sys.argv[3])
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
samples, peak, t0 = [], 0, time.time()
while time.time() - t0 < secs:
    pids = tree(root)
    tot = sum(rss(p) for p in pids)
    peak = max(peak, tot)
    samples.append([round(time.time() - t0, 1), tot, len(pids)])
    if not os.path.exists(f'/proc/{root}'): break
    time.sleep(0.5)
json.dump({'peak_rss_kb': peak, 'samples': samples}, open(out, 'w'))
