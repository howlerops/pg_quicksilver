"""usage: pct.py PREFIX [OUT.json]  - percentiles from pgbench -l logs (PREFIX.* files, field 3 = latency us, field 7 = schedule lag us if present (-R runs))"""
import glob, json, sys
prefix = sys.argv[1]
lat, lag, n = [], [], 0
for f in glob.glob(prefix + ".*"):
    for line in open(f):
        p = line.split()
        if len(p) < 4:
            continue
        lat.append(int(p[2]) / 1000.0)
        if len(p) >= 7:
            lag.append(int(p[6]) / 1000.0)
        n += 1
def pct(a, q):
    a = sorted(a)
    return round(a[min(len(a) - 1, int(q * (len(a) - 1)))], 3) if a else None
span = None
ts = []
for f in glob.glob(prefix + ".*"):
    for line in open(f):
        p = line.split()
        if len(p) >= 6: ts.append(int(p[4]) + int(p[5]) / 1e6)
span = round(max(ts) - min(ts), 2) if ts else None
res = {"prefix": prefix, "log_span_s": span, "tps_from_log": round(n / span, 1) if span else None, "tx_logged": n, "avg_ms": round(sum(lat) / len(lat), 3) if lat else None,
       "p50_ms": pct(lat, .5), "p95_ms": pct(lat, .95), "p99_ms": pct(lat, .99), "max_ms": pct(lat, 1.0),
       "sched_lag_avg_ms": round(sum(lag) / len(lag), 3) if lag else None,
       "sched_lag_p99_ms": pct(lag, .99) if lag else None}
if len(sys.argv) > 2:
    json.dump(res, open(sys.argv[2], "w"), indent=1)
print(json.dumps(res))
