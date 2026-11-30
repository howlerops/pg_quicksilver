import statistics, time, json
import psycopg

QS = {
 "Q_COUNT_STAR": "SELECT count(*) FROM public.orders",
 "Q_COUNT_BY_STATUS": "SELECT status, count(*) FROM public.orders GROUP BY status",
 "Q_ONE_MONTH": "SELECT count(*), sum(amount) FROM public.orders WHERE created_at >= timestamptz '2025-06-01 00:00:00+00' AND created_at < timestamptz '2025-07-01 00:00:00+00'",
}
DSN = "host=127.0.0.1 port=8301 user=postgres dbname=app"

def conn():
    c = psycopg.connect(DSN, autocommit=True)
    c.execute("SET TimeZone = 'UTC'")
    return c

def pct(xs, p):
    s = sorted(xs)
    k = (len(s) - 1) * p
    lo = int(k); hi = min(lo + 1, len(s) - 1)
    return s[lo] + (s[hi] - s[lo]) * (k - lo)

def stats(xs):
    return {"n": len(xs), "min": min(xs), "median": statistics.median(xs), "p95": pct(xs, 0.95), "mean": statistics.mean(xs)}

def timeit(c, sql, n=30, prepare=False, fetch=True):
    """1 warm-up (discarded), then n timed runs, each wall-clock around execute+fetch."""
    def run():
        cur = c.execute(sql, prepare=prepare)
        if fetch:
            cur.fetchall()
    run()
    out = []
    for _ in range(n):
        t0 = time.perf_counter()
        run()
        out.append((time.perf_counter() - t0) * 1000.0)
    return out

def explain_text(c, sql):
    return "\n".join(r[0] for r in c.execute("EXPLAIN " + sql).fetchall())

def dump(name, obj, path):
    with open(path, "w") as f:
        json.dump({name: obj}, f, indent=1)
