#!/usr/bin/env python3
"""A static table, a busy table, and the sidecar's lag, measured as they run.

Run after setup.sh (primary, standby and sidecar up). Four phases:

  A/B. A write load to a busy table (public.orders), and WAL with no commit for
       a mirrored table (bulk UPDATEs of an unmirrored one). Per second: the
       sidecar's /readyz and lag, how far the report of public.customers (which
       nobody writes) trails the standby's replay position, and a routed join of
       the two under quicksilver.max_lag = 256MB. A static table must stay
       routable while the primary writes elsewhere.
  C.   Idle after that: CHECKPOINT and VACUUM on the primary, then strict
       freshness (max_lag = 0) of the join, per second.
  D.   A sidecar restarted behind a backlog: its first /readyz answers, and when
       it is ready. Ready must not be answered while the backlog is unprocessed.

Usage: idle_lag.py [A|C|D|all]   (default all). Environment as setup.sh: BASE,
PPORT, SPORT, HPORT, PG (the bin directory). Exit status 1 if a check fails.
"""
import json, os, subprocess, sys, time, urllib.error, urllib.request
import psycopg

BASE = os.environ.get("BASE", "/var/lib/postgresql/qsint")
PPORT = int(os.environ.get("PPORT", 5580))
SPORT = int(os.environ.get("SPORT", 5581))
HPORT = int(os.environ.get("HPORT", 5582))
PG = os.environ.get("PG", "/usr/lib/postgresql/17/bin")
HERE = os.path.dirname(os.path.abspath(__file__))
UPD = os.path.join(BASE, "idle_lag_upd.sql")
JOIN = ("SELECT count(*), sum(o.amount) FROM public.orders o "
        "JOIN public.customers c ON c.id = o.customer_id")
FAIL = []


def say(ok, text):
    print(f"[{'ok' if ok else 'FAIL'}] {text}", flush=True)
    if not ok:
        FAIL.append(text)


def conn(port):
    c = psycopg.connect(f"host=/tmp port={port} dbname=app user=postgres", autocommit=True, prepare_threshold=None)
    return c


def lsn(s):
    if not s:
        return None
    hi, lo = s.split("/")
    return (int(hi, 16) << 32) | int(lo, 16)


def readyz():
    try:
        body = urllib.request.urlopen(f"http://127.0.0.1:{HPORT}/readyz", timeout=5).read().decode()
        code = 200
    except urllib.error.HTTPError as e:
        body, code = e.read().decode(), e.code
    except Exception:
        return -1, {}
    try:
        return code, json.loads(body)
    except ValueError:
        return code, {}


def metrics():
    try:
        txt = urllib.request.urlopen(f"http://127.0.0.1:{HPORT}/metrics", timeout=5).read().decode()
    except Exception:
        return {}
    out = {}
    for line in txt.splitlines():
        for k in ("quicksilver_lag_seconds", "quicksilver_lag_bytes"):
            if line.startswith(k + " "):
                out[k] = float(line.split()[1])
    return out


def sidecar(what, extra_env=None):
    env = dict(os.environ, **(extra_env or {}))
    return subprocess.run([os.path.join(HERE, "sidecar.sh"), what], env=env).returncode


def run_as_postgres(sh):
    """Run a shell command line as the postgres user (the harness does the same)."""
    return subprocess.Popen(["su", "postgres", "-c", sh], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def psql_cmd(port, sql):
    return f"{PG}/psql -X -q -h /tmp -p {port} -U postgres -d app -c \"{sql}\""


def load(seconds, rate, clients):
    """pgbench in the background: public.orders updated at a fixed rate."""
    with open(UPD, "w") as f:
        f.write("\\set id random(1, 200000)\nUPDATE public.orders SET amount = amount + 1 WHERE id = :id;\n")
    return run_as_postgres(f"{PG}/pgbench -n -h /tmp -p {PPORT} -U postgres -d app -c {clients} -j 2 "
                           f"-R {rate} -T {seconds} -f {UPD}")


def unmirrored_wal(loops, pause):
    """WAL with no commit for a mirrored table: bulk UPDATEs of a table that is not mirrored."""
    setup = psql_cmd(PPORT, "CREATE TABLE IF NOT EXISTS public.idle_lag_junk AS "
                             "SELECT g AS id, repeat('x', 200) AS pad FROM generate_series(1, 400000) g")
    upd = psql_cmd(PPORT, "UPDATE public.idle_lag_junk SET pad = pad")
    return run_as_postgres(f"{setup}; for i in $(seq 1 {loops}); do {upd}; sleep {pause}; done")


def sample(p, s, seconds, maxlag, label):
    """One row per second: readiness and lag, the two reports against replay, and a routed decision."""
    rows = []
    end = time.time() + seconds
    while time.time() < end:
        t = time.time()
        code, body = readyz()
        m = metrics()
        replay = s.execute("SELECT pg_last_wal_replay_lsn()::text").fetchone()[0]
        reps = {k.split(".")[-1]: v for k, v in s.execute(
            "SELECT heap::text, applied_lsn::text FROM quicksilver.mirror_status() "
            "WHERE heap IN ('public.orders'::regclass, 'public.customers'::regclass)").fetchall()}
        s.execute("SET quicksilver.route = 'auto'")
        s.execute(f"SET quicksilver.max_lag = '{maxlag}'")
        s.execute("SELECT quicksilver.forget_last()")
        s.execute(JOIN).fetchall()
        side, reason, detail = s.execute("SELECT side, reason, detail FROM quicksilver.last_decision()").fetchone() or ("heap", "", "")
        s.execute("RESET quicksilver.max_lag")
        rows.append(dict(code=code, lag_s=m.get("quicksilver_lag_seconds"), lag_b=m.get("quicksilver_lag_bytes"),
                         replay=lsn(replay), orders=lsn(reps.get("orders")), customers=lsn(reps.get("customers")),
                         side=side, reason=reason or "", detail=detail or ""))
        time.sleep(max(0.0, 1.0 - (time.time() - t)))
    report(rows, label)
    return rows


def report(rows, label):
    routed = sum(1 for r in rows if r["side"] == "mirror")
    print(f"{label}: samples={len(rows)} routed={routed} refused={len(rows) - routed} "
          f"readyz_not_200={sum(1 for r in rows if r['code'] != 200)}")
    lag_s = [r["lag_s"] for r in rows if r["lag_s"] is not None]
    if lag_s:
        print(f"{label}: lag_seconds max={max(lag_s):.2f} mean={sum(lag_s) / len(lag_s):.2f}")
    cust = sorted(max(0, r["replay"] - r["customers"]) for r in rows if r["replay"] and r["customers"])
    if cust:
        # The manifest's applied_lsn (mirror_status), NOT the report the router uses: it moves only when
        # the table's manifest is rewritten, so for a static table it is stale by design. The refusal
        # lines below quote the report's own gap ("N WAL bytes behind") and are the figure that matters.
        print(f"{label}: customers manifest applied_lsn behind replay: max={cust[-1]} B median={cust[len(cust) // 2]} B")
    for r in [r for r in rows if r["side"] != "mirror"][:2]:
        print(f"{label}: refused: {r['detail'] or r['reason']}")


def phase_ab(p, s):
    print("== A/B: a busy table under load, a static table, the join under max_lag = 256MB")
    w = load(90, 200, 4)
    j = unmirrored_wal(4, 15)
    rows = sample(p, s, 100, "256MB", "A/B")
    w.wait()
    j.wait()
    refused = [r for r in rows if r["side"] != "mirror"]
    say(not refused, f"the join is routed under max_lag = 256MB ({len(refused)} of {len(rows)} refused)")


def phase_c(p, s):
    print("== C: idle after the load, strict freshness")
    p.execute("CHECKPOINT")
    p.execute("VACUUM (ANALYZE) public.orders")
    rows = sample(p, s, 40, 0, "C")
    refused = [r for r in rows if r["side"] != "mirror"]
    say(len(refused) <= 2, f"idle strict freshness: {len(refused)} of {len(rows)} samples refused")


def phase_d(p):
    """The outage: the sidecar is down for OUTAGE seconds while the primary writes; then it is started."""
    outage = int(os.environ.get("OUTAGE", 120))
    print(f"== D: sidecar down for {outage}s while the primary writes, then started")
    sidecar("stop")
    p.execute("CREATE TABLE IF NOT EXISTS public.idle_lag_junk AS "
              "SELECT g AS id, repeat('x', 200) AS pad FROM generate_series(1, 400000) g")
    w = load(outage, 100, 4)
    j = unmirrored_wal(max(1, outage // 20), 20)
    w.wait()
    j.wait()
    head = p.execute("SELECT pg_current_wal_lsn()::text").fetchone()[0]
    sidecar("start", {"READY_TRIES": "0"})  # launch without waiting: the first answers are the point
    first, t0 = [], time.time()
    while time.time() - t0 < 90:
        code, body = readyz()
        first.append((time.time() - t0, code, body.get("lag_bytes"), body.get("ready"), body.get("reason", "")[:70]))
        if code == 200 and time.time() - t0 > 2:
            break
        time.sleep(0.25)
    for t, code, lb, ready, why in first[:4] + first[-2:]:
        print(f"  t={t:6.2f}s readyz={code} ready={ready} lag_bytes={lb} ({why})")
    early_200 = [x for x in first if x[1] == 200 and (x[2] or 0) > 1_000_000]
    say(not early_200, f"no 200 while the mirror is over 1 MB behind the head {head}")
    say(first[-1][1] == 200, f"ready once caught up, {first[-1][0]:.1f}s after the start")


def main():
    which = sys.argv[1] if len(sys.argv) > 1 else "all"
    p, s = conn(PPORT), conn(SPORT)
    if which in ("A", "all"):
        phase_ab(p, s)
    if which in ("C", "all"):
        phase_c(p, s)
    if which in ("D", "all"):
        phase_d(p)
    if FAIL:
        print(f"{len(FAIL)} check(s) failed")
        sys.exit(1)
    print("all checks hold")


if __name__ == "__main__":
    main()
