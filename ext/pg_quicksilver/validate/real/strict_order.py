#!/usr/bin/env python3
"""The strict-freshness invariant, under a concurrent write load.

A routed read on the standby must never be OLDER than a heap read that
completed before it on the same node: whenever the router sends a statement to
the mirror, the mirror's answer reflects every commit the heap had shown to an
earlier read, and maybe more. (The reverse, "heap newer than routed", is the
violation that would be a missed commit.)

Tables: public.orders is busy (pgbench updates it throughout); public.customers
is the static table B. Halfway through, ONE row of B is updated (its name gets
the suffix '-new'), so B's version is 0 before and 1 after: a monotone value
that makes "older" observable.

Each iteration, on the standby with the default strict freshness
(quicksilver.max_lag = 0), in READ COMMITTED (the router does not route inside
REPEATABLE READ: "the mirror cannot read the transaction's snapshot"):
  1. heap:    the version of B as the heap answers now (route = heap);
  2. routed:  the version of B as the router answers, if it routes (route = auto).
  It asserts routed >= heap whenever the router sent statement 2 to the mirror.
  Heap answers are trivially equal, so the test is only meaningful for routed
  statements; it also asserts that some were routed.

Environment: BASE (pgbench script directory), PPORT, SPORT, PG (bin dir), RATE (tps on A, default 30), STRICT_MAXLAG (default 0).
Usage: strict_order.py [seconds=200]. Exit status 1 on any violation, when
nothing was routed, or when the update of B was not made.
"""
import os, subprocess, sys, time
import psycopg

PPORT = int(os.environ.get("PPORT", 5580))
SPORT = int(os.environ.get("SPORT", 5581))
PG = os.environ.get("PG", "/usr/lib/postgresql/17/bin")
BASE = os.environ.get("BASE", "/var/lib/postgresql/qsint")
LOAD_SQL = os.path.join(BASE, "strict_order_upd.sql")
RATE = int(os.environ.get("RATE", 30))
MAXLAG = os.environ.get("STRICT_MAXLAG", "0")  # a looser bound must show violations: the test has teeth  # tps on A: strict routing needs the mirror to catch up between statements
B_QUERY = "SELECT count(*) FILTER (WHERE name LIKE '%-new') FROM public.customers"


def main():
    seconds = int(sys.argv[1]) if len(sys.argv) > 1 else 200
    with open(LOAD_SQL, "w") as f:
        f.write("\\set id random(1, 200000)\nUPDATE public.orders SET amount = amount + 1 WHERE id = :id;\n")
    os.chmod(LOAD_SQL, 0o644)
    p = psycopg.connect(f"host=/tmp port={PPORT} dbname=app user=postgres", autocommit=True)
    # B starts at version 0 whatever an earlier run left: remove its suffix, then let the mirror take it.
    p.execute("UPDATE public.customers SET name = regexp_replace(name, '(-new)+$', '') WHERE id = 1")
    time.sleep(5)
    s = psycopg.connect(f"host=/tmp port={SPORT} dbname=app user=postgres", autocommit=True, prepare_threshold=None)
    load = subprocess.Popen(["su", "postgres", "-c", f"{PG}/pgbench -n -h /tmp -p {PPORT} -U postgres -d app "
                                                     f"-c 4 -j 2 -R {RATE} -T {seconds + 30} -f {LOAD_SQL}"],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    start = time.time()
    updated_at = start + seconds / 2
    iterations = routed = violations = 0
    pairs = set()
    did_update = False
    while time.time() - start < seconds:
        if not did_update and time.time() >= updated_at:
            p.execute("UPDATE public.customers SET name = name || '-new' WHERE id = 1")
            did_update = True
            print(f"[{time.time() - start:6.1f}s] B updated (one row)", flush=True)
        s.execute("SET quicksilver.route = 'heap'")
        hv = s.execute(B_QUERY).fetchone()[0]
        s.execute("SET quicksilver.route = 'auto'")
        s.execute("SET quicksilver.min_rows = 0")
        s.execute(f"SET quicksilver.max_lag = '{MAXLAG}'")  # 0 is the default; a bound is a sensitivity check
        s.execute("SELECT quicksilver.forget_last()")
        rv = s.execute(B_QUERY).fetchone()[0]
        side, reason, detail = s.execute(
            "SELECT side, reason, detail FROM quicksilver.last_decision()").fetchone() or ("heap", "", "")
        iterations += 1
        pairs.add((rv, hv))
        if side == "mirror":
            routed += 1
            if rv < hv:
                violations += 1
                print(f"VIOLATION: routed={rv} heap={hv} ({detail[:200]})", flush=True)
        time.sleep(0.2)
    load.wait()
    print(f"iterations={iterations} routed_to_mirror={routed} heap={iterations - routed} "
          f"violations={violations} (routed, heap) pairs seen={sorted(pairs)}")
    ok = violations == 0 and routed > 0 and did_update
    print("PASS" if ok else "FAIL")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
