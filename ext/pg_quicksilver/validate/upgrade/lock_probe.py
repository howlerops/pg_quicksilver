#!/usr/bin/env python3
"""What ALTER EXTENSION pg_quicksilver UPDATE blocks, on a live primary with a hot standby.

The upgrade's transaction changes quicksilver.allowlist (the kind constraint is replaced, rows are
added) and holds ACCESS EXCLUSIVE on it until it commits. A backend loads the registry on its first
routed use, and that takes ACCESS SHARE on the allowlist, so a backend that loads it during the
transaction waits for it; a backend that already has the registry keeps the old one until the commit
(the allowlist trigger's invalidation is delivered at commit, on the primary and through the WAL on a
standby). A heap read that does not load the registry does not wait.

This script runs, against an existing primary and standby with a mirrored table:

  * probes, each one backend reused for every statement: a routed read (quicksilver.route = mirror)
    and a heap read (route = heap) on the standby; a routed read on the primary;
  * probes that open a NEW backend for every statement (routed), on the standby and on the primary:
    their first routed use loads the registry;
  * the transaction on the primary: BEGIN; ALTER EXTENSION pg_quicksilver UPDATE (or with
    --lock-only: LOCK TABLE quicksilver.allowlist IN ACCESS EXCLUSIVE MODE and a statement that fires
    the allowlist trigger); pg_sleep(--hold); COMMIT;

and prints, for each probe, how many statements ran during the transaction, their latencies, the
decision side and any error. Probes run every 20 ms, so a probe's latency is its wait.

    python3 validate/upgrade/lock_probe.py --primary 5580 --standby 5581 --db app --table public.customers

Without --lock-only it changes the extension: run it once, against a database that is at 0.1.
"""

import argparse
import statistics
import threading
import time

import psycopg


def probe(port, dbname, route, sql, stop, out, fresh):
    """(start, latency ms, side, error) of sql under quicksilver.route = route. fresh: a new backend per statement."""
    conn = None
    while not stop.is_set():
        t0 = time.monotonic()
        side = err = None
        try:
            if fresh or conn is None:
                if conn is not None:
                    conn.close()
                conn = psycopg.connect(host="/tmp", port=port, user="postgres", dbname=dbname, autocommit=True)
                conn.execute(f"SET quicksilver.route = '{route}'")
                t0 = time.monotonic()
            conn.execute(sql).fetchall()
            row = conn.execute("SELECT side FROM quicksilver.last_decision()").fetchone()
            side = row[0] if row else None
        except psycopg.Error as e:  # a statement a standby cancelled is a result, not a crash
            err = type(e).__name__
            if conn is not None:
                conn.close()
                conn = None
        out.append((t0, (time.monotonic() - t0) * 1000, side, err))
        time.sleep(0.02)
    if conn is not None:
        conn.close()


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--primary", type=int, required=True)
    ap.add_argument("--standby", type=int, required=True)
    ap.add_argument("--db", default="app")
    ap.add_argument("--table", default="public.customers", help="a mirrored table for the probes")
    ap.add_argument("--hold", type=float, default=0.0, help="seconds the transaction keeps its locks after the statement")
    ap.add_argument("--before", type=float, default=2.0, help="seconds of probing before the transaction")
    ap.add_argument("--after", type=float, default=2.0, help="seconds of probing after the commit")
    ap.add_argument("--lock-only", action="store_true",
                    help="hold ACCESS EXCLUSIVE on quicksilver.allowlist instead of running the upgrade")
    args = ap.parse_args()

    text = f"SELECT count(*) FROM {args.table} WHERE true"
    probes = [
        ("standby routed", args.standby, "mirror", False),
        ("standby heap", args.standby, "heap", False),
        ("standby routed new", args.standby, "mirror", True),
        ("primary routed", args.primary, "mirror", False),
        ("primary routed new", args.primary, "mirror", True),
    ]
    stop = threading.Event()
    results = {}
    threads = []
    for name, port, route, fresh in probes:
        results[name] = []
        t = threading.Thread(target=probe, args=(port, args.db, route, text, stop, results[name], fresh), daemon=True)
        threads.append(t)
        t.start()

    time.sleep(args.before)
    admin = psycopg.connect(host="/tmp", port=args.primary, user="postgres", dbname=args.db, autocommit=True)
    t_begin = time.monotonic()
    admin.execute("BEGIN")
    if args.lock_only:
        admin.execute("LOCK TABLE quicksilver.allowlist IN ACCESS EXCLUSIVE MODE")
        admin.execute("DELETE FROM quicksilver.allowlist WHERE false")  # fires the trigger: the registry is invalidated
    else:
        admin.execute("ALTER EXTENSION pg_quicksilver UPDATE")
    t_altered = time.monotonic()
    if args.hold:
        admin.execute(f"SELECT pg_sleep({args.hold})")
    admin.execute("COMMIT")
    t_commit = time.monotonic()
    time.sleep(args.after)
    stop.set()
    for t in threads:
        t.join()

    print(f"transaction: statement {1000 * (t_altered - t_begin):.1f} ms, "
          f"held to COMMIT {1000 * (t_commit - t_begin):.1f} ms")
    for name, _, _, _ in probes:
        samples = results[name]
        if not samples:
            print(f"{name:20s} no samples")
            continue
        inside = [s for s in samples if t_begin <= s[0] <= t_commit]
        outside = [s for s in samples if not (t_begin <= s[0] <= t_commit)]
        lat_in = sorted(s[1] for s in inside)
        lat_out = sorted(s[1] for s in outside)
        errs = sorted({s[3] for s in samples if s[3]})
        sides = sorted({s[2] for s in samples if s[2]})
        sides_in = sorted({s[2] for s in inside if s[2]})
        print(f"{name:20s} n={len(samples):4d} during={len(inside):3d} "
              f"max_during={(lat_in[-1] if lat_in else 0):8.1f} ms "
              f"median_during={(statistics.median(lat_in) if lat_in else 0):7.1f} ms "
              f"median_outside={(statistics.median(lat_out) if lat_out else 0):7.1f} ms "
              f"sides={','.join(sides) or '-'} during={','.join(sides_in) or '-'} errors={','.join(errs) or '-'}")
    admin.close()


if __name__ == "__main__":
    main()
