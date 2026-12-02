#!/usr/bin/env python3
"""DDL and write storm on the primary, routed and heap readers on the standby.

Needs a REAL sidecar (validate/real/sidecar.sh start) on the standby. Nothing here reports an
applied LSN: the sidecar is the only reporter, and the script refuses to start unless the
standby's registry says public.orders is fresh (it waits up to --wait seconds for that).

Writers, on the primary, for the whole run:
  ddl      ALTER TABLE public.orders ADD COLUMN IF NOT EXISTS storm_N int
  insert   one row per commit: amount 1.00, customer 1 (count and sum both move, sum-count stays put)
  update   a note change on one row (WAL and mirror churn; count and sum do not move)

Readers, on the standby (autocommit statements):
  heap     quicksilver.route = off
  routed   quicksilver.route = auto, quicksilver.freshness_wait set, so a statement the mirror
           cannot yet answer waits for the sidecar instead of silently going to the heap

Each reader iteration samples the heap, runs the routed statement, then samples the heap again.
An answer (c, s) from either kind must satisfy:
  hb.count <= c <= ha.count             the inserts are only ever added, so an answer
                                        older than a heap sample taken before it, or newer than
                                        one taken after it, is wrong
  s - c == K                            K = (sum - count) of the heap at the start; every insert
                                        adds 1.00 to both, so this holds at every snapshot
A routed answer that breaks either is a WRONG ANSWER. SQLSTATE errors are counted, not compared.

    storm_ddl.py --pport 8760 --sport 8761 --seconds 120 --heap 2 --routed 2
"""
import argparse
import collections
import decimal
import threading
import time

import psycopg


def dsn(port):
    return f"host=/tmp port={port} user=postgres dbname=app"


def wait_fresh(sport, wait):
    """The standby's registry must say public.orders is fresh: a sidecar is reporting for it."""
    deadline = time.time() + wait
    c = psycopg.connect(dsn(sport), autocommit=True)
    try:
        while True:
            row = c.execute("SELECT fresh, applied_lsn::text FROM quicksilver.mirror_status() "
                            "WHERE heap::text = 'orders'").fetchone()
            if row and row[0]:
                return row[1]
            if time.time() > deadline:
                raise SystemExit("no sidecar reports public.orders as fresh on this standby: start "
                                 "validate/real/sidecar.sh first (a fake report would prove nothing)")
            time.sleep(0.5)
    finally:
        c.close()


def writer_ddl(pport, deadline, out, interval):
    conn = psycopg.connect(dsn(pport), autocommit=True)
    n = 0
    while time.time() < deadline:
        n += 1
        try:
            conn.execute(f"ALTER TABLE public.orders ADD COLUMN IF NOT EXISTS storm_{n} int")
            out["alters"] += 1
        except psycopg.Error as e:
            out["alter_errors"][e.sqlstate or "?"] += 1
        time.sleep(min(interval, max(0.0, deadline - time.time())))   # never past the deadline
    conn.close()


def writer_dml(pport, deadline, out, interval, first_id):
    conn = psycopg.connect(dsn(pport), autocommit=True)
    n = 0
    while time.time() < deadline:
        n += 1
        try:
            conn.execute("INSERT INTO public.orders (id, customer_id, status, amount, created_at) "
                         "VALUES (%s, 1, 'storm', 1.00, now())", (first_id + n,))
            out["inserts"] += 1
            if n % 5 == 0:
                conn.execute("UPDATE public.orders SET note = %s WHERE id = %s", (f"u{n}", first_id + n))
                out["updates"] += 1
        except psycopg.Error as e:
            out["dml_errors"][e.sqlstate or "?"] += 1
        time.sleep(min(interval, max(0.0, deadline - time.time())))   # never past the deadline
    conn.close()


def reader(sport, route, deadline, out, lock, k, max_lag, wait_ms):
    def connect():
        c = psycopg.connect(dsn(sport), autocommit=True)
        c.execute(f"SET quicksilver.route = {route}")
        if route == "auto":
            c.execute(f"SET quicksilver.freshness_wait = '{wait_ms}ms'")
            c.execute(f"SET quicksilver.freshness_wait_max = '{wait_ms}ms'")   # caps every wait, the floor included
            if max_lag:
                c.execute(f"SET quicksilver.max_lag = '{max_lag}'")
        return c

    def heap_sample(c):
        c.execute("SET quicksilver.route = off")
        return c.execute("SELECT count(*), sum(amount) FROM public.orders").fetchone()

    conn = connect()
    stats = collections.Counter()
    while time.time() < deadline:
        try:
            hb = heap_sample(conn)
            conn.execute(f"SET quicksilver.route = {route}")
            got = conn.execute("SELECT count(*), sum(amount) FROM public.orders").fetchone()
            side = None
            if route == "auto":
                side, reason = conn.execute("SELECT side, reason FROM quicksilver.last_decision()").fetchone()
                stats[f"decision {side}: {reason}"] += 1
                if side == "mirror":
                    stats["routed"] += 1
            ha = heap_sample(conn)
            stats["ok"] += 1
            c, s = got
            bad = not (hb[0] <= c <= ha[0]) or (s - c) != k
            if (hb[1] - hb[0]) != k or (ha[1] - ha[0]) != k:
                stats["heap inconsistent"] += 1
            if bad:
                stats["WRONG ANSWER" + (" (routed)" if side == "mirror" else "")] += 1
                if stats["WRONG ANSWER" + (" (routed)" if side == "mirror" else "")] <= 3:
                    print(f"  wrong: route={route} side={side} answer={got} heap before={hb} heap after={ha}",
                          flush=True)
        except psycopg.Error as e:
            stats[e.sqlstate or "?"] += 1
            # A backend the standby terminates (FATAL: terminating connection due to conflict
            # with recovery) leaves the session dead: reconnect, or every later statement fails
            # at once and the loop spins without measuring anything.
            if conn.closed or conn.broken:
                stats["reconnect"] += 1
                try:
                    conn.close()
                except psycopg.Error:
                    pass
                time.sleep(0.05)
                try:
                    conn = connect()
                except psycopg.Error:
                    stats["connect failed"] += 1
                    time.sleep(0.2)
                continue
            try:
                conn.rollback()
            except psycopg.Error:
                pass
    with lock:
        out.append((route, dict(stats)))
    conn.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pport", type=int, default=5600)
    ap.add_argument("--sport", type=int, default=5601)
    ap.add_argument("--seconds", type=int, default=330)
    ap.add_argument("--heap", type=int, default=2)
    ap.add_argument("--routed", type=int, default=2)
    ap.add_argument("--alter-interval", type=float, default=5.0,
                    help="seconds between ALTERs (every ALTER leaves the mirror unusable until the sidecar "
                    "republishes it: at 1 s the routed readers were refused most of the time)")
    ap.add_argument("--insert-interval", type=float, default=0.2, help="seconds between inserts")
    ap.add_argument("--max-lag", default=None, help="quicksilver.max_lag for the routed readers (e.g. 64MB); "
                    "unset, a routed answer must be exact to the statement's position")
    ap.add_argument("--wait", type=int, default=120, help="seconds to wait for the sidecar's report")
    ap.add_argument("--freshness-wait-ms", type=int, default=10000,
                    help="quicksilver.freshness_wait for the routed readers: how long a statement waits for "
                    "the sidecar to reach its position before the heap answers (max 60000)")
    args = ap.parse_args()

    base = wait_fresh(args.sport, args.wait)
    print(f"sidecar reports public.orders fresh on the standby, applied_lsn {base}", flush=True)
    hc = psycopg.connect(dsn(args.sport), autocommit=True)
    hc.execute("SET quicksilver.route = off")
    c0, s0 = hc.execute("SELECT count(*), sum(amount) FROM public.orders").fetchone()
    first_id = hc.execute("SELECT max(id) FROM public.orders").fetchone()[0] + 10_000_000
    hc.close()
    k = s0 - decimal.Decimal(c0)
    print(f"start (heap, standby): count={c0} sum={s0}; invariant sum-count={k}", flush=True)

    deadline = time.time() + args.seconds
    out = {"alters": 0, "alter_errors": collections.Counter(), "inserts": 0, "updates": 0,
           "dml_errors": collections.Counter()}
    results = []
    lock = threading.Lock()
    threads = [threading.Thread(target=writer_ddl, args=(args.pport, deadline, out, args.alter_interval)),
               threading.Thread(target=writer_dml, args=(args.pport, deadline, out, args.insert_interval, first_id))]
    for _ in range(args.heap):
        threads.append(threading.Thread(target=reader, args=(args.sport, "off", deadline, results, lock, k, None, 0)))
    for _ in range(args.routed):
        threads.append(threading.Thread(target=reader, args=(args.sport, "auto", deadline, results, lock, k,
                                                             args.max_lag, args.freshness_wait_ms)))
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    print(f"seconds={args.seconds} alters={out['alters']} alter_errors={dict(out['alter_errors'])} "
          f"inserts={out['inserts']} updates={out['updates']} dml_errors={dict(out['dml_errors'])}")
    for kind in ("off", "auto"):
        total = collections.Counter()
        for route, stats in results:
            if route == kind:
                total.update(stats)
        name = "heap" if kind == "off" else "routed"
        print(f"{name}: {dict(total)}")
    routed_total = sum(st.get("routed", 0) for r, st in results if r == "auto")
    wrong = sum(st.get("WRONG ANSWER (routed)", 0) + st.get("WRONG ANSWER", 0) for _, st in results)
    print(f"routed statements answered by the mirror: {routed_total}   wrong answers (all readers): {wrong}")


if __name__ == "__main__":
    main()
