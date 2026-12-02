#!/usr/bin/env python3
"""A driver's auto-prepared statement that filters on the clock stays on the mirror (timereuse.sql).

psycopg prepares a statement on the server after prepare_threshold (default 5) executions of its
text. A statement with no parameters is then a generic plan, reused by every later transaction. Its
time values are parameters of the mirror (qs_fold_bind), so each reuse must be answered by the mirror
with the value of the transaction that runs it.

For each of the statements below, the script runs it 20 times on one connection (the driver's defaults,
no explicit prepare), each execution in its own transaction, and asserts:
  - no execution fell back to the heap (quicksilver.last_decision() is empty after a forgotten
    decision: a fallback is recorded when it happens, and a planning-time heap decision is recorded
    when it is planned; both are failures here);
  - every answer equals the heap's answer for that transaction's clock. The heap is asked on a second
    connection with the routed transaction's own timestamp (transaction_timestamp()) as a parameter,
    so the comparison is exact, not a race with the clock.

usage: prepared_now.py ROUTED_PORT [HEAP_PORT]     (HEAP_PORT defaults to ROUTED_PORT, a second connection)
Exit status 1 on any failure.
"""
import datetime
import sys

import psycopg

ROUTED = int(sys.argv[1]) if len(sys.argv) > 1 else 8531
HEAP = int(sys.argv[2]) if len(sys.argv) > 2 else ROUTED
N = 20
FAILS = 0

# The seed's created_at spans 2024-01-01 to 2024-01-03. The window must start inside it whatever
# today is, or it matches no row, the planner prices the custom plans as trivial and they stay on
# the heap (a fixed 1063 days did that from 2026-12-02 on).
DAYS = (datetime.datetime.now(datetime.timezone.utc).date() - datetime.date(2024, 1, 2)).days
# routed: the clock enters as now(); heap: the same window, with the transaction's instant as a parameter
DASH = ("SELECT count(*), sum(amount) FROM public.orders "
        f"WHERE created_at >= now() - interval '{DAYS} days'")
HEAP_DASH = ("SELECT count(*), sum(amount) FROM public.orders "
             f"WHERE created_at >= %s::timestamptz - interval '{DAYS} days'")
# a window that holds for any clock: its answer never moves, so it checks routing and equality alone
STABLE = ("SELECT status, count(*) FROM public.orders "
          "WHERE created_at >= now() - interval '2000 days' GROUP BY status")


def connect(port):
    return psycopg.connect(f"host=/tmp port={port} user=postgres dbname=app", autocommit=True)


def fail(msg):
    global FAILS
    FAILS += 1
    print("   FAIL", msg)


def heap_statements(heap):
    """Statements the heap has answered so far, as quicksilver.reasons() counts them (the counters are
    shared by the cluster; a fallback at execution is counted here too). They are read on the heap
    connection: calling quicksilver.reasons() or forget_last() on the routed connection leaves
    pg_duckdb's executor nesting raised for that connection's next statements, which then fall back
    with "DuckDB execution is not supported inside functions" (found while writing this script; the
    cause is not in the router's decision code, see the report)."""
    return heap.execute("SELECT coalesce(sum(statements), 0) FROM quicksilver.reasons() WHERE side = 'heap'").fetchone()[0]


def routed_plan(conn, sql):
    """A fresh plan of the statement (not the driver's cached one), on the routed connection: is it on the mirror?"""
    conn.autocommit = True
    rows = [r[0] for r in conn.execute("EXPLAIN (COSTS OFF) " + sql).fetchall()]
    return any("Quicksilver: mirror" in r for r in rows)


def run_dashboard(conn, heap):
    """20 executions of DASH on conn, each in its own transaction; heap answers from the second connection."""
    cur = conn.cursor()
    ok = 0
    if not routed_plan(conn, DASH):
        fail("a fresh plan of the dashboard statement is not on the mirror")
    for i in range(1, N + 1):
        conn.autocommit = False
        try:
            before = heap_statements(heap)
            cur.execute("SELECT transaction_timestamp()")
            ts = cur.fetchone()[0]
            cur.execute(DASH)
            routed = cur.fetchone()
            after = heap_statements(heap)
            conn.commit()
        except Exception as e:
            conn.rollback()
            fail(f"dashboard execution {i}: {e}")
            continue
        if after != before:
            fail(f"dashboard execution {i}: answered by the heap")
            continue
        hcur = heap.cursor()
        hcur.execute(HEAP_DASH, (ts,))
        want = hcur.fetchone()
        if tuple(routed) != tuple(want):
            fail(f"dashboard execution {i}: routed {routed} != heap {want} at {ts}")
            continue
        ok += 1
    print(f"dashboard: {ok}/{N} answered by the mirror and equal to the heap")
    return ok


def run_stable(conn, heap):
    cur = conn.cursor()
    ok = 0
    if not routed_plan(conn, STABLE):
        fail("a fresh plan of the stable statement is not on the mirror")
    for i in range(1, N + 1):
        conn.autocommit = False
        try:
            before = heap_statements(heap)
            cur.execute(STABLE)
            routed = cur.fetchall()
            after = heap_statements(heap)
            conn.commit()
        except Exception as e:
            conn.rollback()
            fail(f"stable execution {i}: {e}")
            continue
        if after != before:
            fail(f"stable execution {i}: answered by the heap")
            continue
        want = heap.execute(STABLE).fetchall()
        if sorted(routed) != sorted(want):
            fail(f"stable execution {i}: routed {routed} != heap {want}")
            continue
        ok += 1
    print(f"stable window: {ok}/{N} answered by the mirror and equal to the heap")
    return ok


def main():
    routed = connect(ROUTED)
    heap = connect(HEAP)
    for c in (routed, heap):
        c.execute("SET quicksilver.route = auto")
    heap.execute("SET quicksilver.route = heap")
    routed.execute("SET TimeZone = 'UTC'")
    heap.execute("SET TimeZone = 'UTC'")
    routed.execute("SELECT quicksilver.reset()")
    a = run_dashboard(routed, heap)
    b = run_stable(routed, heap)
    if a != N or b != N:
        fail(f"{N} executions were required for each statement")
    print("PASS" if FAILS == 0 else f"FAIL: {FAILS}")
    sys.exit(1 if FAILS else 0)


if __name__ == "__main__":
    main()
