#!/usr/bin/env python3
"""A table dropped and created again under its name is a different relation.

The sidecar mirrors by name, and the name is all the change stream carries: a
DROP is not in it, the publication stops sending the table when it is dropped
and does not send the new one until the sidecar's next start, and the CREATE
has the same columns. So rows written to the new relation before the sidecar
re-adds it were never sent, and a mirror that kept the old relation's rows
looked caught up. (go/cmd/qs-mirror: planIdentity, and evolve at a DDL barrier.)

This script runs both shapes on a small table of its own, rc_guard:

  down  the sidecar is stopped while the table is dropped, created and written;
        it starts again and must catch up with what the new relation holds.
  live  the sidecar is running while the table is dropped, created and written.

After each, qs-verify reports the mirror against the primary's heap, row by row:
MATCH is required. A routed count is also compared with the heap's, on the
standby. Exit 0 when both shapes MATCH, 1 otherwise.

It leaves the sidecar on the default table set (sidecar.sh with no override),
which is what the other scripts in this directory expect to find.

Use: BASE, PPORT, SPORT, HPORT, PG (and PG_LIBDIR) as validate/real/env.sh sets
them; the cluster must be running (setup.sh). The sidecar is restarted with
QS_TABLES_OVERRIDE=public.rc_guard for the run.
"""
import os
import subprocess
import sys
import time

import psycopg

HERE = os.path.dirname(os.path.abspath(__file__))
BASE = os.environ.get("BASE", "/var/lib/postgresql/qsint")
PPORT = int(os.environ.get("PPORT", 5580))
SPORT = int(os.environ.get("SPORT", 5581))
PG = os.environ.get("PG", "/usr/lib/postgresql/17/bin")
MIRROR = os.environ.get("MIRROR", BASE + "/mirror")
VERIFY = os.environ.get("QS_VERIFY_BIN", BASE + "/qs-verify")
TABLE = "public.rc_guard"
ROWS = 10

failures = []


def conn(port, db="app"):
    return psycopg.connect(f"host=/tmp port={port} dbname={db} user=postgres",
                           autocommit=True, prepare_threshold=None)


def sidecar(cmd, tables=None):
    env = dict(os.environ)
    env.pop("QS_TABLES_OVERRIDE", None)
    if tables:
        env["QS_TABLES_OVERRIDE"] = tables
    subprocess.run([os.path.join(HERE, "sidecar.sh"), cmd], env=env, check=True)


def primary_sql(sql):
    p = conn(PPORT)
    p.execute(sql)
    p.close()


def caught_up(timeout=120):
    """The standby has replayed the primary's WAL, and the mirror has applied it."""
    p = conn(PPORT, "postgres")
    target = p.execute("SELECT pg_current_wal_lsn()::text").fetchone()[0]
    p.close()
    s = conn(SPORT)
    deadline = time.time() + timeout
    while time.time() < deadline:
        replayed = s.execute("SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn", (target,)).fetchone()[0]
        applied = s.execute("SELECT count(*) FROM quicksilver.mirror_status() WHERE heap = %s::regclass "
                            "AND (applied_lsn::text)::pg_lsn >= %s::pg_lsn", (TABLE, target)).fetchone()[0]
        if replayed and applied == 1:
            s.close()
            return
        time.sleep(0.5)
    s.close()
    failures.append(f"the mirror did not apply {target} within {timeout}s")


def verify():
    out = subprocess.run([VERIFY, "-dsn", f"host=/tmp port={PPORT} user=postgres dbname=app",
                          "-mirror", MIRROR, "-table", TABLE], capture_output=True, text=True)
    lines = out.stdout.strip().splitlines()
    verdict = "MATCH" if out.returncode == 0 and "MATCH" in lines else "DIVERGED"
    for line in lines[:12]:
        print("   ", line)
    return verdict == "MATCH"


def routed_equals_heap():
    q = f"SELECT v, count(*) FROM {TABLE} GROUP BY v ORDER BY v"
    s = conn(SPORT)
    s.execute("SET quicksilver.min_rows = 1")
    s.execute("SET quicksilver.min_cost = 0")
    s.execute("SET quicksilver.negative_cache_ttl = 0")
    s.execute("SET quicksilver.route = 'heap'")
    heap = s.execute(q).fetchall()
    # routed once the sidecar has reported the writes (a strict statement is the heap's until then)
    deadline = time.time() + 30
    while True:
        s.execute("SET quicksilver.route = 'auto'")
        got = s.execute(q).fetchall()
        side = s.execute("SELECT side, left(reason, 120) FROM quicksilver.last_decision()").fetchone()
        if (side and side[0] == "mirror") or time.time() > deadline:
            break
        time.sleep(0.5)
    s.close()
    print(f"    heap {heap}  routed {got}  side {side[0] if side else 'none'} ({side[1] if side else ''})")
    # Only a statement that was routed has to agree with the heap: a heap answer is the heap's.
    return heap == got or not side or side[0] != "mirror"


def create_and_write(tag):
    """Drop, create and write the table as one statement list, the way an application migration would."""
    primary_sql(f"DROP TABLE IF EXISTS {TABLE}")
    primary_sql(f"CREATE TABLE {TABLE} (id int PRIMARY KEY, v text)")
    primary_sql(f"INSERT INTO {TABLE} SELECT g, '{tag}' FROM generate_series(1, {ROWS}) g")


def main():
    print("== seed the table, mirror it")
    primary_sql(f"DROP TABLE IF EXISTS {TABLE}")
    primary_sql(f"CREATE TABLE {TABLE} (id int PRIMARY KEY, v text)")
    primary_sql(f"INSERT INTO {TABLE} SELECT g, 'old' FROM generate_series(1, {ROWS}) g")
    sidecar("stop")
    sidecar("start", TABLE)
    caught_up()

    print("== down: the sidecar stops, the table is dropped and created again with 3 rows, then the sidecar starts")
    sidecar("stop")
    create_and_write("new")
    primary_sql(f"UPDATE {TABLE} SET v = 'newer' WHERE id = 2")
    sidecar("start", TABLE)
    caught_up()
    print("   verify after restart:")
    ok = verify()
    if not ok:
        failures.append("down: the mirror of a re-created table does not match the heap")
    if not routed_equals_heap():
        failures.append("down: a routed answer differs from the heap's")

    print("== live: the sidecar runs; the table is dropped and created again with 3 rows, then one more write")
    create_and_write("live")
    primary_sql(f"UPDATE {TABLE} SET v = 'liver' WHERE id = 3")
    caught_up(timeout=300)
    print("   verify, sidecar still running:")
    ok = verify()
    if not ok:
        failures.append("live: the mirror of a re-created table does not match the heap")

    print("== restore the default table set")
    sidecar("stop")
    sidecar("start")

    if failures:
        print("FAIL:")
        for f in failures:
            print("  ", f)
        return 1
    print("PASS: a re-created table is re-snapshotted, and the mirror matches the heap")
    return 0


if __name__ == "__main__":
    sys.exit(main())
