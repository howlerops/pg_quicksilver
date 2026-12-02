#!/usr/bin/env python3
"""A single-column boolean primary key, end to end: snapshot, stream, restarts.

public.cfg_flag (flag boolean PRIMARY KEY, v int) holds at most two rows, which
is where a boolean key occurs in practice: a singleton or config table. The
sidecar (the production qs-mirror, started by sidecar.sh) mirrors it. The rows
reach the mirror three ways: the snapshot (text form), the change stream
(pgoutput's 't'/'f') and Parquet read back at a restart or a compaction (a Go
bool). An UPDATE or DELETE finds its old row only if all three spell the key the
same way, so this script runs each step and restarts the sidecar between steps:

  0. snapshot of (true,1), (false,2)
  1. UPDATE v of the true row
  2. UPDATE that flips the key: DELETE the false row, then true -> false
  3. DELETE the (now) false row
  4. re-INSERT both keys in one transaction

After each step the script waits for the mirror to apply the primary's WAL,
restarts the sidecar, and checks, exiting 1 on any failure:

  - qs-verify reports MATCH (row by row, by key, every column)
  - a routed aggregate (decision side = mirror) equals the heap's

Use: BASE, PPORT, SPORT, HPORT, PG as validate/real/env.sh sets them.
QS_VERIFY_BIN defaults to $BASE/qs-verify.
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
HPORT = int(os.environ.get("HPORT", 5582))
PG = os.environ.get("PG", "/usr/lib/postgresql/17/bin")
MIRROR = os.environ.get("MIRROR", BASE + "/mirror")
VERIFY = os.environ.get("QS_VERIFY_BIN", BASE + "/qs-verify")
TABLE = "public.cfg_flag"
TABLES = TABLE

failures = []


def conn(port, db="app"):
    return psycopg.connect(f"host=/tmp port={port} dbname={db} user=postgres",
                           autocommit=True, prepare_threshold=None)


def psql_file(port, path):
    subprocess.run(["su", "postgres", "-c",
                    f"{PG}/psql -X -h /tmp -p {port} -U postgres -d app -q -v ON_ERROR_STOP=1 -f {path}"],
                   check=True)


def sidecar(cmd, tables=None):
    env = dict(os.environ)
    if tables:
        env["QS_TABLES_OVERRIDE"] = tables
    subprocess.run([os.path.join(HERE, "sidecar.sh"), cmd], env=env, check=True)


def wait_caught_up(timeout=300):
    p = conn(PPORT, "postgres")
    target = p.execute("SELECT pg_current_wal_lsn()::text").fetchone()[0]
    p.close()
    s = conn(SPORT)
    deadline = time.time() + timeout
    while time.time() < deadline:
        if s.execute("SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn", (target,)).fetchone()[0]:
            rows = s.execute("SELECT (applied_lsn::text)::pg_lsn >= %s::pg_lsn FROM quicksilver.mirror_status() "
                             "WHERE heap = %s::regclass", (target, TABLE)).fetchall()
            if len(rows) == 1 and rows[0][0]:
                s.close()
                return target
        time.sleep(0.5)
    s.close()
    raise SystemExit(f"FAIL: the mirror did not apply {target} within {timeout}s")


def verify(label):
    out = subprocess.run([VERIFY, "-dsn", f"host=/tmp port={PPORT} user=postgres dbname=app",
                          "-mirror", MIRROR, "-table", TABLE], capture_output=True, text=True)
    body = (out.stdout + out.stderr).strip()
    ok = out.returncode == 0 and "MATCH" in out.stdout.splitlines()
    print(f"   qs-verify [{label}]: {'MATCH' if ok else 'DIVERGED'}")
    if not ok:
        print("     " + body.replace("\n", "\n     ")[:1500])
        failures.append(f"{label}: qs-verify {TABLE} DIVERGED")
    return ok


ROUTED = "SELECT count(*), sum(v), count(*) FILTER (WHERE flag) FROM public.cfg_flag"


def routed_equals_heap(label):
    s = conn(SPORT)
    s.execute("SET quicksilver.min_rows = 1")
    s.execute("SET quicksilver.min_cost = 0")
    s.execute("SET quicksilver.negative_cache_ttl = 0")
    s.execute("SET quicksilver.route = 'heap'")
    heap = s.execute(ROUTED).fetchall()
    # The sidecar reports the commit's position one byte short of the replay position until more WAL
    # arrives, and a strict statement is answered by the heap until the report covers it. Poll for a
    # mirror answer (bounded), so the check is of the answer, not of that moment.
    t0 = time.time()
    while True:
        s.execute("SET quicksilver.route = 'auto'")
        got = s.execute(ROUTED).fetchall()
        side, reason = s.execute("SELECT side, reason FROM quicksilver.last_decision()").fetchone() or ("none", "")
        if side == "mirror" or time.time() - t0 > 30:
            break
        time.sleep(0.2)
    print(f"   waited {time.time() - t0:.1f} s for a mirror answer")
    s.close()
    ok = heap == got and side == "mirror"
    print(f"   routed [{label}]: side={side} heap={heap} routed={got}: {'ok' if ok else 'FAIL'}")
    if not ok:
        failures.append(f"{label}: routed answer {got} vs heap {heap} (side {side}, {reason})")
    return ok


def mutate(sql_list):
    p = conn(PPORT)
    p.execute("BEGIN")
    for q in sql_list:
        p.execute(q)
    p.execute("COMMIT")
    p.close()


def restart():
    sidecar("stop")
    sidecar("start", TABLES)


def check(label):
    wait_caught_up()
    restart()
    wait_caught_up()
    print(f"== {label}")
    verify(label)
    routed_equals_heap(label)


def main():
    print("== seed (primary): (true,1), (false,2)")
    psql_file(PPORT, os.path.join(HERE, "boolkey_tables.sql"))
    print("== sidecar: snapshot")
    sidecar("stop")
    # the table is new: a mirror directory left by an earlier run would be
    # resumed, not snapshotted
    subprocess.run(["rm", "-rf", os.path.join(MIRROR, "public.cfg_flag")], check=True)
    sidecar("start", TABLES)
    check("0 snapshot")

    mutate(["UPDATE public.cfg_flag SET v = 10 WHERE flag"])
    check("1 update v of the true row")

    mutate(["DELETE FROM public.cfg_flag WHERE NOT flag",
            "UPDATE public.cfg_flag SET flag = false WHERE flag"])
    check("2 update flips the key true -> false")

    mutate(["DELETE FROM public.cfg_flag WHERE NOT flag"])
    check("3 delete the row")

    mutate(["DELETE FROM public.cfg_flag",
            "INSERT INTO public.cfg_flag (flag, v) VALUES (true, 7), (false, 8)"])
    check("4 delete all and re-insert both keys")

    mutate(["UPDATE public.cfg_flag SET v = v + 1"])
    check("5 update both rows after the re-insert")

    if failures:
        print("FAIL:")
        for f in failures:
            print("  ", f)
        return 1
    print("PASS: boolean primary key mirrored through snapshot, stream, restarts and Parquet read-back")
    return 0


if __name__ == "__main__":
    sys.exit(main())
