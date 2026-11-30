#!/usr/bin/env python3
"""ALTER TABLE on a mirrored table's primary key or replica identity, end to end.

Six tables (alterkey_seed.sql), each changed by one ALTER TABLE while the sidecar
mirrors it, then written to with statements that use the NEW identity:

  k_pk     PRIMARY KEY (id) -> PRIMARY KEY (other)                 single -> single
  k_add    PRIMARY KEY (id) -> PRIMARY KEY (id, region)            single -> composite
  k_drop   PRIMARY KEY (id, region) -> PRIMARY KEY (id)            composite -> single
  k_ident  REPLICA IDENTITY DEFAULT -> NOTHING                     no old tuple on UPDATE/DELETE
  k_full   REPLICA IDENTITY DEFAULT -> FULL                        old tuple carries every column
  k_idx    REPLICA IDENTITY DEFAULT -> USING INDEX (a unique, non-PK index)

The sidecar must never be silently wrong. The acceptable outcomes are (1) the
table is re-keyed correctly and matches the heap row by row, or (2) the table
is halted, with a reason in the log and in /readyz, reads of it are answered
from the heap, and the documented halted-table procedure (a REBUILD file, then a
restart) brings it back and it then matches the heap.

The script runs: the DDL and writes; a catch-up; a check (per table, MATCH with
qs-verify and routed = heap, or halted with a reason and routed = heap); then the
recovery of every halted table by REBUILD, and the same check again. Exit 1 on
any table that is silently wrong.

Use: BASE, PPORT, SPORT, HPORT, PG, MIRROR as validate/real/env.sh sets them.
QS_VERIFY_BIN defaults to $BASE/qs-verify.
"""
import json
import os
import subprocess
import sys
import time
import urllib.request

import psycopg

HERE = os.path.dirname(os.path.abspath(__file__))
BASE = os.environ.get("BASE", "/var/lib/postgresql/qsint")
PPORT = int(os.environ.get("PPORT", 5580))
SPORT = int(os.environ.get("SPORT", 5581))
HPORT = int(os.environ.get("HPORT", 5582))
PG = os.environ.get("PG", "/usr/lib/postgresql/17/bin")
MIRROR = os.environ.get("MIRROR", BASE + "/mirror")
VERIFY = os.environ.get("QS_VERIFY_BIN", BASE + "/qs-verify")

TABLES = ["public.k_pk", "public.k_add", "public.k_drop", "public.k_ident", "public.k_full", "public.k_idx"]
# the aggregate the routed side must equal the heap's on, per table
AGG = {
    "public.k_pk": "SELECT count(*), sum(other), count(v) FROM public.k_pk",
    "public.k_add": "SELECT count(*), count(DISTINCT id), sum(length(region)) FROM public.k_add",
    "public.k_drop": "SELECT count(*), sum(id), count(v) FROM public.k_drop",
    "public.k_ident": "SELECT count(*), sum(id), count(v) FROM public.k_ident",
    "public.k_full": "SELECT count(*), sum(id), count(v) FROM public.k_full",
    "public.k_idx": "SELECT count(*), sum(code), count(v) FROM public.k_idx",
}

# The DDL, one statement per table, then writes that use the new identity.
DDL = {
    "public.k_pk": ["ALTER TABLE public.k_pk DROP CONSTRAINT k_pk_pkey, ADD PRIMARY KEY (other)"],
    "public.k_add": ["ALTER TABLE public.k_add DROP CONSTRAINT k_add_pkey, ADD PRIMARY KEY (id, region)"],
    "public.k_drop": ["ALTER TABLE public.k_drop DROP CONSTRAINT k_drop_pkey, ADD PRIMARY KEY (id)"],
    "public.k_ident": ["ALTER TABLE public.k_ident REPLICA IDENTITY NOTHING"],
    "public.k_full": ["ALTER TABLE public.k_full REPLICA IDENTITY FULL"],
    "public.k_idx": ["ALTER TABLE public.k_idx REPLICA IDENTITY USING INDEX k_idx_code_key"],
}
WRITES = {
    "public.k_pk": [
        "UPDATE public.k_pk SET v = 'changed' WHERE other BETWEEN 100001 AND 100005",
        "UPDATE public.k_pk SET other = other + 1000000 WHERE other BETWEEN 100010 AND 100020",
        "DELETE FROM public.k_pk WHERE other BETWEEN 100030 AND 100035",
        "INSERT INTO public.k_pk VALUES (2000, 200000, 'new')",
    ],
    "public.k_add": [
        "INSERT INTO public.k_add VALUES (5, 'z', 'dup id, new region')",
        "UPDATE public.k_add SET v = 'changed' WHERE id = 7 AND region = 'r1'",
        "DELETE FROM public.k_add WHERE id = 9 AND region = 'r0'",
        "UPDATE public.k_add SET region = 'q' WHERE id = 8",
    ],
    "public.k_drop": [
        "UPDATE public.k_drop SET v = 'changed' WHERE id = 10",
        "DELETE FROM public.k_drop WHERE id = 11",
        "INSERT INTO public.k_drop VALUES (2000, 'a', 'new')",
    ],
    # PostgreSQL refuses UPDATE and DELETE on a table with REPLICA IDENTITY
    # NOTHING while its publication publishes them, so only inserts can be
    # written: the source itself keeps the stream free of unkeyed changes.
    "public.k_ident": [
        "INSERT INTO public.k_ident VALUES (2000, 'new')",
        "INSERT INTO public.k_ident VALUES (2001, 'new2')",
    ],
    "public.k_full": [
        "UPDATE public.k_full SET v = 'changed' WHERE id = 20",
        "UPDATE public.k_full SET id = id + 100000 WHERE id BETWEEN 30 AND 33",
        "DELETE FROM public.k_full WHERE id = 40",
    ],
    "public.k_idx": [
        "UPDATE public.k_idx SET v = 'changed' WHERE id = 20",
        "UPDATE public.k_idx SET code = code + 1000000 WHERE id BETWEEN 30 AND 33",
        "DELETE FROM public.k_idx WHERE id = 40",
    ],
}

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
            s.close()
            return target
        time.sleep(0.5)
    s.close()
    raise SystemExit(f"FAIL: the standby did not replay {target} within {timeout}s")


def lsn_now():
    p = conn(PPORT, "postgres")
    target = p.execute("SELECT pg_current_wal_lsn()::text").fetchone()[0]
    p.close()
    return target


def lsn_int(text):
    hi, lo = text.split("/")
    return (int(hi, 16) << 32) | int(lo, 16)


def mirror_applied_caught_up(before):
    """The sidecar has applied the writes made after the WAL position before:
    its applied LSN has moved past before, its report shows no lag, and that holds
    twice in a row a second apart with applied_lsn unchanged. A commit's LSN is
    below the WAL position after it, so the position is not compared with the
    applied LSN directly."""
    deadline = time.time() + 300
    quiet, last = 0, None
    while time.time() < deadline:
        _, body = readyz()
        rep = json.loads(body)
        applied = rep.get("applied_lsn", "0/0")
        moved = before is None or lsn_int(applied) > lsn_int(before)
        if rep.get("lag_bytes", 1) == 0 and moved and applied == last:
            quiet += 1
            if quiet >= 2:
                return
        else:
            quiet = 0
        last = applied
        time.sleep(1.0)
    raise SystemExit("FAIL: the sidecar did not apply the writes")


def halted_tables():
    """The tables /readyz reports as halted, with their reasons."""
    _, body = readyz()
    return json.loads(body).get("halted_tables", {}) or {}


def metric_halted(table):
    with urllib.request.urlopen(f"http://127.0.0.1:{HPORT}/metrics", timeout=5) as r:
        text = r.read().decode(errors="replace")
    return any(line.startswith("quicksilver_table_halted{") and f'table="{table}"' in line
               for line in text.splitlines())


def readyz():
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{HPORT}/readyz", timeout=5) as r:
            return r.status, r.read().decode(errors="replace")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode(errors="replace")


def verify(table):
    out = subprocess.run([VERIFY, "-dsn", f"host=/tmp port={PPORT} user=postgres dbname=app",
                          "-mirror", MIRROR, "-table", table], capture_output=True, text=True)
    body = (out.stdout + out.stderr).strip()
    return out.returncode == 0 and "MATCH" in out.stdout.splitlines(), body


def routed_vs_heap(table):
    s = conn(SPORT)
    s.execute("SET quicksilver.min_rows = 1")
    s.execute("SET quicksilver.min_cost = 0")
    s.execute("SET quicksilver.negative_cache_ttl = 0")
    q = AGG[table]
    s.execute("SET quicksilver.route = 'heap'")
    heap = s.execute(q).fetchall()
    s.execute("SET quicksilver.route = 'auto'")
    got = s.execute(q).fetchall()
    side, reason = s.execute("SELECT side, reason FROM quicksilver.last_decision()").fetchone() or ("none", "")
    s.close()
    return heap == got, side, heap, got, reason


def check(label, expect_halted):
    """Per table: MATCH and routed = heap, or halted with a reason (in /readyz and
    /metrics) and routed = heap, with the reason on the routed decision."""
    print(f"== {label}")
    status, body = readyz()
    print(f"   /readyz {status}")
    halted = halted_tables()
    result = {}
    for t in TABLES:
        same, side, heap, got, reason = routed_vs_heap(t)
        if t in halted:
            state = "halted"
            if not expect_halted:
                failures.append(f"{label}: {t}: still halted after the rebuild: {halted[t][:160]}")
            if not metric_halted(t):
                failures.append(f"{label}: {t}: halted, but /metrics does not report it")
            print(f"   {t:<16} halted    routed side={side:<6} routed={got} heap={heap} "
                  f"{'same' if same else 'DIFFERENT'}")
            print(f"       reason: {halted[t][:200]}")
            print(f"       routed decision: {reason}")
        else:
            ok_mirror, vbody = verify(t)
            state = "MATCH" if ok_mirror else "DIVERGED"
            print(f"   {t:<16} {state:<9} routed side={side:<6} routed={got} heap={heap} "
                  f"{'same' if same else 'DIFFERENT'}")
            if state == "DIVERGED":
                print("       " + vbody.replace("\n", "\n       ")[:600])
                failures.append(f"{label}: {t}: mirror silently wrong (qs-verify DIVERGED)")
        result[t] = state
        if not same:
            failures.append(f"{label}: {t}: routed answer {got} differs from heap {heap}")
        if state == "halted" and side == "mirror":
            failures.append(f"{label}: {t}: halted but still routed to the mirror")
    return result, body


def main():
    print("== seed (primary)")
    psql_file(PPORT, os.path.join(HERE, "alterkey_seed.sql"))
    print("== sidecar: snapshot of the six tables")
    sidecar("stop")
    subprocess.run(["rm", "-rf"] + [os.path.join(MIRROR, t) for t in TABLES], check=True)
    sidecar("start", ",".join(TABLES))
    wait_caught_up()
    result, _ = check("0 before the ALTER", expect_halted=False)

    print("== ALTER TABLE and writes on the new identity")
    before = lsn_now()
    p = conn(PPORT)
    for t in TABLES:
        for stmt in DDL[t]:
            p.execute(stmt)
        for stmt in WRITES[t]:
            p.execute(stmt)
    p.close()
    wait_caught_up()
    mirror_applied_caught_up(before)

    print("== restart the sidecar, then check")
    sidecar("stop")
    sidecar("start", ",".join(TABLES))
    wait_caught_up()
    time.sleep(3)
    result, body = check("1 after the ALTER", expect_halted=True)

    halted = [t for t, s in result.items() if s == "halted"]
    # tables whose halt cause is the replica identity, which a rebuild cannot cure
    identity_bad = [t for t in halted if t in ("public.k_ident", "public.k_idx")]
    if halted:
        print("== recovery, step 1: REBUILD every halted table, identity still as it was")
        for t in halted:
            open(os.path.join(MIRROR, t, "REBUILD"), "w").close()
        log_from = os.path.getsize(os.path.join(BASE, "mirror.log"))
        sidecar("stop")
        sidecar("start", ",".join(TABLES))
        wait_caught_up()
        mirror_applied_caught_up(None)
        still = halted_tables()
        with open(os.path.join(BASE, "mirror.log"), "rb") as f:
            f.seek(log_from)
            log = f.read().decode(errors="replace")
        for t in halted:
            if t in identity_bad:
                if t not in still:
                    failures.append(f"recovery 1: {t}: rebuilt while its replica identity still breaks the key")
                if "rebuild refused" not in log:
                    failures.append(f"recovery 1: {t}: no 'rebuild refused' in the log")
            elif t in still:
                failures.append(f"recovery 1: {t}: still halted after a rebuild with no cause left")
        print("   refused, as they must be:", [t for t in identity_bad if t in still])

        print("== recovery, step 2: the replica identity set to DEFAULT, then REBUILD those tables")
        before = lsn_now()
        p = conn(PPORT)
        for t in identity_bad:
            p.execute(f"ALTER TABLE {t} REPLICA IDENTITY DEFAULT")
        p.close()
        wait_caught_up()
        mirror_applied_caught_up(before)
        for t in still:
            open(os.path.join(MIRROR, t, "REBUILD"), "w").close()
        sidecar("stop")
        sidecar("start", ",".join(TABLES))
        wait_caught_up()
        mirror_applied_caught_up(None)
        check("2 after the REBUILD", expect_halted=False)

    if failures:
        print("FAIL:")
        for f in failures:
            print("  ", f)
        return 1
    print("PASS: every changed key was re-keyed or halted with a reason, and no table was silently wrong")
    return 0


if __name__ == "__main__":
    sys.exit(main())
