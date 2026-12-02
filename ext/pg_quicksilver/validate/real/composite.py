#!/usr/bin/env python3
"""Composite primary keys, end to end: mirrored, written, killed, verified, routed.

Two tables with composite keys, seeded with 200,000 rows each by
composite_tables.sql:

    public.cp_links     PRIMARY KEY (a_id uuid, tag_id int)
    public.cp_lineitem  PRIMARY KEY (orderkey bigint, linenumber int)

The sidecar (the production qs-mirror, started by sidecar.sh) mirrors both. Then
CP_WRITERS connections write to the primary for CP_SECONDS. Every transaction
mixes what a composite key has to survive:

    value updates; updates that change ONE member of the key (old key plus new
    tuple on the stream); updates that change both members; deletes; deletes
    followed by a re-insert of the same key in the same transaction; inserts.

Each writer owns a disjoint part of each key space (a_id, or orderkey, by its
residue), so no two writers ever collide on a key and the writes can run freely.

Halfway through, the sidecar is killed with SIGKILL and started again: it must
resume from its own state and the stream, and catch up.

When the writers stop and the standby has replayed and the mirror has applied
the primary's WAL, the script checks, exiting 1 on any failure:

  1. qs-verify (row checksums over every column, and per-key explanation on a
     difference) reports MATCH for both tables against the primary's heap;
  2. the same aggregates on the standby, routed (quicksilver.route = auto,
     decision side = mirror) and heap (route = heap), are equal row for row;
  3. the sidecar is still ready and its log has no panic.

Use: BASE, PPORT, SPORT, HPORT, PG (and PG_LIBDIR) as validate/real/env.sh sets
them. CP_SECONDS (default 120), CP_WRITERS (default 4), QS_VERIFY_BIN (default
$BASE/qs-verify).
"""
import os
import random
import subprocess
import sys
import threading
import time
import uuid

import psycopg

HERE = os.path.dirname(os.path.abspath(__file__))
BASE = os.environ.get("BASE", "/var/lib/postgresql/qsint")
PPORT = int(os.environ.get("PPORT", 5580))
SPORT = int(os.environ.get("SPORT", 5581))
PG = os.environ.get("PG", "/usr/lib/postgresql/17/bin")
MIRROR = os.environ.get("MIRROR", BASE + "/mirror")
VERIFY = os.environ.get("QS_VERIFY_BIN", BASE + "/qs-verify")
SECONDS = int(os.environ.get("CP_SECONDS", 120))
WRITERS = int(os.environ.get("CP_WRITERS", 4))
ROWS = 200_000
ORDERS = 50_000
LINK_UUIDS = [str(uuid.UUID(bytes=bytes.fromhex(__import__("hashlib").md5(("cp-%d" % a).encode()).hexdigest())))
              for a in range(1, 20_001)]
TABLES = "public.cp_links,public.cp_lineitem"

stats = {}
errors = []
lock = threading.Lock()
stop = threading.Event()


def note(kind):
    with lock:
        stats[kind] = stats.get(kind, 0) + 1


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


def writer(w):
    rnd = random.Random(7000 + w)
    c = conn(PPORT)
    mine_links = [u for i, u in enumerate(LINK_UUIDS) if i % WRITERS == w]
    mine_orders = [o for o in range(1, ORDERS + 1) if o % WRITERS == w]
    n = 0
    try:
        while not stop.is_set():
            c.execute("BEGIN")
            for _ in range(rnd.randint(1, 4)):
                n += 1
                tag = f"w{w}-{n}"
                if rnd.random() < 0.5:
                    a = rnd.choice(mine_links)
                    t = rnd.randint(1, 30)
                    r = rnd.random()
                    if r < 0.35:
                        c.execute("UPDATE public.cp_links SET note = %s, qty = qty + 1 WHERE a_id = %s AND tag_id = %s",
                                  (tag, a, t))
                        note("link update")
                    elif r < 0.60:
                        # one member of the key changes: old key + new tuple on the stream
                        nt = rnd.randint(31, 60)
                        c.execute("""UPDATE public.cp_links SET tag_id = %s
                                      WHERE a_id = %s AND tag_id = %s
                                        AND NOT EXISTS (SELECT 1 FROM public.cp_links WHERE a_id = %s AND tag_id = %s)""",
                                  (nt, a, t, a, nt))
                        note("link move")
                    elif r < 0.75:
                        c.execute("DELETE FROM public.cp_links WHERE a_id = %s AND tag_id = %s", (a, t))
                        note("link delete")
                    elif r < 0.90:
                        c.execute("DELETE FROM public.cp_links WHERE a_id = %s AND tag_id = %s", (a, t))
                        c.execute("INSERT INTO public.cp_links (a_id, tag_id, note, qty) VALUES (%s, %s, %s, 0) "
                                  "ON CONFLICT DO NOTHING", (a, t, tag))
                        note("link delete+reinsert")
                    else:
                        c.execute("INSERT INTO public.cp_links (a_id, tag_id, note, qty) VALUES (%s, %s, %s, 1) "
                                  "ON CONFLICT DO NOTHING", (a, t, tag))
                        note("link insert")
                else:
                    o = rnd.choice(mine_orders)
                    ln = rnd.randint(1, 4)
                    r = rnd.random()
                    if r < 0.35:
                        c.execute("UPDATE public.cp_lineitem SET quantity = quantity + 1, comment = %s "
                                  "WHERE orderkey = %s AND linenumber = %s", (tag, o, ln))
                        note("line update")
                    elif r < 0.55:
                        nl = rnd.randint(5, 8)
                        c.execute("""UPDATE public.cp_lineitem SET linenumber = %s
                                      WHERE orderkey = %s AND linenumber = %s
                                        AND NOT EXISTS (SELECT 1 FROM public.cp_lineitem WHERE orderkey = %s AND linenumber = %s)""",
                                  (nl, o, ln, o, nl))
                        note("line move")
                    elif r < 0.70:
                        # the orderkey member changes, to a key of this writer's residue
                        new = o + WRITERS * rnd.randint(ORDERS, 3 * ORDERS)
                        c.execute("""UPDATE public.cp_lineitem SET orderkey = %s
                                      WHERE orderkey = %s AND linenumber = %s
                                        AND NOT EXISTS (SELECT 1 FROM public.cp_lineitem WHERE orderkey = %s AND linenumber = %s)""",
                                  (new, o, ln, new, ln))
                        note("order move")
                    elif r < 0.85:
                        c.execute("DELETE FROM public.cp_lineitem WHERE orderkey = %s AND linenumber = %s", (o, ln))
                        note("line delete")
                    else:
                        c.execute("DELETE FROM public.cp_lineitem WHERE orderkey = %s AND linenumber = %s", (o, ln))
                        c.execute("INSERT INTO public.cp_lineitem (orderkey, linenumber, quantity, status, comment) "
                                  "VALUES (%s, %s, 1, 'R', %s) ON CONFLICT DO NOTHING", (o, ln, tag))
                        note("line delete+reinsert")
            c.execute("COMMIT")
            note("transactions")
    except Exception as e:  # noqa: BLE001 - reported, and the run fails
        with lock:
            errors.append(f"writer {w}: {e!r}")
        stop.set()
    finally:
        c.close()


def wait_caught_up(timeout=300):
    p = conn(PPORT, "postgres")
    target = p.execute("SELECT pg_current_wal_lsn()::text").fetchone()[0]
    p.close()
    s = conn(SPORT)
    deadline = time.time() + timeout
    while time.time() < deadline:
        replayed = s.execute("SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn", (target,)).fetchone()[0]
        if replayed:
            rows = s.execute("SELECT (applied_lsn::text)::pg_lsn >= %s::pg_lsn FROM quicksilver.mirror_status() "
                             "WHERE heap IN ('public.cp_links'::regclass, 'public.cp_lineitem'::regclass)",
                             (target,)).fetchall()
            if len(rows) == 2 and all(r[0] for r in rows):
                s.close()
                return target
        time.sleep(0.5)
    s.close()
    raise SystemExit(f"FAIL: the mirror did not apply {target} within {timeout}s")


def verify(table):
    out = subprocess.run([VERIFY, "-dsn", f"host=/tmp port={PPORT} user=postgres dbname=app",
                          "-mirror", MIRROR, "-table", table], capture_output=True, text=True)
    print(out.stdout.strip())
    return out.returncode == 0 and "MATCH" in out.stdout.splitlines()


ROUTED = [
    "SELECT count(*), sum(qty), sum(tag_id) FROM public.cp_links",
    "SELECT tag_id, count(*), sum(qty) FROM public.cp_links GROUP BY tag_id ORDER BY tag_id",
    "SELECT count(*), sum(quantity) FROM public.cp_lineitem",
    "SELECT status, count(*), sum(quantity) FROM public.cp_lineitem GROUP BY status ORDER BY count(*), sum(quantity)",
    "SELECT linenumber, count(*), sum(quantity) FROM public.cp_lineitem GROUP BY linenumber ORDER BY linenumber",
]


ROUTABLE_WAIT = float(os.environ.get("CP_ROUTABLE_WAIT", 30))


def mirror_state(s):
    return s.execute("SELECT heap, applied_lsn, fresh, left(reason, 160) FROM quicksilver.mirror_status() "
                     "WHERE heap IN ('public.cp_links'::regclass, 'public.cp_lineitem'::regclass)").fetchall()


def routed_equals_heap():
    """Each statement is routed once the sidecar has reported the writers' last commit.

    The writers stop, and the sidecar is still reporting the last few records. Until it has, a statement
    is answered by the heap (quicksilver.max_lag = 0, the default): correct, but not what this check is
    for. So each routed statement is polled (CP_ROUTABLE_WAIT seconds at most) until its decision is a
    mirror, and the time it took is printed. A statement that never becomes routable fails; the mirror
    state is printed at the first refusal, and again at the end of the wait if it failed.
    """
    s = conn(SPORT)
    s.execute("SET quicksilver.min_rows = 1000")
    s.execute("SET quicksilver.min_cost = 5")
    s.execute("SET quicksilver.negative_cache_ttl = 0")
    ok = True
    for q in ROUTED:
        s.execute("SET quicksilver.route = 'heap'")
        heap = s.execute(q).fetchall()
        t0 = time.time()
        first = None
        while True:
            s.execute("SET quicksilver.route = 'auto'")
            got = s.execute(q).fetchall()
            decision = s.execute("SELECT side, reason FROM quicksilver.last_decision()").fetchone()
            side, reason = decision if decision else ("none", "no decision")
            if side == "mirror" or time.time() - t0 > ROUTABLE_WAIT:
                break
            if first is None:
                first = (reason, mirror_state(s))
            time.sleep(0.1)
        same = heap == got
        print(f"{'ok  ' if same and side == 'mirror' else 'FAIL'} side={side:<6} waited={time.time() - t0:5.2f}s {q[:70]}")
        if first is not None:
            print(f"       first refusal: {first[0][:200]}")
            for row in first[1]:
                print(f"       at refusal  {row}")
        if not same or side != "mirror":
            ok = False
            print(f"       heap  {heap[:3]}\n       auto  {got[:3]}")
            for row in mirror_state(s):
                print(f"       after wait  {row}")
    s.close()
    return ok


def main():
    failures = []
    print("== seed (primary)")
    psql_file(PPORT, os.path.join(HERE, "composite_tables.sql"))
    print("== sidecar: start mirroring the two composite tables")
    sidecar("stop")
    sidecar("start", TABLES)
    wait_caught_up()

    print(f"== writes: {WRITERS} writers for {SECONDS}s; the sidecar is killed at half time")
    threads = [threading.Thread(target=writer, args=(w,)) for w in range(WRITERS)]
    for th in threads:
        th.start()
    time.sleep(SECONDS / 2)
    print("   kill -9 the sidecar")
    sidecar("kill9")
    time.sleep(2)
    print("   restart the sidecar")
    sidecar("start", TABLES)
    time.sleep(SECONDS / 2)
    stop.set()
    for th in threads:
        th.join()
    print("   writes:", dict(sorted(stats.items())))
    if errors:
        failures.extend(errors)

    print("== catch up")
    target = wait_caught_up()
    print("   applied through", target)

    print("== verify heap = mirror, every column, by key")
    for table in ("public.cp_links", "public.cp_lineitem"):
        if not verify(table):
            failures.append(f"qs-verify: {table} DIVERGED")

    print("== routed = heap on the standby")
    if not routed_equals_heap():
        failures.append("routed answers differ from heap, or were not routed")

    print("== sidecar health")
    out = subprocess.run(["curl", "-s", "-o", "/dev/null", "-w", "%{http_code}",
                          f"http://127.0.0.1:{os.environ.get('HPORT', 5582)}/readyz"],
                         capture_output=True, text=True)
    if out.stdout.strip() != "200":
        failures.append("sidecar not ready after the run")
    log = open(os.path.join(BASE, "mirror.log"), errors="replace").read()
    if "panic" in log:
        failures.append("the sidecar log has a panic")

    if failures:
        print("FAIL:")
        for f in failures:
            print("  ", f)
        return 1
    print("PASS: composite keys mirrored, written, killed and verified")
    return 0


if __name__ == "__main__":
    sys.exit(main())
