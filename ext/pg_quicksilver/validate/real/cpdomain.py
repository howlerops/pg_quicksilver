#!/usr/bin/env python3
"""A join domain on a composite-key table, end to end.

public.cpd_line is keyed by (line, seq). Its owner column is a uuid that joins
public.cpd_owner.id through the join domain "own" (QS_JOIN_DOMAINS, set for this
sidecar by SIDECAR_ENV). The domain attaches to owner by value, so it is a
companion column on the mirror of a row that is not keyed by it.

The script checks, exiting 1 on any failure:

  1. bootstrap: the snapshot of the two tables under the domain. The routed join
     equals the heap's, the plan says "Join keys: ... rewritten to companions",
     and the join is answered by the mirror.
  2. churn: CP_WRITERS writers for CP_SECONDS. Each transaction mixes value
     updates; owner changes (to an existing owner, and to a new one, which grows
     the domain's dictionary); key-changing updates of (line, seq); deletes;
     delete then re-insert of a key; inserts. The sidecar is killed at half time
     and restarted.
  3. after catch-up: qs-verify MATCH for both tables (every column, by key); the
     routed join and aggregates equal the heap's, with the same plan check; the
     domain is not disabled; the sidecar is ready.

Use: BASE, PPORT, SPORT, HPORT, PG, MIRROR as validate/real/env.sh sets them.
CP_SECONDS (default 60), CP_WRITERS (default 3), QS_VERIFY_BIN.
"""
import json
import os
import random
import re
import subprocess
import sys
import threading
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
SECONDS = int(os.environ.get("CP_SECONDS", 60))
WRITERS = int(os.environ.get("CP_WRITERS", 3))
OWNERS = 2000
TABLES = ["public.cpd_owner", "public.cpd_line"]
# the one domain this sidecar is given: owner joins cpd_owner.id (cpdomain_tables.sql)
os.environ["SIDECAR_ENV"] = "QS_JOIN_DOMAINS='own=public.cpd_owner.id,public.cpd_line.owner'"

JOIN = ("SELECT o.name, count(*), sum(l.qty), count(l.note) "
        "FROM public.cpd_line l JOIN public.cpd_owner o ON o.id = l.owner GROUP BY o.name")
AGG = "SELECT count(*), sum(qty), count(DISTINCT owner), count(note) FROM public.cpd_line"

stats, errors, failures, waits = {}, [], [], []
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


def readyz():
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{HPORT}/readyz", timeout=5) as r:
            return r.status, json.loads(r.read().decode(errors="replace"))
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode(errors="replace") or "{}")


def metrics():
    with urllib.request.urlopen(f"http://127.0.0.1:{HPORT}/metrics", timeout=5) as r:
        return r.read().decode(errors="replace")


def lsn_int(text):
    hi, lo = text.split("/")
    return (int(hi, 16) << 32) | int(lo, 16)


def caught_up(before):
    """The sidecar has applied what was written after before: no lag, applied past
    before, stable across two polls a second apart."""
    deadline = time.time() + 300
    quiet, last = 0, None
    while time.time() < deadline:
        _, rep = readyz()
        applied = rep.get("applied_lsn", "0/0")
        if rep.get("lag_bytes", 1) == 0 and lsn_int(applied) > lsn_int(before) and applied == last:
            quiet += 1
            if quiet >= 2:
                return
        else:
            quiet = 0
        last = applied
        time.sleep(1.0)
    raise SystemExit("FAIL: the sidecar did not apply the writes")


def lsn_now():
    p = conn(PPORT, "postgres")
    v = p.execute("SELECT pg_current_wal_lsn()::text").fetchone()[0]
    p.close()
    return v


def owner_uuid(i):
    import hashlib
    return str(__import__("uuid").UUID(bytes=bytes.fromhex(hashlib.md5(("own-%d" % i).encode()).hexdigest())))


def writer(w):
    rnd = random.Random(9000 + w)
    c = conn(PPORT)
    n = 0
    try:
        while not stop.is_set():
            c.execute("BEGIN")
            for _ in range(rnd.randint(1, 4)):
                n += 1
                r = rnd.random()
                # this writer's lines: line % WRITERS == w, so no two writers share a key
                line = rnd.randrange(1, 25001)
                line = line - (line % WRITERS) + w
                if line < 1:
                    line = w + WRITERS
                seq = rnd.randint(1, 2)
                if r < 0.20:
                    c.execute("UPDATE public.cpd_line SET qty = qty + 1, note = %s WHERE line = %s AND seq = %s",
                              (f"w{w}-{n}", line, seq))
                    note("value update")
                elif r < 0.40:
                    # owner changes to an existing owner: the domain member changes
                    c.execute("UPDATE public.cpd_line SET owner = md5('own-' || %s)::uuid WHERE line = %s AND seq = %s",
                              (str(rnd.randint(1, OWNERS)), line, seq))
                    note("owner change")
                elif r < 0.45:
                    # an owner that did not exist: the domain's dictionary grows
                    key = f"new-{w}-{n}"
                    c.execute("INSERT INTO public.cpd_owner (id, name) VALUES (md5(%s)::uuid, %s) "
                              "ON CONFLICT DO NOTHING", (key, f"new {w}-{n}"))
                    c.execute("UPDATE public.cpd_line SET owner = md5(%s)::uuid WHERE line = %s AND seq = %s",
                              (key, line, seq))
                    note("owner to a new uuid")
                elif r < 0.60:
                    # a key-changing update: (line, seq) -> (line + WRITERS*k, seq), owner carried
                    nl = line + WRITERS * rnd.randint(25001, 26000)
                    c.execute("""UPDATE public.cpd_line SET line = %s
                                  WHERE line = %s AND seq = %s
                                    AND NOT EXISTS (SELECT 1 FROM public.cpd_line WHERE line = %s AND seq = %s)""",
                              (nl, line, seq, nl, seq))
                    note("key change")
                elif r < 0.72:
                    c.execute("DELETE FROM public.cpd_line WHERE line = %s AND seq = %s", (line, seq))
                    note("delete")
                elif r < 0.85:
                    c.execute("DELETE FROM public.cpd_line WHERE line = %s AND seq = %s", (line, seq))
                    c.execute("INSERT INTO public.cpd_line (line, seq, owner, qty, note) "
                              "VALUES (%s, %s, md5('own-' || %s)::uuid, 1, %s) ON CONFLICT DO NOTHING",
                              (line, seq, str(rnd.randint(1, OWNERS)), f"r{w}-{n}"))
                    note("delete+reinsert")
                else:
                    c.execute("INSERT INTO public.cpd_line (line, seq, owner, qty, note) "
                              "VALUES (%s, %s, md5('own-' || %s)::uuid, 2, %s) ON CONFLICT DO NOTHING",
                              (line, seq, str(rnd.randint(1, OWNERS)), f"i{w}-{n}"))
                    note("insert")
            c.execute("COMMIT")
            note("transactions")
    except Exception as e:  # noqa: BLE001
        with lock:
            errors.append(f"writer {w}: {e!r}")
        stop.set()
    finally:
        c.close()


def routed_equals_heap(label):
    """The join and the aggregate, routed on the standby, equal the heap's, the
    routed one is answered by the mirror, and its plan has the companion rewrite."""
    s = conn(SPORT)
    s.execute("SET quicksilver.min_rows = 1")
    s.execute("SET quicksilver.min_cost = 0")
    s.execute("SET quicksilver.negative_cache_ttl = 0")
    ok = True
    for q in (JOIN, AGG):
        # The router routes only a mirror that has caught up with the node (the
        # sidecar's applied LSN trails the node's replay by the non-mirrored WAL
        # in steady state), so a refusal is retried on the idle primary: the
        # routed answer is taken when it is routed, and compared with the heap's
        # answer taken on either side of it.
        for _ in range(240):
            s.execute("SET quicksilver.route = 'heap'")
            heap = s.execute(q).fetchall()
            s.execute("SET quicksilver.route = 'auto'")
            got = s.execute(q).fetchall()
            side, reason = s.execute("SELECT side, reason FROM quicksilver.last_decision()").fetchone() or ("none", "")
            if side == "mirror":
                break
            time.sleep(0.5)
        s.execute("SET quicksilver.route = 'heap'")
        heap2 = s.execute(q).fetchall()
        s.execute("SET quicksilver.route = 'auto'")
        # the plan the routed statement gets (joinburst.py takes it the same way)
        plan = "\n".join(r[0] for r in s.execute("EXPLAIN (COSTS OFF) " + q).fetchall())
        rewritten = "Join keys:" in plan
        # The companions are used only for a column this node reports complete, and that is
        # reported once the manifest carrying it is published (docs/40, "Join keys"). A routed
        # join that comes first, after the sidecar starts or after the domain turned incomplete,
        # runs on the mirror's own uuid columns: the same answer, a plainer plan. So the rewrite
        # is awaited here, and the wait is recorded; the answer was checked above, without waiting.
        if side == "mirror" and q == JOIN and not rewritten:
            t_wait = time.time()
            while not rewritten and time.time() - t_wait < 60:
                time.sleep(0.5)
                plan = "\n".join(r[0] for r in s.execute("EXPLAIN (COSTS OFF) " + q).fetchall())
                rewritten = "Join keys:" in plan
            print(f"   [{label}] the routed plan had no companions; {'rewritten' if rewritten else 'NOT rewritten'} "
                  f"after {time.time() - t_wait:.1f}s (the companions are reported once published)")
            waits.append(time.time() - t_wait)
        # an unordered result: compared as sorted rows (the join has no ORDER BY,
        # which the router does not take)
        key = lambda rows: sorted(repr(r) for r in rows)  # noqa: E731
        same = key(heap) == key(got) == key(heap2)
        good = same and side == "mirror"
        if q == JOIN:
            good = good and rewritten
        print(f"   [{label}] {'ok  ' if good else 'FAIL'} side={side} {reason!r} "
              f"companions={'yes' if rewritten else 'no'} equal={same}  {q[:60]}")
        if not good:
            ok = False
            failures.append(f"{label}: {q[:50]}: side {side}, equal {same}, companions {rewritten}; "
                            f"heap {heap[:2]} routed {got[:2]}")
    s.close()
    return ok


def verify(table, label):
    out = subprocess.run([VERIFY, "-dsn", f"host=/tmp port={PPORT} user=postgres dbname=app",
                          "-mirror", MIRROR, "-table", table], capture_output=True, text=True)
    ok = out.returncode == 0 and "MATCH" in out.stdout.splitlines()
    print(f"   qs-verify [{label}] {table}: {'MATCH' if ok else 'DIVERGED'}")
    if not ok:
        print("     " + (out.stdout + out.stderr).strip().replace("\n", "\n     ")[:1200])
        failures.append(f"{label}: qs-verify {table} DIVERGED")
    return ok


def disabled_domains():
    return [m for m in metrics().splitlines() if m.startswith("quicksilver_join_domain_disabled{") and not m.endswith(" 0")]


def main():
    print("== seed (primary)")
    psql_file(PPORT, os.path.join(HERE, "cpdomain_tables.sql"))
    print("== sidecar: snapshot under the domain")
    sidecar("stop")
    subprocess.run(["rm", "-rf"] + [os.path.join(MIRROR, t) for t in TABLES], check=True)
    sidecar("start", ",".join(TABLES))
    caught_up("0/0")
    print("   /readyz", readyz()[0])
    routed_equals_heap("bootstrap")
    for t in TABLES:
        verify(t, "bootstrap")

    print(f"== churn: {WRITERS} writers for {SECONDS}s; the sidecar is killed at half time")
    before = lsn_now()
    threads = [threading.Thread(target=writer, args=(w,)) for w in range(WRITERS)]
    for th in threads:
        th.start()
    time.sleep(SECONDS / 2)
    print("   kill -9 the sidecar")
    sidecar("kill9")
    time.sleep(2)
    print("   restart the sidecar")
    sidecar("start", ",".join(TABLES))
    time.sleep(SECONDS / 2)
    stop.set()
    for th in threads:
        th.join()
    print("   writes:", dict(sorted(stats.items())))
    if errors:
        failures.extend(errors)

    print("== catch up, then verify")
    caught_up(before)
    for t in TABLES:
        verify(t, "after churn")
    routed_equals_heap("after churn")
    dis = disabled_domains()
    if dis:
        failures.append(f"the domain is disabled: {dis}")
    st, rep = readyz()
    if st != 200 or rep.get("halted_tables"):
        failures.append(f"sidecar not ready or halted tables: {st} {rep.get('halted_tables')}")
    log = open(os.path.join(BASE, "mirror.log"), errors="replace").read()
    if "panic" in log:
        failures.append("the sidecar log has a panic")

    if failures:
        print("FAIL:")
        for f in failures:
            print("  ", f)
        return 1
    print("PASS: a join domain on a composite-key table: bootstrap, churn, kill and restart, routed = heap")
    return 0


if __name__ == "__main__":
    sys.exit(main())
