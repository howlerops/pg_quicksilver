#!/usr/bin/env python3
"""Strict freshness past the statement's position, when the report moves past it on WAL that is
not for the mirrored table.

A strict statement on the standby takes its position R (the replay position when it plans) and
waits, if the mirror is behind R, for the sidecar's report to cover R. The sidecar is started
while the statement waits, and the primary writes one WAL record that is not for the table
(pg_logical_emit_message writes no table change) after the statement planned and before the
sidecar reports. The report then covers R and goes past it, to the end of that record. The
table has no change after R, so the mirror is the table as the statement sees it, and the
statement must be routed. Before the report carried the last change to the table, the
statement went to the heap for being past R (the exact-position rule).

Each round: the sidecar stops; a strict statement with quicksilver.freshness_wait = 60s starts
on a thread and is seen waiting (pg_stat_activity: wait event QuicksilverFreshness); one
non-table message is emitted on the primary; the sidecar starts; the statement must be answered
by the mirror and equal the heap's answer.

Exit status 1 if a round is answered by the heap or differs from the heap.
"""
import os, subprocess, sys, threading, time
import psycopg

PPORT, SPORT = int(os.environ.get("PPORT", 5580)), int(os.environ.get("SPORT", 5581))
BASE = os.environ.get("BASE", "/var/lib/postgresql/qsint")
PG = os.environ.get("PG", "/usr/lib/postgresql/17/bin")
HERE = os.path.dirname(os.path.abspath(__file__))
Q = "SELECT count(*), sum(amount) FROM public.orders"
ROUNDS = int(os.environ.get("ROUNDS", 3))
FAIL = []


def conn(port, *settings):
    c = psycopg.connect(f"host=/tmp port={port} dbname=app user=postgres", autocommit=True, prepare_threshold=None)
    for s in settings:
        c.execute(s)
    return c


def say(ok, text):
    print(f"[{'ok' if ok else 'FAIL'}] {text}", flush=True)
    if not ok:
        FAIL.append(text)


def sidecar(what):
    return subprocess.run([os.path.join(HERE, "sidecar.sh"), what]).returncode


def diagnose(rnd, before, s, detail):
    """Per failing round: the position the statement used (mirror_status().now), the standby's replay
    position (pg_last_wal_replay_lsn()), the mirror's applied LSN and why, and the WAL around the
    statement's position (pg_waldump of the standby's pg_wal: the record in progress, if any)."""
    now, applied, fresh, why = s.execute("SELECT now::text, applied_lsn::text, fresh, why FROM quicksilver.mirror_status() "
                                         "WHERE heap = 'public.orders'::regclass").fetchone()
    replay = s.execute("SELECT pg_last_wal_replay_lsn()::text").fetchone()[0]
    print(f"  round {rnd} diagnosis: the message before {before}; statement position {now}; replay {replay}; "
          f"mirror applied {applied}; fresh {fresh}; why: {why}; decision: {detail[:300]}", flush=True)
    if not now:
        return
    hi, lo = (int(x, 16) for x in now.split("/"))
    pos = (hi << 32) + lo
    lo_s = f"{(pos - 4096) >> 32:X}/{(pos - 4096) & 0xFFFFFFFF:X}"
    hi_s = f"{(pos + 256) >> 32:X}/{(pos + 256) & 0xFFFFFFFF:X}"
    try:
        out = subprocess.run([os.path.join(PG, "pg_waldump"), "-p", os.path.join(BASE, "standby", "pg_wal"),
                              "-s", lo_s, "-e", hi_s], capture_output=True, text=True, timeout=60)
        print(f"  round {rnd} WAL around {now}:", flush=True)
        for line in (out.stdout + out.stderr).splitlines()[-6:]:
            print("    " + line, flush=True)
    except (OSError, subprocess.SubprocessError) as e:
        print(f"  round {rnd} pg_waldump: {e}", flush=True)


def main():
    p = conn(PPORT)
    s = conn(SPORT)
    heap = conn(SPORT, "SET quicksilver.route = heap")
    # the sidecar is running, and the standby has replayed what the primary has written
    sidecar("start")
    upto = p.execute("SELECT pg_current_wal_lsn()::text").fetchone()[0]  # the standby catches up with the primary
    for _ in range(600):
        if s.execute("SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn", (upto,)).fetchone()[0]:
            break
        time.sleep(0.1)
    for rnd in range(1, ROUNDS + 1):
        sidecar("stop")
        before = p.execute("SELECT pg_logical_emit_message(false, 'qs_position', 'before')::text").fetchone()[0]
        for _ in range(600):  # the statement must plan after the standby has replayed it
            if s.execute("SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn", (before,)).fetchone()[0]:
                break
            time.sleep(0.01)
        out = {}

        def statement():
            c = conn(SPORT, "SET quicksilver.freshness_wait = '60s'")
            out["r"] = c.execute(Q).fetchone()
            out["d"] = c.execute("SELECT side, reason, detail FROM quicksilver.last_decision()").fetchone()

        th = threading.Thread(target=statement)
        th.start()
        seen = False
        for _ in range(200):
            seen = s.execute("SELECT count(*) > 0 FROM pg_stat_activity WHERE wait_event = 'QuicksilverFreshness'").fetchone()[0]
            if seen:
                break
            time.sleep(0.05)
        if not seen:
            say(False, f"round {rnd}: the statement never waited for the mirror")
        p.execute("SELECT pg_logical_emit_message(false, 'qs_position', 'after the statement planned')")
        sidecar("start")
        th.join()
        hr = heap.execute(Q).fetchone()
        side, reason, detail = out["d"]
        ok = side == "mirror" and out["r"] == hr
        say(ok,
            f"round {rnd}: a message that is not the table's, after the statement planned: answered by the {side} "
            f"({reason}: {detail[:200]}), equal to the heap: {out['r'] == hr}")
        if not ok:
            diagnose(rnd, before, s, detail)
    print("FAILED: %d" % len(FAIL) if FAIL else "all ok")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
