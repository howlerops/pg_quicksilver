#!/usr/bin/env python3
"""Does WAL that carries no commit for a mirrored table leave its report behind?

An idle cluster. For each kind of write below, the primary does it, then the
standby is polled for strict routing (default freshness, route = auto,
min_rows = 0) of public.customers, a mirrored table nobody writes. Reported,
per kind: the seconds until the statement is routed, and the largest gap
between the standby's replay position and the customers report, in bytes, over
the first poll that is routed (the gap is what a strict read would refuse).

  unmirrored-commit   a commit that touches an unmirrored table (idle_wal_t)
  unmirrored-vacuum   a VACUUM of that table, then a CHECKPOINT: WAL with
                      commits only for an unmirrored table, and checkpoint records
  no-commit           pg_logical_emit_message(transactional => false): WAL with
                      NO commit at all, plus a CHECKPOINT

Environment as the other real/ scripts: BASE, PPORT, SPORT, PG. Usage:
idle_wal.py [timeout_seconds=20]. Exit status 1 if any kind is not routed
within the timeout.
"""
import os, re, subprocess, sys, time
import psycopg

PPORT = int(os.environ.get("PPORT", 5580))
SPORT = int(os.environ.get("SPORT", 5581))
PG = os.environ.get("PG", "/usr/lib/postgresql/17/bin")
Q = "SELECT count(*) FROM public.customers"


def lsn(s):
    hi, lo = s.split("/")
    return (int(hi, 16) << 32) | int(lo, 16)


def poll(s, timeout):
    """Poll strict routing of customers until it is routed. Returns (seconds, largest gap in bytes
    the router refused for, polls), where the gap is the WAL bytes the report trailed the node by."""
    t0 = time.time()
    polls = 0
    worst = 0
    while time.time() - t0 < timeout:
        polls += 1
        s.execute("SET quicksilver.route = 'auto'")
        s.execute("SET quicksilver.min_rows = 0")
        s.execute("SELECT quicksilver.forget_last()")
        s.execute(Q).fetchall()
        side, reason, detail = s.execute("SELECT side, reason, detail FROM quicksilver.last_decision()").fetchone()
        if side == "mirror":
            return time.time() - t0, worst, polls
        m = re.search(r"(\d+) WAL bytes behind", detail or "")
        if m:
            worst = max(worst, int(m.group(1)))
        time.sleep(0.05)
    return None, worst, polls


def idle(seconds=2.0):
    """Let the standby replay what the primary has written, so each case starts idle."""
    time.sleep(seconds)


def run_case(name, s, act, timeout):
    idle()
    act()
    secs, worst, polls = poll(s, timeout)
    if secs is None:
        print(f"{name:18s} NOT routed within {timeout}s ({polls} polls; largest refused gap {worst} bytes)")
        return False
    print(f"{name:18s} routed after {secs:5.2f}s ({polls} polls; largest refused gap {worst} bytes)")
    return True


def main():
    timeout = float(sys.argv[1]) if len(sys.argv) > 1 else 20.0
    p = psycopg.connect(f"host=/tmp port={PPORT} dbname=app user=postgres", autocommit=True)
    s = psycopg.connect(f"host=/tmp port={SPORT} dbname=app user=postgres", autocommit=True, prepare_threshold=None)
    p.execute("CREATE TABLE IF NOT EXISTS public.idle_wal_t (id bigint primary key, v text)")

    def commit_unmirrored():
        p.execute("INSERT INTO public.idle_wal_t VALUES (floor(random()*1e12)::bigint, 'c') ON CONFLICT DO NOTHING")

    def vacuum_and_checkpoint():
        p.execute("VACUUM public.idle_wal_t")
        p.execute("CHECKPOINT")

    def no_commit():
        p.execute("SELECT pg_logical_emit_message(false, 'idle_wal', repeat('x', 4000))")
        p.execute("CHECKPOINT")

    ok = True
    ok &= run_case("unmirrored-commit", s, commit_unmirrored, timeout)
    ok &= run_case("unmirrored-vacuum", s, vacuum_and_checkpoint, timeout)
    ok &= run_case("no-commit", s, no_commit, timeout)
    print("all kinds routed" if ok else "some kind was not routed")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
