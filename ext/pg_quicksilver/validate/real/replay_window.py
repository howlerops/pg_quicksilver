#!/usr/bin/env python3
"""The replay window: a commit visible to standby snapshots before its replay position passes it.

On a hot standby the startup process sets replayEndRecPtr to a record's end before the record's
redo runs, and lastReplayedEndRecPtr (pg_last_wal_replay_lsn(), GetXLogReplayRecPtr) only after the
redo returns. A commit record's redo makes the transaction visible to snapshots early (the known
xids are expired before the rest of the redo) and then does the rest: invalidation, lock release
and DropRelationFiles, which unlinks every dropped relation's files. So a commit that drops many
relations leaves a window in which a standby snapshot sees the commit while
pg_last_wal_replay_lsn() is still below the commit's end LSN.

Each round (ROUNDS, default 5):
  1. on the primary, create N small tables wnd.d_<i> (3 rows each) and wait for the standby to
     replay that;
  2. start a sampler on the standby: one statement per sample,
       SELECT EXISTS (SELECT 1 FROM wnd.t WHERE id = <marker>),
              pg_last_wal_replay_lsn() < <commit end>
     (the snapshot is taken first, the replay position is read after it in the same statement);
  3. on the primary, one transaction: INSERT the marker into wnd.t and DROP TABLE all N tables;
     the commit end is pg_current_wal_insert_lsn() right after the COMMIT;
  4. stop the sampler a little after the replay position has passed the commit end, and report
     the samples where the marker was visible and the replay position was below the end, and
     the time from the first visible sample to the first sample at or past the end.

Exit status 0 if the window was seen in at least one round, 1 if in none (the window is not there
to be seen, which would mean the dependency this file demonstrates does not exist on this build).

Environment: PPORT, SPORT (ports), N (tables dropped by the commit, default 3000), ROUNDS (default 5).
Writes wnd.t and wnd.d_* on the primary (not mirrored). Run on a cluster set up by setup.sh.
"""
import os, sys, threading, time
import psycopg

PPORT = int(os.environ.get("PPORT", 5580))
SPORT = int(os.environ.get("SPORT", 5581))
N = int(os.environ.get("N", 3000))
ROUNDS = int(os.environ.get("ROUNDS", 5))
SAMPLE = "SELECT EXISTS (SELECT 1 FROM wnd.t WHERE id = %s), pg_last_wal_replay_lsn()::text"


def conn(port):
    return psycopg.connect(f"host=/tmp port={port} dbname=app user=postgres", autocommit=True, prepare_threshold=None)


def wait_replayed(p, s):
    want = p.execute("SELECT pg_current_wal_lsn()::text").fetchone()[0]
    for _ in range(3000):
        if s.execute("SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn", (want,)).fetchone()[0]:
            return
        time.sleep(0.01)
    raise SystemExit(f"FAIL: the standby never replayed {want}")


def lsn(text):
    hi, lo = text.split("/")
    return (int(hi, 16) << 32) + int(lo, 16)


def make_tables(p, first):
    """N tables wnd.d_<i> of three rows (and, the first time, the marker table wnd.t)."""
    if first:
        p.execute("CREATE SCHEMA wnd")
        p.execute("CREATE TABLE wnd.t (id bigint PRIMARY KEY)")
    p.execute(
        """DO $$ BEGIN
             FOR i IN 1..%s LOOP
               EXECUTE format('CREATE TABLE wnd.d_%%s (v int)', i);
               EXECUTE format('INSERT INTO wnd.d_%%s SELECT g FROM generate_series(1, 3) g', i);
             END LOOP;
           END $$""" % N)


def main():
    p = conn(PPORT)
    s = conn(SPORT)
    p.execute("DROP SCHEMA IF EXISTS wnd CASCADE")  # a previous run's tables; each round makes its own
    seen_rounds = 0
    for rnd in range(1, ROUNDS + 1):
        make_tables(p, first=rnd == 1)
        wait_replayed(p, s)
        marker = 7_000_000 + rnd
        drops = ", ".join(f"wnd.d_{i}" for i in range(1, N + 1))
        samples = []  # (monotonic time, marker visible, replay position as text)
        stop = threading.Event()

        def sampler():
            c = conn(SPORT)
            while not stop.is_set():
                t0 = time.monotonic()
                vis, rep = c.execute(SAMPLE, (marker,)).fetchone()
                samples.append((t0, vis, rep))
            c.close()

        th = threading.Thread(target=sampler)
        th.start()
        time.sleep(0.2)  # the sampler is running before the commit starts
        with p.transaction():
            p.execute("INSERT INTO wnd.t (id) VALUES (%s)", (marker,))
            p.execute(f"DROP TABLE {drops}")
        end = lsn(p.execute("SELECT pg_current_wal_insert_lsn()::text").fetchone()[0])
        # keep sampling until the replay position is past the end, and a little longer
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            tail = samples[-50:]
            if len(tail) == 50 and all(lsn(x[2]) >= end for x in tail):
                break
            time.sleep(0.05)
        stop.set()
        th.join()
        vis_below = [x for x in samples if x[1] and lsn(x[2]) < end]
        first_vis = next((x[0] for x in samples if x[1]), None)
        first_past = next((x[0] for x in samples if lsn(x[2]) >= end), None)
        win_ms = (first_past - first_vis) * 1000 if first_vis is not None and first_past is not None else float("nan")
        observed = len(vis_below) > 0
        seen_rounds += observed
        print(f"round {rnd}: commit end {end}, samples {len(samples)}, visible while replay below end: {len(vis_below)}, "
              f"visible-to-replayed window {win_ms:.1f} ms, window seen: {observed}", flush=True)
        # next round starts from a replayed standby
        wait_replayed(p, s)
    print(f"window seen in {seen_rounds} of {ROUNDS} rounds (N={N})")
    return 0 if seen_rounds else 1


if __name__ == "__main__":
    sys.exit(main())
