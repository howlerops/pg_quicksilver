#!/usr/bin/env python3
"""Snapshot versus position: can a routed answer differ from the heap's for the same statement?

The router reads the replay position R (qs_current_lsn) when a statement is planned, or when a
kept plan starts executing, and the mirror must have reached R (strict freshness). The heap
answers from the statement's snapshot. Where the snapshot is taken relative to R decides
whether the two can differ, so each case the docs left "not examined" (docs/40, "Starting") is
checked against the live standby.

Counter: public.orders, row id 1. The writer does `UPDATE public.orders SET amount = amount + 1
WHERE id = 1` on the primary, so SUM(amount) rises by exactly one per writer commit: an answer
that is "older" or "newer" than another is an integer comparison.

Parts (each prints ok or FAIL; exit status 1 on any FAIL):

  rc      READ COMMITTED, one statement at a time, for SECONDS (default 200) while the writer
          commits: a routed answer must not be older than a heap answer that COMPLETED before the
          routed statement STARTED, and must not be newer than a heap answer that STARTED after
          the routed statement COMPLETED (heap, routed, heap in sequence).
  rr      REPEATABLE READ with the writer running: `BEGIN ISOLATION LEVEL REPEATABLE READ; heap;
          routed; heap; COMMIT`, and the same with a plan made in READ COMMITTED run inside the
          transaction. The router must not route there, and all answers must agree.
  prep    EXECUTE #1 inside a transaction block plans the statement (R read); a commit is made and
          replayed; a heap statement sees it; EXECUTE #2 runs the same plan in the same
          transaction. #2 must not be older than the heap statement.
  pin     EXECUTE #1 pins the mirrors in a READ COMMITTED transaction, with replay paused and the
          sidecar stopped at random; a commit; replay resumed; a heap statement sees the commit;
          EXECUTE #2 of the same plan in the same transaction must equal that heap statement.
          ROUNDS rounds (PIN_SEED fixes the random choices).
  kept    A cached plan made by EXECUTE #1 (autocommit); a commit, mirror caught up; EXECUTE #2 in
          a new transaction. #2 passes the freshness check at its own start and must equal the
          heap answer taken just before it.
  cursor  A routed DECLARE in a transaction block with replay paused: commits made after it,
          replay resumed, then FETCH. The routed cursor must equal a heap cursor declared at the
          same moment.
  rc_kept As rc, with the routed statement an EXECUTE of a cached plan (its position is read when
          the plan starts, after its snapshot): the same two bounds.
  func    A SQL function: its statements run nested, and the router refuses a nested statement
          ("inside a function or nested statement"). The first statement waits, in a loop, until
          a commit made after the call was planned is visible; the refusal must be counted for
          every call, and the answer must not be older than the heap statement that completed
          before the routed one.

Environment: PPORT, SPORT (ports), SECONDS (rc, rc_kept and rr duration, default 200), ROUNDS (the
deterministic parts, default 40).
Usage: snapshot_order.py [part ...]   (default: all parts; the guard is `prep kept cursor func`,
about two minutes; the three live parts take SECONDS each)
"""
import os, random, signal, sys, time, threading
import psycopg

BASE = os.environ.get("BASE", "/var/lib/postgresql/qsint")
PPORT = int(os.environ.get("PPORT", 5580))
SPORT = int(os.environ.get("SPORT", 5581))
SECONDS = int(os.environ.get("SECONDS", 200))
ROUNDS = int(os.environ.get("ROUNDS", 40))
Q = "SELECT sum(amount) FROM public.orders"
BUMP = "UPDATE public.orders SET amount = amount + 1 WHERE id = 1"
FUNC_WAIT = """CREATE OR REPLACE FUNCTION public.qs_wait_bump(prev numeric) RETURNS void LANGUAGE plpgsql AS $$
DECLARE v numeric;
BEGIN
  LOOP
    SELECT amount INTO v FROM public.orders WHERE id = 1;
    EXIT WHEN v > prev;
    PERFORM pg_sleep(0.005);
  END LOOP;
END $$"""
FUNC_PROBE = """CREATE OR REPLACE FUNCTION public.qs_order_probe(prev numeric) RETURNS numeric LANGUAGE sql VOLATILE AS $$
  SELECT public.qs_wait_bump(prev);
  SELECT amount FROM public.orders WHERE id = 1;
  SELECT sum(amount) FROM public.orders;
$$"""
FAIL = []
STATS = {}


def say(ok, text):
    print(f"[{'ok' if ok else 'FAIL'}] {text}", flush=True)
    if not ok:
        FAIL.append(text)


def conn(port):
    return psycopg.connect(f"host=/tmp port={port} dbname=app user=postgres", autocommit=True, prepare_threshold=None)


def primary():
    return conn(PPORT)


def standby():
    return conn(SPORT)


def commit_bump(p):
    """One writer commit; returns the primary's WAL position after it."""
    p.execute(BUMP)
    return p.execute("SELECT pg_current_wal_lsn()::text").fetchone()[0]


def wait_received(s, lsn, timeout=60):
    for _ in range(timeout * 20):
        if s.execute("SELECT pg_last_wal_receive_lsn() >= %s::pg_lsn", (lsn,)).fetchone()[0]:
            return True
        time.sleep(0.05)
    return False


def wait_replayed(s, lsn, timeout=120):
    for _ in range(timeout * 20):
        if s.execute("SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn", (lsn,)).fetchone()[0]:
            return True
        time.sleep(0.05)
    return False


def decision(c):
    row = c.execute("SELECT side, reason FROM quicksilver.last_decision()").fetchone()
    return row if row else ("heap", "")


def routed_value(c):
    """The statement on a session that asks for the router: (value, side)."""
    c.execute("SET quicksilver.route = 'auto'")
    c.execute("SELECT quicksilver.forget_last()")
    v = c.execute(Q).fetchone()[0]
    return v, decision(c)[0]


def heap_value(c):
    c.execute("SET quicksilver.route = 'heap'")
    v = c.execute(Q).fetchone()[0]
    c.execute("SET quicksilver.route = 'auto'")
    return v


def settle(p, s, timeout=120):
    """Wait until the standby has replayed what the primary has written and the router answers from the mirror."""
    lsn = p.execute("SELECT pg_current_wal_lsn()::text").fetchone()[0]
    if not wait_replayed(s, lsn, timeout):
        raise SystemExit("the standby is not replaying (or is paused)")
    deadline = time.time() + timeout
    while time.time() < deadline:
        h = heap_value(s)
        v, side = routed_value(s)
        if side == "mirror" and v == h:
            return True
        time.sleep(0.1)
    return False


def start_writer(stop):
    def run():
        w = primary()
        while not stop.is_set():
            commit_bump(w)
            time.sleep(0.1)
        w.close()
    t = threading.Thread(target=run, daemon=True)
    t.start()
    return t


# ---------------------------------------------------------------- rc

def part_rc():
    s = standby()
    stop = threading.Event()
    start_writer(stop)
    routed = heap = older = newer = 0
    end = time.time() + SECONDS
    while time.time() < end:
        h1 = heap_value(s)                      # completed before the routed statement starts
        v, side = routed_value(s)
        h2 = heap_value(s)                      # starts after the routed statement completes
        if side == "mirror":
            routed += 1
            older += v < h1
            newer += v > h2
        else:
            heap += 1
    stop.set()
    time.sleep(0.3)
    STATS["rc_routed"], STATS["rc_heap"] = routed, heap
    say(older == 0, f"rc: routed never older than a heap answer that completed first ({routed} routed, {heap} heap, {older} older)")
    say(newer == 0, f"rc: routed never newer than a heap answer started after it ({newer} newer)")
    say(routed > 0, f"rc: some statements were routed ({routed})")


def part_rc_kept():
    """As rc, but the routed statement is EXECUTE of a cached plan: its snapshot is taken before
    the executor starts, and its position is read when the plan starts (qs_begin_scan). The
    same two bounds must hold."""
    s = standby()
    stop = threading.Event()
    start_writer(stop)
    s.execute("SET quicksilver.route = 'auto'")
    s.execute("PREPARE rc_kept AS SELECT sum(amount) FROM public.orders")
    routed = heap = older = newer = 0
    end = time.time() + SECONDS
    while time.time() < end:
        h1 = heap_value(s)
        s.execute("SET quicksilver.route = 'auto'")
        s.execute("SELECT quicksilver.forget_last()")
        v = s.execute("EXECUTE rc_kept").fetchone()[0]
        side = decision(s)[0]
        h2 = heap_value(s)
        if side == "mirror":
            routed += 1
            older += v < h1
            newer += v > h2
        else:
            heap += 1
    stop.set()
    time.sleep(0.3)
    STATS["rc_kept_routed"], STATS["rc_kept_heap"] = routed, heap
    say(older == 0, f"rc_kept: routed EXECUTE never older than a heap answer that completed first ({routed} routed, {heap} heap, {older} older)")
    say(newer == 0, f"rc_kept: routed EXECUTE never newer than a heap answer started after it ({newer} newer)")
    say(routed > 0, f"rc_kept: some EXECUTEs were routed ({routed})")


# ---------------------------------------------------------------- rr

def part_rr():
    stop = threading.Event()
    start_writer(stop)
    c = standby()
    c.execute("SET quicksilver.route = 'auto'")
    c.execute("PREPARE rr_kept AS SELECT sum(amount) FROM public.orders")   # a plan made in READ COMMITTED
    disagree = routed_in_rr = rounds = 0
    end = time.time() + SECONDS
    while time.time() < end:
        rounds += 1
        c.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        h1 = heap_value(c)
        c.execute("SELECT quicksilver.forget_last()")
        v = c.execute(Q).fetchone()[0]
        routed_in_rr += decision(c)[0] == "mirror"
        h2 = heap_value(c)
        c.execute("COMMIT")
        disagree += not (h1 == v == h2)
        c.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        h3 = heap_value(c)
        c.execute("SELECT quicksilver.forget_last()")
        v2 = c.execute("EXECUTE rr_kept").fetchone()[0]
        routed_in_rr += decision(c)[0] == "mirror"
        h4 = heap_value(c)
        c.execute("COMMIT")
        disagree += not (h3 == v2 == h4)
    stop.set()
    time.sleep(0.3)
    STATS["rr_rounds"] = rounds
    say(routed_in_rr == 0, f"rr: no statement inside REPEATABLE READ was routed ({routed_in_rr} routed in {rounds} rounds)")
    say(disagree == 0, f"rr: heap, routed, heap agree inside the transaction ({disagree} disagreements)")


# ---------------------------------------------------------------- prep

def part_prep():
    p = primary()
    bad = routed1 = routed2 = 0
    for _ in range(ROUNDS):
        s = standby()
        assert settle(p, s), "mirror never caught up before a round"
        c = standby()
        c.execute("SET quicksilver.route = 'auto'")
        c.execute("BEGIN")
        c.execute("PREPARE prep_p AS SELECT sum(amount) FROM public.orders")
        c.execute("SELECT quicksilver.forget_last()")
        c.execute("EXECUTE prep_p").fetchone()                                  # #1 plans it: R read here
        routed1 += decision(c)[0] == "mirror"
        lsn = commit_bump(p)
        wait_replayed(s, lsn)
        c.execute("SET quicksilver.route = 'heap'")
        h = c.execute(Q).fetchone()[0]                                          # completes after the commit
        c.execute("SET quicksilver.route = 'auto'")
        c.execute("SELECT quicksilver.forget_last()")
        v = c.execute("EXECUTE prep_p").fetchone()[0]                           # #2: same plan, same transaction
        routed2 += decision(c)[0] == "mirror"
        c.execute("COMMIT")
        c.close()
        s.close()
        bad += v < h
    STATS["prep_routed_first"], STATS["prep_routed_second"] = routed1, routed2
    say(bad == 0, f"prep: EXECUTE #2 in the same transaction is never older than a heap statement that completed before it ({bad} of {ROUNDS} older; #1 routed {routed1}, #2 routed {routed2})")


# ---------------------------------------------------------------- pin

def sidecar_pid():
    try:
        return int(open(os.path.join(BASE, "mirror.pid")).read().strip())
    except (OSError, ValueError):
        return None


def part_pin():
    """A pinned transaction must not step backwards (docs/40, "Defects closed", "Starting").

    In one READ COMMITTED transaction: EXECUTE #1 of a routed prepared statement pins every mirror's
    applied LSN (qs_pin). Then a commit on the primary, a heap statement that sees it, and EXECUTE #2
    of the same plan. #2 must never be older than the heap statement, whatever the pin recorded.
    Varied per round: replay paused across #1 (so the pin is taken with the commit not yet replayed,
    and the lake is behind it), the sidecar stopped (SIGSTOP) for a random time around the commit,
    and when replay resumes. The sidecar is always continued, and replay always resumed, at the end of
    a round.
    """
    p = primary()
    s_admin = standby()
    rnd = random.Random(int(os.environ.get("PIN_SEED", "20261202")))
    bad = newer = routed1 = routed2 = paused = stopped = 0
    for _ in range(ROUNDS):
        s = standby()
        assert settle(p, s), "mirror never caught up before a round"
        pid = sidecar_pid()
        do_pause = rnd.random() < 0.5
        do_stop = pid is not None and rnd.random() < 0.5
        c = standby()
        try:
            c.execute("SET quicksilver.route = 'auto'")
            c.execute("BEGIN")
            c.execute("PREPARE pin_p AS SELECT sum(amount) FROM public.orders")
            c.execute("SELECT quicksilver.forget_last()")
            if do_pause:
                s_admin.execute("SELECT pg_wal_replay_pause()")
                paused += 1
            c.execute("EXECUTE pin_p").fetchone()                              # #1: pins the mirrors
            routed1 += decision(c)[0] == "mirror"
            if do_stop:
                os.kill(pid, signal.SIGSTOP)
                stopped += 1
            lsn = commit_bump(p)
            time.sleep(rnd.random() * 0.15)
            if do_pause:
                s_admin.execute("SELECT pg_wal_replay_resume()")
            ok = wait_replayed(s, lsn)
            if do_stop:
                os.kill(pid, signal.SIGCONT)
                do_stop = False
            if not ok:
                raise SystemExit("the commit was never replayed")
            c.execute("SET quicksilver.route = 'heap'")
            h = c.execute(Q).fetchone()[0]                                    # sees the commit
            c.execute("SET quicksilver.route = 'auto'")
            c.execute("SELECT quicksilver.forget_last()")
            v = c.execute("EXECUTE pin_p").fetchone()[0]                      # #2: same plan, same transaction
            routed2 += decision(c)[0] == "mirror"
            bad += v < h
            newer += v > h
            c.execute("COMMIT")
        finally:
            if do_stop:
                os.kill(pid, signal.SIGCONT)
            if do_pause:
                s_admin.execute("SELECT pg_wal_replay_resume()")
            c.close()
            s.close()
    STATS["pin_routed_first"], STATS["pin_routed_second"] = routed1, routed2
    say(bad == 0 and newer == 0,
        f"pin: EXECUTE #2 in the same transaction equals the heap statement that saw the commit "
        f"({bad} older, {newer} newer of {ROUNDS}; #1 routed {routed1}, #2 routed {routed2}; "
        f"replay paused {paused}, sidecar stopped {stopped})")


# ---------------------------------------------------------------- race

def part_race():
    """Two statements in one session, each in autocommit: heap, then routed. The routed one must not be
    older than the heap one that completed before it.

    The writer's commit is the slow kind (replay_window.py): it BUMPs the counter and DROPs CP_PAD
    (default 3000) small tables, whose files the standby unlinks in the commit's redo. Its marker is
    visible to standby snapshots before the replay position passes the commit's end, which is the
    window this part tests. The reader makes heap/routed pairs only while a commit is in flight (armed
    from the writer's BEGIN until the standby has replayed its end), so most pairs are in or next to
    the window. Runs for SECONDS seconds (default 200) or CYCLES commits (default 40), whichever first.
    """
    pad = int(os.environ.get("CP_PAD", 3000))
    cycles = int(os.environ.get("CYCLES", 40))
    names = ", ".join(f"public.qs_race_pad_{i}" for i in range(1, pad + 1))
    make = f"""DO $$ BEGIN FOR i IN 1..{pad} LOOP
      EXECUTE format('CREATE TABLE IF NOT EXISTS public.qs_race_pad_%s (x int)', i);
      EXECUTE format('INSERT INTO public.qs_race_pad_%s SELECT g FROM generate_series(1, 3) g', i);
    END LOOP; END $$"""
    p = primary()
    s = standby()
    armed = threading.Event()
    done = [0]
    stop = threading.Event()
    commits = [0]

    def writer():
        w = primary()
        ws = standby()  # the reader's session is its own
        try:
            for _ in range(cycles):
                if stop.is_set():
                    break
                w.execute(make)
                if not wait_replayed(ws, w.execute("SELECT pg_current_wal_lsn()::text").fetchone()[0]):
                    raise SystemExit("race: the standby is not replaying")
                armed.set()
                w.execute("BEGIN")
                w.execute(BUMP)
                w.execute(f"DROP TABLE {names}")
                w.execute("COMMIT")
                end = w.execute("SELECT pg_current_wal_insert_lsn()::text").fetchone()[0]
                commits[0] += 1
                wait_replayed(ws, end)
                armed.clear()
        finally:
            armed.clear()
            done[0] = 1
            w.close()
            ws.close()

    th = threading.Thread(target=writer)
    th.start()
    bad = routed = total = 0
    t_end = time.time() + SECONDS
    try:
        while not done[0] and time.time() < t_end:
            if not armed.is_set():
                time.sleep(0.002)
                continue
            s.execute("SET quicksilver.route = 'heap'")
            h = s.execute(Q).fetchone()[0]
            s.execute("SET quicksilver.route = 'auto'")
            s.execute("SELECT quicksilver.forget_last()")
            v = s.execute(Q).fetchone()[0]
            routed += decision(s)[0] == "mirror"
            total += 1
            bad += v < h
    finally:
        stop.set()
        th.join()
    STATS["race_pairs"], STATS["race_routed"], STATS["race_commits"] = total, routed, commits[0]
    say(bad == 0, f"race: routed statement after a heap statement in the same session is never older "
                  f"({bad} step-backs in {total} pairs; {routed} routed; {commits[0]} commits, each dropping {pad} tables)")


# ---------------------------------------------------------------- kept

def part_kept():
    p = primary()
    bad = routed = 0
    for _ in range(ROUNDS):
        s = standby()
        assert settle(p, s), "mirror never caught up before a round"
        c = standby()
        c.execute("SET quicksilver.route = 'auto'")
        c.execute("PREPARE kept_p AS SELECT sum(amount) FROM public.orders")
        c.execute("EXECUTE kept_p").fetchone()                                  # #1 plans the cached plan
        commit_bump(p)
        assert settle(p, s), "mirror never caught up after the commit"
        c.execute("SET quicksilver.route = 'heap'")
        h = c.execute(Q).fetchone()[0]
        c.execute("SET quicksilver.route = 'auto'")
        c.execute("SELECT quicksilver.forget_last()")
        v = c.execute("EXECUTE kept_p").fetchone()[0]                           # #2 in a new transaction
        routed += decision(c)[0] == "mirror"
        bad += v != h
        c.execute("DEALLOCATE kept_p")
        c.close()
        s.close()
    STATS["kept_routed"] = routed
    say(bad == 0, f"kept: EXECUTE #2 in a new transaction equals the heap answer ({bad} of {ROUNDS} differ; #2 routed {routed})")


# ---------------------------------------------------------------- cursor

def part_cursor():
    p = primary()
    s_admin = standby()
    bad = routed = 0
    for _ in range(ROUNDS):
        s = standby()
        assert settle(p, s), "mirror never caught up before a round"
        s_admin.execute("SELECT pg_wal_replay_pause()")
        time.sleep(0.2)
        c = standby()
        c.execute("BEGIN")
        c.execute("SET quicksilver.route = 'auto'")
        c.execute("SELECT quicksilver.forget_last()")
        c.execute("DECLARE cur_r CURSOR FOR " + Q)
        side = decision(c)[0]
        c.execute("SET quicksilver.route = 'heap'")
        c.execute("DECLARE cur_h CURSOR FOR " + Q)
        c.execute("SET quicksilver.route = 'auto'")
        for _ in range(3):
            commit_bump(p)
        time.sleep(0.2)
        s_admin.execute("SELECT pg_wal_replay_resume()")
        vr = c.execute("FETCH ALL FROM cur_r").fetchone()[0]
        vh = c.execute("FETCH ALL FROM cur_h").fetchone()[0]
        c.execute("COMMIT")
        routed += side == "mirror"
        bad += vr != vh
        c.close()
        s.close()
        wait_replayed(s_admin, commit_bump(p))
    STATS["cursor_routed"] = routed
    say(bad == 0, f"cursor: routed DECLARE equals a heap DECLARE at the same moment ({bad} of {ROUNDS} differ; {routed} routed)")


# ---------------------------------------------------------------- func

def nested_refusals(c):
    return c.execute("SELECT coalesce(sum(statements), 0) FROM quicksilver.reasons() "
                     "WHERE reason = 'inside a function or nested statement'").fetchone()[0]


def part_func():
    """A SQL function's statements run nested: the router refuses them (QR_NESTED, "inside a
    function or nested statement"), so the routed statement of a function cannot be planned
    at a position the function's own heap statements then pass. The test checks the refusal
    happens while replay moves under the call, and that the answer is not older than the heap
    statement that completed before the routed one."""
    p = primary()
    p.execute(FUNC_WAIT)
    p.execute(FUNC_PROBE)
    mon = standby()
    bad = refused = 0
    for _ in range(ROUNDS):
        s = standby()
        assert settle(p, s), "mirror never caught up before a round"
        prev = s.execute("SELECT amount FROM public.orders WHERE id = 1").fetchone()[0]
        c = standby()
        c.execute("SET quicksilver.route = 'auto'")
        n0 = nested_refusals(mon)
        out = {}

        def call():
            out["v"] = c.execute("SELECT public.qs_order_probe(%s)", (prev,)).fetchone()[0]

        t = threading.Thread(target=call)
        t.start()
        for _ in range(4000):                  # the call is in its wait loop: its statements are planned by then
            if mon.execute("SELECT count(*) FROM pg_stat_activity WHERE wait_event = 'PgSleep' AND state = 'active' AND query LIKE 'SELECT public.qs_order_probe%'").fetchone()[0]:
                break
            time.sleep(0.005)
        commit_bump(p)                         # after the planning; the wait loop ends when the commit is visible
        t.join()
        h = heap_value(mon)
        v = out["v"]
        refused += nested_refusals(mon) > n0
        if v < h:
            bad += 1
            print(f"   routed {v} < heap {h}", flush=True)
        c.close()
        s.close()
    STATS["func_nested_refusals"] = refused
    say(refused == ROUNDS and bad == 0, f"func: the statements of a SQL function are refused as nested ({refused} of {ROUNDS} calls refused); the answer is never older than a heap statement that completed before it ({bad} older)")


PARTS = {"rc": part_rc, "rc_kept": part_rc_kept, "rr": part_rr, "prep": part_prep, "pin": part_pin, "race": part_race, "kept": part_kept, "cursor": part_cursor, "func": part_func}

if __name__ == "__main__":
    chosen = sys.argv[1:] or list(PARTS)
    for name in chosen:
        print(f"== {name}", flush=True)
        t0 = time.time()
        PARTS[name]()
        print(f"   {name} took {time.time() - t0:.0f}s", flush=True)
    print(STATS)
    if FAIL:
        print(f"{len(FAIL)} FAIL", flush=True)
        sys.exit(1)
    print("all ok", flush=True)
