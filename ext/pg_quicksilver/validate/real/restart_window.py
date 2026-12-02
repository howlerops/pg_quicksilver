#!/usr/bin/env python3
"""The restart window: when a statement that is willing to wait is routed after the
sidecar starts, and what a statement that is not willing to wait sees meanwhile.

The standby's sidecar is stopped, the primary is written to (so the mirror is behind
what the standby has replayed), and the sidecar is started again. From the moment of
the start:

  * a waiting statement (quicksilver.freshness_wait = 60s) is asked once, 20 ms after
    the start; it returns when it is routed, or when the heap has answered;
  * a non-waiting statement (freshness_wait = 0) is asked every 20 ms, and each answer
    is recorded: the side, the reason and the latency.

Checks (exit status 1 if one fails):
  - the waiting statement is routed, and its answer equals the heap's;
  - every routed answer, waiting or not, equals the heap's.

The timeline and the latencies are printed for the record. Run with the harness
environment (env.sh) exported and the sidecar stopped.
"""
import os, subprocess, sys, threading, time
import psycopg

HERE = os.path.dirname(os.path.abspath(__file__))
PPORT, SPORT = int(os.environ.get("PPORT", 5580)), int(os.environ.get("SPORT", 5581))
Q = "SELECT count(*), sum(amount) FROM public.orders"
FAIL = []


def conn(port, *settings):
    c = psycopg.connect(f"host=/tmp port={port} dbname=app user=postgres", autocommit=True, prepare_threshold=None)
    for s in settings:
        c.execute(s)
    return c


def ask(c):
    c.execute("SELECT quicksilver.forget_last()")
    t0 = time.perf_counter()
    r = c.execute(Q).fetchone()
    ms = (time.perf_counter() - t0) * 1000
    d = c.execute("SELECT side, reason, detail FROM quicksilver.last_decision()").fetchone() or ("heap", "", "")
    return r, d, ms


def replayed(p, s):
    lsn = p.execute("SELECT pg_current_wal_lsn()").fetchone()[0]
    for _ in range(600):
        if s.execute("SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn", (lsn,)).fetchone()[0]:
            return
        time.sleep(0.05)
    raise SystemExit("the standby is not replaying")


def say(ok, text):
    print(f"[{'ok' if ok else 'FAIL'}] {text}", flush=True)
    if not ok:
        FAIL.append(text)


def sidecar(what):
    return subprocess.run([os.path.join(HERE, "sidecar.sh"), what]).returncode


def main():
    p = conn(PPORT)
    heap = conn(SPORT, "SET quicksilver.route = heap")
    # not willing to wait: no floor and no cost-based budget (freshness_wait_fraction = 0)
    nw = conn(SPORT, "SET quicksilver.freshness_wait = 0", "SET quicksilver.freshness_wait_fraction = 0")
    wait = conn(SPORT, "SET quicksilver.freshness_wait = '60s'")

    sidecar("stop")
    p.execute("UPDATE public.orders SET amount = amount + 1.00 WHERE id = 1")
    replayed(p, heap)
    hr = heap.execute(Q).fetchone()

    t_start = [None]
    t_ready = [None]

    def start_sidecar():
        t_start[0] = time.perf_counter()
        sidecar("start")
        t_ready[0] = time.perf_counter()

    result = {}

    def waiter():
        t0 = time.perf_counter()
        r, d, _ = ask(wait)
        result.update(r=r, d=d, took=time.perf_counter() - t0)

    th = threading.Thread(target=start_sidecar)
    tw = threading.Thread(target=waiter)
    th.start()
    time.sleep(0.02)
    tw.start()

    samples = []
    while True:
        if t_start[0] is not None:
            r, d, ms = ask(nw)
            samples.append((time.perf_counter() - t_start[0], d[0], d[1][:70], ms, r == hr))
        time.sleep(0.02)
        if t_ready[0] is not None and not tw.is_alive() and time.perf_counter() - t_ready[0] >= 1.0:
            break
        if t_start[0] is not None and time.perf_counter() - t_start[0] > 120:
            break
    th.join()
    tw.join()

    print("     timeline of a non-waiting statement (t in seconds since the start), changes only:")
    last = None
    for t, side, why, ms, eq in samples:
        key = (side, why[:40])
        if key != last:
            print(f"       t={t:6.2f}s  {side:6s} {ms:7.1f} ms  equal={eq}  {why}")
            last = key
    routed = [t for t, side, *_ in samples if side == "mirror"]
    first_routed = routed[0] if routed else None
    heap_ms = sorted(ms for t, side, why, ms, eq in samples
                     if side == "heap" and (first_routed is None or t < first_routed))
    ready_s = (t_ready[0] - t_start[0]) if t_ready[0] else float("nan")
    med = heap_ms[len(heap_ms) // 2] if heap_ms else float("nan")
    print(f"     sidecar ready (readyz 200) {ready_s:.2f} s after the start")
    print(f"     non-waiting statement: first routed at "
          f"{'%.2f s' % first_routed if first_routed is not None else 'never'}; heap answers before that: "
          f"{len(heap_ms)}, median {med:.1f} ms, max {heap_ms[-1] if heap_ms else float('nan'):.1f} ms")
    w_d = result.get("d")
    w_r = result.get("r")
    w_ok = w_d is not None and w_d[0] == "mirror" and w_r == hr
    say(w_ok, f"waiting statement (freshness_wait = 60s): routed={w_ok}, equal to the heap={w_r == hr}, "
              f"answered {result.get('took', float('nan')):.2f} s after it was asked "
              f"(side {w_d[0] if w_d else '?'}: {(w_d[1] + ': ' + w_d[2]) if w_d else ''})")
    say(all(eq for t, side, why, ms, eq in samples if side == "mirror"),
        "every routed non-waiting answer equals the heap's")
    print("FAILED: %d" % len(FAIL) if FAIL else "all ok")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
