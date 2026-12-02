#!/usr/bin/env python3
"""A failover in which the old primary had sent the mirror transactions the
promoted standby never received. Exit status 1 if the mirror then differs from
the new primary's heap, once it has caught up.

After validate/real/setup.sh (the primary, the standby the sidecar runs on, and
the sidecar), with synchronized_standby_slots EMPTY on the primary. Steps:

  1. a third standby F is built from the primary, with its own physical slot;
  2. F's WAL RECEIVER is frozen (SIGSTOP): the primary keeps committing, and
     with synchronized_standby_slots empty it decodes for the sidecar without
     waiting for F. The sidecar's standby keeps streaming, so the mirror
     applies the commits F will never have;
  3. the primary is killed hard, F is promoted (new timeline, fork point at the
     last WAL F received), and the sidecar's standby is rebuilt as a standby of
     F, keeping its mirror directory;
  4. the sidecar is restarted against F, the new primary writes, and the mirror
     must equal F's heap by key once it has caught up.

Without the timeline check (docs/15, "Failover and the timeline") the mirror
resumes from the synced slot and keeps the abandoned transactions (phantom
rows), and skips the new primary's commits that lie below its applied position.

Environment: PG (the server bin directory), BASE, PPORT, SPORT, HPORT as in
env.sh, and FPORT (default PPORT+3). Run as root; the server runs as postgres.

SYNC_STANDBY=1 runs the same failover with synchronized_standby_slots naming
the third standby. Then the primary does not decode for the sidecar until that
standby has the commits, so the mirror holds them back, nothing from the
abandoned history reaches it, and the expected outcome is that the mirror
resumes with NO re-snapshot and still equals the heap. The promoted node's
synchronized_standby_slots is cleared, as the sidecar clears it on a node that
becomes the primary (clearStaleSyncSlots); nothing runs on F here, so this
script does the same.
"""
import os, signal, subprocess, sys, time
import psycopg

PG = os.environ.get("PG", "/usr/lib/postgresql/17/bin")
BASE = os.environ.get("BASE", "/var/lib/postgresql/qsint")
PPORT = int(os.environ.get("PPORT", 5580))
SPORT = int(os.environ.get("SPORT", 5581))
HPORT = int(os.environ.get("HPORT", 5582))
FPORT = int(os.environ.get("FPORT", PPORT + 3))
DB = "app"
HERE = os.path.dirname(os.path.abspath(__file__))
SIDECAR = os.path.join(HERE, "sidecar.sh")
CATALOG = os.path.join(BASE, "mirror", "_ducklake", "catalog.sqlite")
F = os.path.join(BASE, "f")
P_DIR = os.path.join(BASE, "primary")
S_DIR = os.path.join(BASE, "standby")
FAIL = []
# order ids for the two histories: above the 1,000,000 rows the seed loads (seed ids are 1..ROWS)
ID0 = 5000001
SYNC = os.environ.get("SYNC_STANDBY") == "1"


def say(ok, text):
    print(("ok   " if ok else "FAIL ") + text, flush=True)
    if not ok:
        FAIL.append(text)


def su(cmd, check=True):
    r = subprocess.run(["su", "postgres", "-c", cmd], capture_output=True, text=True)
    if check and r.returncode != 0:
        raise SystemExit(f"command failed: {cmd}\n{r.stdout}{r.stderr}")
    return r


def conn(port):
    return psycopg.connect(f"host=/tmp port={port} dbname={DB} user=postgres",
                           autocommit=True, prepare_threshold=None)


def lsn_int(text):
    hi, lo = text.split("/")
    return (int(hi, 16) << 32) | int(lo, 16)


def cur_lsn(c):
    return lsn_int(c.execute("SELECT pg_current_wal_lsn()::text").fetchone()[0])


def wait_replayed(primary_port, standby_port, secs=120):
    p, s = conn(primary_port), conn(standby_port)
    want = cur_lsn(p)
    for _ in range(secs * 10):
        if s.execute("SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn",
                     (f"{want >> 32:X}/{want & 0xFFFFFFFF:X}",)).fetchone()[0]:
            return
        time.sleep(0.1)
    raise SystemExit(f"port {standby_port} never replayed {want} from {primary_port}")


def published_lsn():
    import urllib.request
    body = urllib.request.urlopen(f"http://127.0.0.1:{HPORT}/metrics", timeout=5).read().decode()
    for line in body.splitlines():
        if line.startswith('quicksilver_ducklake_published_lsn{table="public.orders"}'):
            return int(line.split()[-1])
    return 0


def lake_orders():
    """The mirror's rows, read from the DuckLake catalog the sidecar publishes."""
    import duckdb
    c = duckdb.connect()
    c.execute("LOAD ducklake")
    c.execute("LOAD sqlite")
    c.execute(f"ATTACH 'ducklake:sqlite:{CATALOG}' AS lake (READ_ONLY)")
    rows = c.execute('SELECT id, customer_id, status, CAST(amount AS VARCHAR) '
                     'FROM lake."public".orders').fetchall()
    c.close()
    return {r[0]: r[1:] for r in rows}


def heap_orders(port):
    c = conn(port)
    rows = c.execute("SELECT id, customer_id, status, amount::text FROM public.orders").fetchall()
    c.close()
    return {r[0]: r[1:] for r in rows}


def mirror_applied():
    """The applied position the mirror's manifest and watermark record for orders."""
    import json
    with open(os.path.join(BASE, "mirror", "public.orders", "state.json")) as f:
        m = json.load(f)["applied_lsn"]
    with open(os.path.join(BASE, "mirror", "watermark.json")) as f:
        w = json.load(f)
    return m, w.get("applied_lsn"), w.get("tables", {}).get("public.orders")


def wait_confirmed(port, target, secs=240):
    """The sidecar's slot has confirmed (so has processed) WAL through target."""
    c = conn(port)
    t0 = time.time()
    while time.time() - t0 < secs:
        r = c.execute("SELECT confirmed_flush_lsn::text FROM pg_replication_slots "
                      "WHERE slot_name LIKE 'qs_int%'").fetchone()
        if r and r[0] and lsn_int(r[0]) >= target:
            return True
        time.sleep(0.25)
    return False


def wait_mirror(target, secs=240):
    t0 = time.time()
    while time.time() - t0 < secs:
        if published_lsn() >= target:
            return True
        time.sleep(0.25)
    return False


def sidecar(action, port):
    env = dict(os.environ, PPORT=str(port))
    r = subprocess.run(["bash", SIDECAR, action], env=env, capture_output=True, text=True)
    if r.returncode != 0:
        raise SystemExit(f"sidecar {action}: {r.stdout}{r.stderr}")


class Poller:
    """Samples, while the sidecar comes back against F, the readiness endpoint and the surviving
    standby's report of public.orders (quicksilver.mirror_status). The question it answers: while
    the table waits for its re-snapshot, does readiness name the table, and does the report read
    0/0 until the snapshot is done?"""

    def __init__(self):
        import threading
        self.samples = []
        self.stopped = threading.Event()
        self.th = threading.Thread(target=self.loop, daemon=True)

    def start(self):
        self.th.start()

    def stop(self):
        self.stopped.set()
        self.th.join(timeout=30)

    def loop(self):
        import urllib.request
        c = None
        while not self.stopped.is_set():
            ready, body = None, ""
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{HPORT}/readyz", timeout=2) as r:
                    ready, body = r.status, r.read().decode(errors="replace")
            except Exception as e:  # not ready is an HTTP error, not a failure of the poll
                ready, body = getattr(e, "code", None), getattr(e, "reason", str(e))
            try:
                if c is None:
                    c = conn(SPORT)
                row = c.execute("SELECT applied_lsn::text, fresh, left(reason, 200) FROM quicksilver.mirror_status() "
                                "WHERE heap = 'public.orders'::regclass").fetchone()
            except Exception:
                c = None
                row = None
            self.samples.append((time.time(), ready, body, row))
            time.sleep(0.2)

    def report(self):
        n = len(self.samples)
        named = sum(1 for _, _, body, _ in self.samples if "orders" in str(body))
        zero = sum(1 for _, _, _, row in self.samples if row and row[0] in ("0/0", None))
        # what readiness said in the samples where the report read 0/0 (the table waits for its snapshot)
        for t, ready, body, row in [s for s in self.samples if s[3] and s[3][0] in ("0/0", None)][:3]:
            print(f"     poll: 0/0 sample at +{t - self.samples[0][0]:.1f} s: readiness {ready} {str(body)[:200]!r} report {row}")
        print(f"     poll: {n} samples while the sidecar came back; readiness named public.orders in {named}; "
              f"the report read 0/0 in {zero}")
        last_zero = None
        for t, ready, body, row in self.samples:
            if row and row[0] in ("0/0", None):
                last_zero = t
        if self.samples and last_zero is not None:
            end = self.samples[-1][0]
            print(f"     poll: the report was 0/0 until {last_zero - self.samples[0][0]:.1f} s "
                  f"(of {end - self.samples[0][0]:.1f} s sampled)")
        if self.samples:
            print(f"     poll: first sample {self.samples[0][1]} {str(self.samples[0][2])[:160]!r} {self.samples[0][3]}")
            print(f"     poll: last sample  {self.samples[-1][1]} {str(self.samples[-1][2])[:160]!r} {self.samples[-1][3]}")


def postmaster_pid(datadir):
    with open(os.path.join(datadir, "postmaster.pid")) as f:
        return int(f.readline())


def main():
    p = conn(PPORT)
    s = conn(SPORT)
    if not SYNC:
        say(p.execute("SHOW synchronized_standby_slots").fetchone()[0] == "",
            "synchronized_standby_slots is empty on the primary (the case under test)")

    # 1. a third standby, F, with its own physical slot
    p.execute("SELECT pg_create_physical_replication_slot('qsint_f', true)")
    su(f"rm -rf {F}; {PG}/pg_basebackup -D {F} -R -X stream -S qsint_f -c fast "
       f"-d 'host=/tmp port={PPORT} user=postgres dbname=postgres'")
    with open(os.path.join(F, "postgresql.conf"), "a") as f:
        f.write(f"\nport = {FPORT}\nhot_standby_feedback = on\nsync_replication_slots = on\n")
    su(f"chown -R postgres:postgres {F}; {PG}/pg_ctl -D {F} -l {BASE}/f.log -w start")
    wait_replayed(PPORT, FPORT)
    f_conn = conn(FPORT)
    if SYNC:
        p.execute("ALTER SYSTEM SET synchronized_standby_slots = 'qsint_f'")
        p.execute("SELECT pg_reload_conf()")
    base_lsn = cur_lsn(p)
    wait_mirror(base_lsn - 1)
    say(len(heap_orders(PPORT)) == len(lake_orders()),
        f"before the failover the mirror has the primary's {len(heap_orders(PPORT))} orders")

    # 2. freeze the primary's walsender for F; the primary keeps committing.
    # The walsender, not F's receiver: WAL already in F's socket buffer would
    # still be received, and a promoted standby flushes what it received.
    ws = p.execute("SELECT r.pid FROM pg_stat_replication r JOIN pg_replication_slots s "
                     "ON s.active_pid = r.pid WHERE s.slot_name = 'qsint_f'").fetchone()[0]
    os.kill(ws, signal.SIGSTOP)
    # The old history: OLD commits the promoted standby will never have. They
    # carry the mirror's applied position well past the fork.
    OLD = 400
    for i in range(OLD):
        p.execute("INSERT INTO public.orders (id, customer_id, status, amount, created_at) "
                  "VALUES (%s, 1, 'old-history', 1.00, now())", (ID0 + i,))
    target = cur_lsn(p)
    p.execute("INSERT INTO public.orders (id, customer_id, status, amount, created_at) "
              "VALUES (%s, 1, 'old-history', 1.00, now())", (ID0 + OLD,))
    if SYNC:
        say(not wait_mirror(target, secs=20),
            "the mirror holds back the commits F has not received (synchronized_standby_slots names F)")
    else:
        say(wait_mirror(target), "the mirror applied the commits F never received")
    print("     the mirror records orders at %s; the primary's last old commit is before %X"
          % (mirror_applied()[0], target))
    print("     F replays %s; the primary is at %s" % (
        f_conn.execute("SELECT pg_last_wal_replay_lsn()").fetchone()[0],
        p.execute("SELECT pg_current_wal_lsn()").fetchone()[0]))

    # 3. the primary dies, F is promoted
    os.kill(postmaster_pid(P_DIR), signal.SIGKILL)
    for _ in range(100):
        try:
            conn(PPORT).close()
            time.sleep(0.1)
        except psycopg.OperationalError:
            break
    su(f"{PG}/pg_ctl -D {F} promote -w")
    for _ in range(300):
        if not conn(FPORT).execute("SELECT pg_is_in_recovery()").fetchone()[0]:
            break
        time.sleep(0.1)
    tli = int(conn(FPORT).execute("SELECT substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8)").fetchone()[0], 16)
    say(tli == 2, f"F is the primary on timeline {tli}")

    # The new history: F writes, on the new timeline, before anything else runs
    # against it. Its commits start at the fork, so they lie BELOW the position
    # the mirror applied on the old one: the case the per-table floor in
    # Table.Apply would hide if the mirror resumed.
    fc = conn(FPORT)
    if SYNC:
        fc.execute("ALTER SYSTEM RESET synchronized_standby_slots")
        fc.execute("SELECT pg_reload_conf()")
    first = cur_lsn(fc)
    for i in range(50):
        fc.execute("INSERT INTO public.orders (id, customer_id, status, amount, created_at) "
                   "VALUES (%s, 2, 'new-history', 2.00, now())", (ID0 + i,))
    target = cur_lsn(fc)
    print("     the new history spans %X to %X; the mirror's applied position is %s"
          % (first, target, mirror_applied()[0]))

    # 4. the surviving sidecar's standby is rebuilt as a standby of F
    sidecar("stop", PPORT)
    su(f"{PG}/pg_ctl -D {S_DIR} -m immediate stop", check=False)
    fc.execute("SELECT pg_create_physical_replication_slot('qsint_standby', true)")
    su(f"rm -rf {S_DIR}; {PG}/pg_basebackup -D {S_DIR} -R -X stream -S qsint_standby -c fast "
       f"-d 'host=/tmp port={FPORT} user=postgres dbname=postgres'")
    with open(os.path.join(S_DIR, "postgresql.conf"), "a") as f:
        f.write(f"\nport = {SPORT}\nhot_standby_feedback = on\nsync_replication_slots = on\n")
    su(f"chown -R postgres:postgres {S_DIR}; {PG}/pg_ctl -D {S_DIR} -l {BASE}/standby.log -w start")
    wait_replayed(FPORT, SPORT)

    # 5. the sidecar comes back against F
    log_at = os.path.getsize(os.path.join(BASE, "mirror.log"))
    poll = Poller()
    poll.start()
    sidecar("start", FPORT)
    caught = wait_confirmed(FPORT, target)
    time.sleep(2)
    poll.stop()
    say(caught, "the sidecar confirmed the new primary's position")
    poll.report()
    with open(os.path.join(BASE, "mirror.log"), errors="replace") as f:
        f.seek(log_at)
        resnap = [ln for ln in f if "not resuming this table" in ln]
    if SYNC:
        say(not resnap, f"no table needed a re-snapshot ({len(resnap)} did)")
    else:
        say(any("table=public.orders" in ln for ln in resnap),
            "the sidecar re-snapshots public.orders, whose position is from the abandoned history")

    # 6. the mirror equals the new primary's heap, by key
    want, got = heap_orders(FPORT), lake_orders()
    missing = sorted(set(want) - set(got))
    phantom = sorted(set(got) - set(want))
    changed = sorted(k for k in set(want) & set(got) if want[k] != got[k])
    say(not missing, f"no order the new primary has is missing from the mirror ({len(missing)} missing, first {missing[:5]})")
    say(not phantom, f"the mirror has no order the new primary does not have ({len(phantom)} phantom, first {phantom[:5]})")
    say(not changed, f"every order the mirror has carries the new primary's values ({len(changed)} differ, first {changed[:5]})")
    if changed:
        k = changed[0]
        print(f"     id {k}: heap {want[k]} mirror {got[k]}")

    fc.close()
    su(f"{PG}/pg_ctl -D {F} -m immediate stop", check=False)
    print("FAILED: %d" % len(FAIL) if FAIL else "all ok")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
