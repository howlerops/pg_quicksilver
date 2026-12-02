#!/usr/bin/env python3
"""Version skew around pg_quicksilver: a 0.1 database under the 0.2 library and sidecar, a
freshness wait on 0.1, and a dump and restore of a 0.2 database.

upgrade_test.py checks the catalog and the allowlist of an upgrade. This script checks what a
running node does while the versions disagree, and what a restored database answers. It builds
its own small cluster (a primary, hot standbys of it, and one qs-mirror sidecar), with ROWS rows,
and removes it at the end. Every case has the same assertions:

  - no wrong answer: a routed answer equals the heap's answer for the same statement;
  - no crash, and no ERROR reaching a client for an ordinary SELECT;
  - the state is reported somewhere a person can see it: allowlist_problems(), a WARNING, or a
    line of the sidecar's log.

How a table becomes pending, and why the sidecar is never restarted. The sidecar reports, to the
local server it runs beside, how far each mirrored table can be read there. A table the lake has
published past the local server's replay position is pending: the reporter marks it "starting"
(quicksilver.report_starting), and a statement may wait for it. The replay gate keeps the lake at
or behind replay, so a table becomes pending only when the local server's replay position goes
back below what the lake has published, and QS_GATE_ON_REPLAY=off does not produce it (with the
gate off the sidecar reports no limit at all). This script does it by moving the sidecar's local
server, not by restarting the sidecar: the sidecar reaches its local server through a unix
socket, which this script serves with a small proxy (Switch) that forwards to standby A or to
standby B. Standby B is taken from the primary before the pending writes, and its replay is paused,
so it is behind what the sidecar published from A since.

Cases (the default is 1,3, which CI runs; 4 and 5 need --old-prefix):
  1  the 0.1 SQL of each of the three history shapes, under the 0.2 library and sidecar:
       a  pending table, before ALTER EXTENSION UPDATE: the reports of the other table keep
          arriving, and the standby's log has no report_starting ERROR;
       b  after the update, with the sidecar NOT restarted: the reporter calls report_starting.
  2  the freshness_wait statement of case 1a, on the 0.1 shape, while the table is pending: it
     ends at once (no mark, so no wait) with an answer equal to the heap's. It is checked inside
     case 1.
  3  pg_dump of a 0.2 database whose allowlist the operator changed (an operator row; a shipped row
     deleted; one modified; one modified then deleted; one deleted and added back identically; one
     deleted and added back differently) and registry rows, restored into a fresh database on a fresh
     cluster three ways: pg_restore; pg_dump | psql; and pg_restore with a newer release's seed (a
     simulated one: a row the old release did not have, a changed shipped row the operator did not
     touch) between its pre-data and data sections. Each restore must reproduce the allowlist, the
     deleted keys and the shipped keys of the dumped database, with no error, the extension 0.2,
     allowlist_problems() empty, no restored registry row carrying an applied LSN.
  4  the 0.2 SQL reaching standbys that run the ebc7ce5 library after the upgrade ran on the
     primary (the rollout mistake): no crash, no wrong answer; what the old standbys do is printed.
  5  the way back from 0.2: DROP EXTENSION, then CREATE EXTENSION VERSION '0.1' with the 0.1
     script, on the ebc7ce5 library. The state that is gone is printed.

    python3 validate/upgrade/skew_test.py --bin /usr/lib/postgresql/17/bin \\
        --sharedir /usr/share/postgresql/17/extension --sidecar /path/to/qs-mirror \\
        [--cases 1,3,4,5 --old-prefix /path/to/prefix-with-ebc7ce5]

The ebc7ce5 prefix is a copy of the server's installation whose lib/pg_quicksilver.so is built from
commit ebc7ce5 (git archive ebc7ce5 ext/pg_quicksilver, then make with the same PG_CONFIG), and
whose share/extension holds the 0.2 control and SQL files.

Needs psycopg, the 0.2 install and upgrade scripts and the 0.2 library in --sharedir and --bin's
prefix (make install), and a qs-mirror binary. DuckDB's ducklake and sqlite_scanner extensions
are seeded into the primary from --duckdb-ext (default: the first directory under
~postgres/.duckdb/extensions), so no network is needed. The cluster runs as the postgres user
when this script runs as root. Ports: --pport (primary), --sport (standby A), --bport (standby
B), --hport (the sidecar's health); the sidecar's local socket is named for --hport + 1, and
nothing listens on that TCP port. Case 3 restores into a third cluster on --rport (default 8625). Exit status 0 when every check passes.
"""

import argparse
import glob
import os
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.request

import psycopg

HERE = os.path.dirname(os.path.abspath(__file__))
EXT = os.path.join(HERE, "..", "..")  # ext/pg_quicksilver
HISTORY = {
    "first": os.path.join(HERE, "history", "pg_quicksilver--0.1-first.sql"),
    "second": os.path.join(HERE, "history", "pg_quicksilver--0.1-second.sql"),
    "third": os.path.join(HERE, "history", "pg_quicksilver--0.1-third.sql"),
}
UPGRADE = os.path.join(EXT, "pg_quicksilver--0.1--0.2.sql")
INSTALL = os.path.join(EXT, "pg_quicksilver--0.2.sql")

PENDING = "skew_t"  # written while the sidecar's local standby is behind it: pending
QUIET = "skew_u"  # written only before that: not pending, its reports must keep arriving
REPORT_FN = "quicksilver.report_applied_lsn(regclass,pg_lsn)"
STARTING_FN = "quicksilver.report_starting(regclass)"
SAMPLE = "SELECT count(*), sum(n) FROM public.%s"


class Checks:
    def __init__(self):
        self.count = 0
        self.failures = []

    def eq(self, got, want, what):
        self.count += 1
        if got == want:
            print(f"    ok   {what}")
        else:
            print(f"    FAIL {what}")
            print(f"         got {got!r}, want {want!r}")
            self.failures.append(what)

    def ok(self, cond, what):
        self.eq(bool(cond), True, what)


def as_postgres():
    return os.geteuid() == 0


def chown(path):
    if as_postgres():
        shutil.chown(path, "postgres", "postgres")


def run_pg(argv, env, check=True):
    """A PostgreSQL program (initdb, pg_ctl, pg_basebackup), as the postgres user when root."""
    kw = {"env": env, "capture_output": True, "text": True}
    if as_postgres():
        kw["user"] = "postgres"
    proc = subprocess.run(argv, **kw)
    if check and proc.returncode != 0:
        raise RuntimeError(f"{argv[0]} failed: {proc.stdout}{proc.stderr}")
    return proc


def wait_until(pred, timeout, step=0.2):
    end = time.time() + timeout
    while time.time() < end:
        try:
            if pred():
                return True
        except psycopg.Error:
            pass
        time.sleep(step)
    return False


def http_ok(url):
    try:
        with urllib.request.urlopen(url, timeout=2) as r:
            return r.status == 200
    except Exception:
        return False


def pump(src, dst):
    try:
        while True:
            data = src.recv(65536)
            if not data:
                break
            dst.sendall(data)
    except OSError:
        pass
    for s in (src, dst):
        try:
            s.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass


class Switch:
    """A unix-socket listener that forwards each connection to the TCP port it currently names.
    switch() moves the sidecar's local server without restarting the sidecar: every open
    connection through it is closed, so the sidecar's next connection goes to the new port."""

    def __init__(self, path, port):
        self.path = path
        self.port = port
        self.lock = threading.Lock()
        self.pairs = []
        if os.path.exists(path):
            os.remove(path)
        self.srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.srv.bind(path)
        os.chmod(path, 0o777)
        self.srv.listen(64)
        threading.Thread(target=self.accept_loop, daemon=True).start()

    def accept_loop(self):
        while True:
            try:
                client, _ = self.srv.accept()
            except OSError:
                return
            threading.Thread(target=self.serve, args=(client,), daemon=True).start()

    def serve(self, client):
        with self.lock:
            port = self.port
        try:
            up = socket.create_connection(("127.0.0.1", port))
        except OSError:
            client.close()
            return
        with self.lock:
            self.pairs.append((client, up))
        t = threading.Thread(target=pump, args=(up, client), daemon=True)
        t.start()
        pump(client, up)
        t.join()

    def switch(self, port):
        with self.lock:
            self.port = port
            pairs, self.pairs = self.pairs, []
        for a, b in pairs:
            for s in (a, b):
                try:
                    s.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

    def close(self):
        self.switch(self.port)
        try:
            self.srv.close()
        except OSError:
            pass
        if os.path.exists(self.path):
            os.remove(self.path)


class Cluster:
    """A primary, physical standbys of it, and one sidecar whose local server is the switch's."""

    def __init__(self, args, root, pport, sport, bport, hport):
        self.args = args
        self.root = root
        self.bin = args.bin
        self.lib = os.path.join(os.path.dirname(self.bin), "lib")
        self.pport, self.sport, self.bport, self.hport = pport, sport, bport, hport
        self.socket_port = hport + 1
        self.primary = os.path.join(root, "primary")
        self.mirror = os.path.join(root, "mirror")
        self.sidecar_log = os.path.join(root, "mirror.log")
        self.sidecar_proc = None
        self.switch = None
        self.servers = []  # data directories to stop, in the order they were started
        self.bindirs = {}  # data directory -> the binaries it runs, when not the primary's

    def env(self, bindir=None):
        e = dict(os.environ)
        e["LD_LIBRARY_PATH"] = os.path.join(os.path.dirname(bindir or self.bin), "lib")
        return e

    def pg(self, prog, bindir=None):
        return os.path.join(bindir or self.bin, prog)

    def init_primary(self):
        run_pg([self.pg("initdb"), "-D", self.primary, "-U", "postgres", "-A", "trust", "-E", "UTF8",
                "--locale=C.UTF-8", "--locale-provider=builtin", "--builtin-locale=C"], self.env())
        seed_duckdb(self.primary, self.args.duckdb_ext)
        os.makedirs(self.mirror, exist_ok=True)
        with open(os.path.join(self.primary, "postgresql.conf"), "a", encoding="utf-8") as f:
            f.write(f"""
port = {self.pport}
listen_addresses = 'localhost'
unix_socket_directories = '{self.root}'
wal_level = logical
shared_preload_libraries = 'pg_duckdb,pg_quicksilver'
max_wal_senders = 10
max_replication_slots = 10
max_connections = 50
shared_buffers = 128MB
timezone = 'UTC'
duckdb.postgres_role = 'qs_duck'
duckdb.enable_external_access = off
duckdb.allowed_directories = '{self.mirror}'
""")
        chown(self.root)
        chown_tree(self.primary)
        chown(self.mirror)
        run_pg([self.pg("pg_ctl"), "-D", self.primary, "-l", os.path.join(self.root, "primary.log"), "-w",
                "start"], self.env())
        self.servers.append(self.primary)

    def conn(self, port, db="app"):
        return psycopg.connect(host="localhost", port=port, user="postgres", dbname=db, autocommit=True)

    def pconn(self, db="app"):
        return self.conn(self.pport, db)

    def make_standby(self, name, port, slot, bindir=None):
        """A physical standby of the primary, taken now, on port, replaying. bindir: the binaries it
        runs (default: the primary's)."""
        d = os.path.join(self.root, name)
        with self.pconn("postgres") as c:
            c.execute("SELECT pg_create_physical_replication_slot(%s, true)", (slot,))
        run_pg([self.pg("pg_basebackup", bindir), "-D", d, "-R", "-X", "stream", "-S", slot, "-c", "fast",
                "-d", f"host=localhost port={self.pport} user=postgres dbname=postgres"], self.env(bindir))
        with open(os.path.join(d, "postgresql.conf"), "a", encoding="utf-8") as f:
            f.write(f"""
port = {port}
unix_socket_directories = '{self.root}'
hot_standby_feedback = on
track_functions = 'all'
log_min_messages = warning
""")
        chown_tree(d)
        run_pg([self.pg("pg_ctl", bindir), "-D", d, "-l", os.path.join(self.root, f"{name}.log"), "-w", "start"],
               self.env(bindir))
        self.servers.append(d)
        if bindir:
            self.bindirs[d] = bindir
        return d

    def start_sidecar(self):
        """The sidecar as the plugin configures it in a Pod (sidecar.sh of validate/real), with its
        local server reached through the switch."""
        env = self.env()
        env.update({
            "QS_CLUSTER": "skew", "QS_MODE": "shadow", "QS_INGEST": "logical", "QS_DUCKLAKE": "on",
            "QS_DUCKLAKE_RETENTION": "60s", "QS_SERVE_WITH_HALTED_TABLES": "on",
            "QS_TABLES": f"public.{PENDING},public.{QUIET}", "QS_SLOT": "qs_skew",
            "QS_PUBLICATION": "qs_skew", "QS_MIRROR_PATH": self.mirror, "QS_FRESHNESS_SLO": "30s",
            "QS_PRIMARY_HOST": "localhost", "QS_PRIMARY_PORT": str(self.pport),
            "QS_LOCAL_SOCKET_DIR": self.root, "QS_LOCAL_PORT": str(self.socket_port),
            "QS_DATABASE": "app", "QS_PGUSER": "postgres", "QS_POD_NAME": "skew-1",
            "QS_HEALTH_ADDR": f"127.0.0.1:{self.hport}",
        })
        log = open(self.sidecar_log, "ab")
        kw = {"env": env, "stdout": log, "stderr": subprocess.STDOUT, "start_new_session": True}
        if as_postgres():
            kw["user"] = "postgres"
        self.sidecar_proc = subprocess.Popen([self.args.sidecar], **kw)
        log.close()
        if not wait_until(lambda: http_ok(f"http://127.0.0.1:{self.hport}/readyz"), 240, 0.5):
            raise RuntimeError(f"the sidecar never became ready; see {self.sidecar_log}")

    def stop_sidecar(self):
        if self.sidecar_proc is None:
            return
        self.sidecar_proc.send_signal(signal.SIGTERM)
        try:
            self.sidecar_proc.wait(timeout=60)
        except subprocess.TimeoutExpired:
            self.sidecar_proc.kill()
            self.sidecar_proc.wait()
        self.sidecar_proc = None

    def stop_all(self):
        self.stop_sidecar()
        if self.switch is not None:
            self.switch.close()
            self.switch = None
        for d in reversed(self.servers):
            if os.path.exists(os.path.join(d, "postmaster.pid")):
                bindir = self.bindirs.get(d)
                run_pg([self.pg("pg_ctl", bindir), "-D", d, "-m", "fast", "-w", "stop"], self.env(bindir), check=False)
        self.servers = []


def chown_tree(path):
    if not as_postgres():
        return
    chown(path)
    for dirpath, dirnames, filenames in os.walk(path):
        for n in dirnames + filenames:
            chown(os.path.join(dirpath, n))


def log_errors(path, needle):
    """ERROR lines of a log that mention needle."""
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            return sum(1 for line in f if "ERROR" in line and needle in line)
    except OSError:
        return 0


def seed_duckdb(pgdata, source):
    """pg_duckdb's extension directory of the primary, before its first start: the base backups copy
    it to the standbys, and nothing needs to be installed from the network."""
    if not source:
        candidates = sorted(glob.glob("/var/lib/postgresql/.duckdb/extensions/*/*"))
        source = candidates[0] if candidates else None
    if not source:
        return
    version = os.path.basename(os.path.dirname(source))
    dst = os.path.join(pgdata, "pg_duckdb", "extensions", version, os.path.basename(source))
    shutil.copytree(source, dst, dirs_exist_ok=True)


def install_duckdb(conn):
    """validate/real/setup.sh's step: the lake's DuckDB extensions are installed on the primary,
    with external access allowed for this session, before a standby's base backup copies them.
    A standby built without it cannot attach the lake (docs/16, "Before the base backup")."""
    conn.execute("SET duckdb.enable_external_access = on")
    conn.execute("SET duckdb.allowed_directories = ''")
    conn.execute("SELECT duckdb.install_extension('ducklake')")
    conn.execute("SELECT duckdb.install_extension('sqlite')")


def create_shape(args, conn, shape):
    """pg_quicksilver at 0.1: the shape's script is the 0.1 install script while CREATE EXTENSION
    reads it, and is removed afterwards."""
    dst = os.path.join(args.sharedir, "pg_quicksilver--0.1.sql")
    shutil.copyfile(HISTORY[shape], dst)
    try:
        conn.execute("CREATE EXTENSION pg_quicksilver VERSION '0.1'")
    finally:
        os.remove(dst)


def make_tables(conn, rows):
    for name in (PENDING, QUIET):
        conn.execute(f"""CREATE TABLE public.{name} (id integer PRIMARY KEY, n integer NOT NULL,
                         amt numeric(12,2) NOT NULL, c text NOT NULL)""")
        conn.execute(f"""INSERT INTO public.{name}
                         SELECT g, g %% 97, (g %% 1000) / 4.0, 'k' || (g %% 13) FROM generate_series(1, %s) g""",
                     (rows,))


def scalar(conn, sql, params=None):
    return conn.execute(sql, params).fetchone()[0]


def answer(conn, sql, route, wait_ms=None):
    """The statement's rows under quicksilver.route, and the side that answered (from
    quicksilver.last_decision). An error propagates: an ERROR reaching a client is a failure.
    The cost gates (min_rows, min_cost) are set to 0 for a routed answer: a 1000-row table
    would otherwise always stay on the heap, and nothing would be compared."""
    conn.execute("SELECT set_config('quicksilver.route', %s, false)", (route,))
    if route == "auto":
        conn.execute("SELECT set_config('quicksilver.min_rows', '0', false), set_config('quicksilver.min_cost', '0', false)")
    if wait_ms is not None:
        conn.execute("SELECT set_config('quicksilver.freshness_wait', %s, false)", (str(wait_ms),))
    try:
        rows = conn.execute(sql).fetchall()
    finally:
        if wait_ms is not None:
            conn.execute("RESET quicksilver.freshness_wait")
    side = conn.execute("SELECT side FROM quicksilver.last_decision()").fetchone()[0]
    return rows, side


def fn_calls(conn, signature):
    """How many times this server has run a function (track_functions = all)."""
    return int(scalar(conn, """SELECT coalesce(sum(calls), 0) FROM pg_stat_user_functions
                               WHERE funcid = to_regprocedure(%s)""", (signature,)))


def wait_replayed(pconn, sconn, timeout=180):
    """The standby has replayed up to the primary's current WAL position."""
    want = scalar(pconn, "SELECT pg_current_wal_lsn()::text")
    return wait_until(lambda: scalar(sconn, "SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn", (want,)), timeout)


def wait_published(pconn, sconn, timeout=120):
    """The sidecar has published what the primary had when this is called, for PENDING: the
    applied LSN the standby reports for it has reached the primary's position."""
    want = scalar(pconn, "SELECT pg_current_wal_lsn()::text")
    return wait_until(lambda: scalar(sconn, """SELECT coalesce(max(applied_lsn), '0/0'::pg_lsn) >= %s::pg_lsn
                                               FROM quicksilver.mirror_status()
                                               WHERE heap = 'public.%s'::regclass""" % ("%s", PENDING),
                                     (want,)), timeout, 0.3)


def wait_mirrored(sconn, timeout=240):
    """Both tables are usable and fresh on this server: the sidecar has reported them."""
    def ready():
        return scalar(sconn, """SELECT count(*) FROM quicksilver.mirror_status()
                                WHERE heap IN ('public.%s'::regclass, 'public.%s'::regclass)
                                  AND usable AND fresh""" % (PENDING, QUIET)) == 2
    return wait_until(ready, timeout, 0.5)


def build(args, root, shape):
    """A primary (0.1 of shape, or 0.2 when shape is None) with its tables, standby A behind the
    switch, and the sidecar running. Returns the cluster and a primary connection."""
    cl = Cluster(args, root, args.pport, args.sport, args.bport, args.hport)
    try:
        cl.init_primary()
        with cl.pconn("postgres") as admin:
            admin.execute("CREATE DATABASE app")
        pc = cl.pconn()
        pc.execute("CREATE ROLE qs_duck")
        pc.execute("CREATE EXTENSION pg_duckdb")
        if shape is None:
            pc.execute("CREATE EXTENSION pg_quicksilver")
        else:
            create_shape(args, pc, shape)
        pc.execute("GRANT qs_duck TO quicksilver_mirror_reader")
        make_tables(pc, args.rows)
        install_duckdb(pc)
        cl.make_standby("a", args.sport, "skew_a")
        cl.switch = Switch(os.path.join(root, f".s.PGSQL.{cl.socket_port}"), args.sport)
        cl.start_sidecar()
    except BaseException:
        cl.stop_all()
        raise
    return cl, pc


def case1(args, c, shape, root):
    label = f"case1/{shape}"
    print(f"== {label}")
    cl, pc = build(args, root, shape)
    sa = cl.conn(args.sport)
    sb = None
    b_log = os.path.join(root, "b.log")
    try:
        c.ok(wait_mirrored(sa), f"{label}: both tables are mirrored and fresh on standby A")
        # standby B: taken now, so it is behind every write made after this; paused at once
        cl.make_standby("b", args.bport, "skew_b")
        sb = cl.conn(args.bport)
        sb.execute("SELECT pg_wal_replay_pause()")
        # the write that makes PENDING pending: standby A replays it and the sidecar publishes it
        # from there; standby B, paused behind it, is then the local server
        pc.execute(f"INSERT INTO public.{PENDING} SELECT 1000000 + g, 1, 1.0, 'p' FROM generate_series(1, 200) g")
        c.ok(wait_published(pc, sa), f"{label}: the sidecar published the new rows (from standby A)")
        cl.switch.switch(args.bport)
        time.sleep(3)  # the sidecar's next ticks read standby B's paused replay position
        c.ok(scalar(sb, "SELECT NOT fresh FROM quicksilver.mirror_status() WHERE heap = 'public.%s'::regclass" % PENDING),
             f"{label}: {PENDING} is not readable on standby B (published past its replay)")
        c.ok(scalar(sb, "SELECT fresh FROM quicksilver.mirror_status() WHERE heap = 'public.%s'::regclass" % QUIET),
             f"{label}: {QUIET} is readable on standby B (not written past its replay)")

        # Phase a, case 1: the 0.1 SQL, before ALTER EXTENSION UPDATE.
        calls0 = fn_calls(sb, REPORT_FN)
        errs0 = log_errors(b_log, "report_starting")
        time.sleep(4)
        calls = fn_calls(sb, REPORT_FN) - calls0
        c.ok(calls >= 2, f"{label}: reports keep arriving while {PENDING} is pending ({calls} report calls)")
        errs = log_errors(b_log, "report_starting") - errs0
        c.eq(errs, 0, f"{label}: no report_starting ERROR on standby B while pending ({errs} lines)")

        # Phase a, case 2: a statement with freshness_wait, on the 0.1 shape, while pending.
        heap, _ = answer(sb, SAMPLE % PENDING, "heap")
        t0 = time.time()
        routed, side = answer(sb, SAMPLE % PENDING, "auto", wait_ms=2000)
        took = time.time() - t0
        c.ok(took < 2 + 20, f"{label}: a statement with freshness_wait = 2000 ms ends within the wait ({took:.1f} s)")
        c.eq(routed, heap, f"{label}: its answer equals the heap's (side: {side})")
        quiet_heap, _ = answer(sb, SAMPLE % QUIET, "heap")
        quiet_routed, quiet_side = answer(sb, SAMPLE % QUIET, "auto")
        c.eq(quiet_routed, quiet_heap, f"{label}: a statement on {QUIET} equals the heap's (side: {quiet_side})")
        c.eq(quiet_side, "mirror", f"{label}: the statement on {QUIET} is answered by the mirror (positive control)")
        if quiet_side != "mirror":
            print("         reason:", sb.execute("SELECT reason, detail FROM quicksilver.last_decision()").fetchone())
            print("         status:", sb.execute("SELECT heap, usable, fresh, reason, applied_lsn, current_lsn FROM quicksilver.mirror_status()").fetchall())

        # Phase b, case 1: ALTER EXTENSION UPDATE, no sidecar restart. Standby B replays the update
        # (so it has report_starting), then is paused again behind what standby A publishes.
        pid = cl.sidecar_proc.pid
        sb.execute("SELECT pg_wal_replay_resume()")
        pc.execute("SET lock_timeout = '5s'")
        pc.execute("ALTER EXTENSION pg_quicksilver UPDATE")
        c.ok(wait_replayed(pc, sb), f"{label}: standby B replayed the update")
        c.ok(scalar(sb, "SELECT to_regprocedure(%s) IS NOT NULL", (STARTING_FN,)),
             f"{label}: standby B has report_starting after the update")
        c.eq(cl.sidecar_proc.pid, pid, f"{label}: the sidecar was not restarted")
        sb.execute("SELECT pg_wal_replay_pause()")
        cl.switch.switch(args.sport)
        pc.execute(f"INSERT INTO public.{PENDING} SELECT 2000000 + g, 1, 1.0, 'q' FROM generate_series(1, 200) g")
        c.ok(wait_published(pc, sa), f"{label}: the sidecar published the rows written after the update")
        starting0 = fn_calls(sb, STARTING_FN)
        errs1 = log_errors(b_log, "report_starting")
        cl.switch.switch(args.bport)
        c.ok(wait_until(lambda: fn_calls(sb, STARTING_FN) > starting0, 60),
             f"{label}: the reporter calls report_starting after the update, without a sidecar restart")
        time.sleep(2)
        c.eq(log_errors(b_log, "report_starting") - errs1, 0, f"{label}: no report_starting ERROR after the update")
        sb.execute("SELECT pg_wal_replay_resume()")
    finally:
        if sb is not None:
            sb.close()
        sa.close()
        pc.close()
        cl.stop_all()




# The new case 3 and its helpers (spliced into skew_test.py in place of the old case3).
def case3(args, c, root):
    """A 0.2 database with the operator's changes to the allowlist and the sidecar's registry rows,
    dumped with pg_dump, and restored three ways into fresh databases on a fresh cluster (no sidecar,
    no lake there): pg_restore, pg_dump | psql, and pg_restore with a newer release's seed in between.
    Each restore must reproduce the dumped database's allowlist, deleted keys and shipped keys."""
    label = "case3"
    print(f"== {label}")
    cl, pc = build(args, root, None)
    sa = cl.conn(args.sport)
    ry = Cluster(args, os.path.join(root, "restore"), args.rport, 0, 0, 0)
    try:
        c.ok(wait_mirrored(sa), f"{label}: both tables are mirrored on standby A before the dump")
        # The operator's changes, one per case of the dump (pg_quicksilver--0.2.sql, allowlist_shipped).
        pc.execute("""INSERT INTO quicksilver.allowlist (kind, ident, options, verified_by)
                      VALUES ('aggregate', 'sum(smallint)', '{}', 'operator: mine')""")
        pc.execute("DELETE FROM quicksilver.allowlist WHERE kind = 'feature' AND ident = 'limit'")
        pc.execute("UPDATE quicksilver.allowlist SET collation_rule = 'any' WHERE kind = 'aggregate' AND ident = 'count()'")
        pc.execute("UPDATE quicksilver.allowlist SET note = 'operator: modified then deleted' "
                   "WHERE kind = 'aggregate' AND ident = 'min(text)'")
        pc.execute("DELETE FROM quicksilver.allowlist WHERE kind = 'aggregate' AND ident = 'min(text)'")
        pc.execute("CREATE TEMP TABLE saved_same AS SELECT * FROM quicksilver.allowlist "
                   "WHERE kind = 'feature' AND ident = 'order_by'")
        pc.execute("DELETE FROM quicksilver.allowlist WHERE kind = 'feature' AND ident = 'order_by'")
        pc.execute("INSERT INTO quicksilver.allowlist SELECT * FROM saved_same")
        pc.execute("DELETE FROM quicksilver.allowlist WHERE kind = 'feature' AND ident = 'group_by'")
        pc.execute("""INSERT INTO quicksilver.allowlist (kind, ident, options, verified_by)
                      VALUES ('feature', 'group_by', '{}', 'operator: re-added')""")
        registry = scalar(pc, "SELECT count(*) FROM quicksilver.mirrors")
        # The registry's applied_lsn is "the durable copy, written on the primary" (the 0.2 install
        # script, at the registry): the sidecar leaves it NULL, so this sets it as a writer would.
        pc.execute("UPDATE quicksilver.mirrors SET applied_lsn = pg_current_wal_lsn()")
        print(f"    info: registry rows with a durable applied LSN before the dump: "
              f"{scalar(pc, 'SELECT count(*) FROM quicksilver.mirrors WHERE applied_lsn IS NOT NULL')}")
        c.ok(registry >= 2, f"{label}: the sidecar registered its tables ({registry} registry rows)")
        c.eq(try_query(pc, "SELECT kind || '/' || ident FROM quicksilver.allowlist_deleted ORDER BY 1", []),
             [("aggregate/min(text)",), ("feature/limit",)],
             f"{label}: the dumped database records the two shipped keys the operator deleted")
        source = allowlist_state(pc)
        source_order_by = try_query(pc, ORDER_BY_ROW)
        cl.stop_sidecar()
        dump = os.path.join(root, "app.dump")
        plain = os.path.join(root, "app.sql")
        globals_sql = os.path.join(root, "globals.sql")
        run_pg([cl.pg("pg_dumpall"), "--globals-only", "-h", "localhost", "-p", str(args.pport), "-U", "postgres",
                "-f", globals_sql], cl.env())
        run_pg([cl.pg("pg_dump"), "-Fc", "-h", "localhost", "-p", str(args.pport), "-U", "postgres", "-d", "app",
                "-f", dump], cl.env())
        run_pg([cl.pg("pg_dump"), "-h", "localhost", "-p", str(args.pport), "-U", "postgres", "-d", "app",
                "-f", plain], cl.env())
        os.chmod(dump, 0o644)
        os.chmod(plain, 0o644)

        ry.init_primary()
        with ry.pconn("postgres") as admin:
            admin.execute("CREATE DATABASE app")
        run_pg([ry.pg("psql"), "-X", "-q", "-h", "localhost", "-p", str(args.rport), "-U", "postgres", "-d",
                "postgres", "-v", "ON_ERROR_STOP=0", "-f", globals_sql], ry.env(), check=False)
        restore = run_pg([ry.pg("pg_restore"), "-h", "localhost", "-p", str(args.rport), "-U", "postgres",
                          "-d", "app", dump], ry.env(), check=False)
        errors = [line for line in restore.stderr.splitlines() if line.startswith("pg_restore: error")]
        print(f"    pg_restore exit {restore.returncode}, {len(errors)} errors")
        for line in errors[:6]:
            print(f"      {line[:220]}")
        rc = ry.pconn()
        c.eq(restore.returncode, 0, f"{label}: pg_restore finished without errors")
        c.eq(len(errors), 0, f"{label}: pg_restore reported no error")
        c.eq(scalar(rc, "SELECT extversion FROM pg_extension WHERE extname = 'pg_quicksilver'"), "0.2",
             f"{label}: the restored extension is 0.2")
        c.eq([p for (p,) in rows_of(rc, "SELECT * FROM quicksilver.allowlist_problems()")], [],
             f"{label}: allowlist_problems() is empty after the restore")
        check_restored(c, label, rc, allowlist_state(rc), source, source_order_by)
        c.eq(scalar(rc, "SELECT count(*) FROM quicksilver.mirrors"), registry,
             f"{label}: the registry rows are restored ({registry})")
        # applied_lsn is this cluster's WAL position for the lake. The router takes it as a floor on
        # a standby (qs_load_mirrors, Max with the report), so a value from another cluster must not
        # arrive with a restore.
        c.eq(scalar(rc, "SELECT count(*) FROM quicksilver.mirrors WHERE applied_lsn IS NOT NULL"), 0,
             f"{label}: no restored registry row carries an applied LSN from the dumped cluster")
        c.ok(scalar(rc, "SELECT count(*) = 0 FROM quicksilver.mirror_status() WHERE usable AND fresh"),
             f"{label}: no restored table is usable and fresh (no reports on this node)")
        rc.execute("SET quicksilver.route = 'auto'")
        heap, _ = answer(rc, SAMPLE % PENDING, "heap")
        routed, side = answer(rc, SAMPLE % PENDING, "auto")
        c.eq(side, "heap", f"{label}: a statement on the restored table is answered from the heap")
        reason, detail = rc.execute("SELECT reason, detail FROM quicksilver.last_decision()").fetchone()
        print(f"    info: the reason the restored node gives: {reason!r}; {str(detail)[:160]!r}")
        c.ok(bool(reason), f"{label}: with a reason")
        c.eq(routed, heap, f"{label}: and equals the heap's answer")
        rc.close()

        # pg_dump | psql: the plain format, into a database of its own
        run_pg([ry.pg("psql"), "-X", "-q", "-h", "localhost", "-p", str(args.rport), "-U", "postgres", "-d",
                "postgres", "-c", "CREATE DATABASE app_plain"], ry.env())
        psql = run_pg([ry.pg("psql"), "-X", "-q", "-h", "localhost", "-p", str(args.rport), "-U", "postgres",
                       "-d", "app_plain", "-v", "ON_ERROR_STOP=1", "-f", plain], ry.env(), check=False)
        c.eq(psql.returncode, 0, f"{label}: the plain dump restores through psql without error")
        pl = ry.conn(args.rport, "app_plain")
        check_restored(c, f"{label}/psql", pl, allowlist_state(pl), source, source_order_by)
        pl.close()

        # pg_restore --disable-triggers: the restore's triggers do not run, so the operator's changes are in the
        # tables and unapplied. The load must say so and admit nothing they name (a row the operator deleted is
        # still there, and not admitted); allowlist_reapply() applies them, and the allowlist is the dumped one.
        run_pg([ry.pg("psql"), "-X", "-q", "-h", "localhost", "-p", str(args.rport), "-U", "postgres", "-d",
                "postgres", "-c", "CREATE DATABASE app_notrig"], ry.env())
        # --disable-triggers applies to a data-only restore (pg_restore's documentation): the schema, the
        # extension and its seed first, then the data with the triggers of the target's tables disabled.
        run_pg([ry.pg("pg_restore"), "-h", "localhost", "-p", str(args.rport), "-U", "postgres", "-d", "app_notrig",
                "--section=pre-data", dump], ry.env())
        notrig = run_pg([ry.pg("pg_restore"), "--data-only", "--disable-triggers", "-h", "localhost", "-p",
                         str(args.rport), "-U", "postgres", "-d", "app_notrig", dump], ry.env(), check=False)
        c.eq(notrig.returncode, 0, f"{label}/notrig: pg_restore --disable-triggers finished without errors")
        nt = ry.conn(args.rport, "app_notrig")
        unapplied = [p for (p,) in rows_of(nt, "SELECT * FROM quicksilver.allowlist_problems()")]
        for p in unapplied[:8]:
            print(f"    info: {p[:200]}")
        c.eq(len(unapplied), 5, f"{label}/notrig: the load reports the five changes it does not apply")
        c.ok(bool(unapplied) and all("allowlist_reapply" in p for p in unapplied),
             f"{label}/notrig: every problem names the fix, allowlist_reapply()")
        limit_admitted = "SELECT count(*) FROM quicksilver.unsafe_constructs('SELECT 1 AS a ORDER BY 1 LIMIT 1') WHERE kind = 'feature' AND ident = 'limit'"
        c.eq(scalar(nt, limit_admitted), 1, f"{label}/notrig: a row the operator deleted, still present, admits nothing")
        nt.execute("SELECT quicksilver.allowlist_reapply()")
        c.eq([p for (p,) in rows_of(nt, "SELECT * FROM quicksilver.allowlist_problems()")], [],
             f"{label}/notrig: after allowlist_reapply() no problem is left")
        c.eq(scalar(nt, limit_admitted), 1, f"{label}/notrig: the deleted row stays unadmitted after the repair")
        c.eq(allowlist_state(nt), source, f"{label}/notrig: after the repair the allowlist equals the dumped database's")
        nt.close()

        # A newer release's seed between the two sections of a pg_restore: the seed's new row appears, a
        # shipped row the operator did not touch takes the new shipped form, and the operator's changes hold.
        run_pg([ry.pg("psql"), "-X", "-q", "-h", "localhost", "-p", str(args.rport), "-U", "postgres", "-d",
                "postgres", "-c", "CREATE DATABASE app_newer"], ry.env())
        run_pg([ry.pg("pg_restore"), "-h", "localhost", "-p", str(args.rport), "-U", "postgres", "-d", "app_newer",
                "--section=pre-data", dump], ry.env())
        nc = ry.conn(args.rport, "app_newer")
        try:
            nc.execute(NEWER_SEED)
        except (psycopg.errors.UndefinedTable, psycopg.errors.UndefinedColumn) as e:
            c.ok(False, f"{label}/newer: the simulated seed applies to the restored shape ({e.diag.message_primary})")
        nrestore = run_pg([ry.pg("pg_restore"), "-h", "localhost", "-p", str(args.rport), "-U", "postgres",
                           "-d", "app_newer", "--section=data", dump], ry.env(), check=False)
        c.eq(nrestore.returncode, 0, f"{label}/newer: the data section restores without error")
        c.eq(scalar(nc, "SELECT count(*) FROM quicksilver.allowlist WHERE kind = 'feature' AND ident = 'skew_newer'"), 1,
             f"{label}/newer: the row the newer seed adds is there once")
        c.eq(scalar(nc, "SELECT note FROM quicksilver.allowlist WHERE kind = 'aggregate' AND ident = 'max(text)'"),
             "newer shipped form", f"{label}/newer: a shipped row the operator did not touch has the newer shipped form")
        c.eq(scalar(nc, "SELECT collation_rule FROM quicksilver.allowlist WHERE kind = 'aggregate' AND ident = 'count()'"),
             "any", f"{label}/newer: the operator's change to a shipped row holds")
        c.eq(scalar(nc, "SELECT count(*) FROM quicksilver.allowlist WHERE kind = 'feature' AND ident = 'limit'"), 0,
             f"{label}/newer: the row the operator deleted stays deleted")
        nc.close()
    finally:
        sa.close()
        ry.stop_all()
        cl.stop_all()


ALLOWLIST_ROWS = """SELECT count(*), coalesce(md5(string_agg(concat_ws('|', kind, ident, collation_rule, volatility,
                      options::text, verified_by, coalesce(note, '<null>')), chr(10) ORDER BY kind, ident)), '')
                    FROM quicksilver.allowlist"""
ALLOWLIST_DELETED = """SELECT count(*), coalesce(md5(string_agg(concat_ws('|', kind, ident), chr(10)
                         ORDER BY kind, ident)), '') FROM quicksilver.allowlist_deleted"""
ALLOWLIST_SHIPPED = """SELECT count(*), coalesce(md5(string_agg(concat_ws('|', kind, ident, shipped_md5), chr(10)
                         ORDER BY kind, ident)), '') FROM quicksilver.allowlist_shipped"""

# What a newer release's seed adds, applied between the pre-data and the data section of a restore: a
# shipped row the old release did not have, and a changed shipped row ('max(text)') the operator did not
# touch, with its shipped md5 recomputed as the new seed would hold it.
NEWER_SEED = """
INSERT INTO quicksilver.allowlist (kind, ident, collation_rule, volatility, options, verified_by, note)
VALUES ('feature', 'skew_newer', 'none', 'immutable', '{}', 'newer seed (simulated)', 'new');
INSERT INTO quicksilver.allowlist_shipped (kind, ident, shipped_md5)
VALUES ('feature', 'skew_newer', md5(row('none', 'immutable', '{}'::text[], 'newer seed (simulated)', 'new')::text));
UPDATE quicksilver.allowlist SET note = 'newer shipped form' WHERE kind = 'aggregate' AND ident = 'max(text)';
UPDATE quicksilver.allowlist_shipped s
   SET shipped_md5 = md5(row(a.collation_rule, a.volatility, a.options, a.verified_by, a.note)::text)
  FROM quicksilver.allowlist a
 WHERE s.kind = 'aggregate' AND s.ident = 'max(text)' AND a.kind = s.kind AND a.ident = s.ident;
"""


def try_query(conn, sql, default=None):
    """The rows of sql, or default when a table it reads does not exist (a database of an older release):
    a check that reads it fails, and nothing stops the others."""
    try:
        return conn.execute(sql).fetchall()
    except (psycopg.errors.UndefinedTable, psycopg.errors.UndefinedColumn):
        return default


def allowlist_state(conn):
    """The allowlist, its deleted keys and its shipped keys, as (count, md5) each; None for a table that
    does not exist."""
    return tuple(None if (r := try_query(conn, q)) is None else r[0] for q in
                 (ALLOWLIST_ROWS, ALLOWLIST_DELETED, ALLOWLIST_SHIPPED))


ORDER_BY_ROW = """SELECT kind, ident, collation_rule, volatility, options::text, verified_by, note
                  FROM quicksilver.allowlist WHERE kind = 'feature' AND ident = 'order_by'"""


def check_restored(c, label, conn, state, source, order_by_row):
    """The restored allowlist is the dumped one (the same rows, deleted keys and shipped keys), and each
    operator case reads as the operator left it. order_by_row: the dumped row of the shipped key that the
    operator deleted and added back identically."""
    c.eq(state, source, f"{label}: the allowlist, its deleted keys and its shipped keys equal the dumped database's")
    c.eq(scalar(conn, "SELECT count(*) FROM quicksilver.allowlist WHERE verified_by = 'operator: mine'"), 1,
         f"{label}: the operator's row is there exactly once")
    c.eq(scalar(conn, "SELECT count(*) - count(DISTINCT (kind, ident)) FROM quicksilver.allowlist"), 0,
         f"{label}: no allowlist key is duplicated")
    c.eq(scalar(conn, "SELECT count(*) FROM quicksilver.allowlist WHERE kind = 'feature' AND ident = 'limit'"), 0,
         f"{label}: a shipped row the operator deleted stays deleted")
    c.eq(scalar(conn, "SELECT count(*) FROM quicksilver.allowlist WHERE kind = 'aggregate' AND ident = 'min(text)'"), 0,
         f"{label}: a shipped row the operator modified and then deleted stays deleted")
    c.eq(scalar(conn, "SELECT collation_rule FROM quicksilver.allowlist WHERE kind = 'aggregate' AND ident = 'count()'"),
         "any", f"{label}: a shipped row the operator modified keeps the operator's value")
    c.eq(try_query(conn, ORDER_BY_ROW), order_by_row,
         f"{label}: a shipped row deleted and added back identically is restored as dumped")
    c.eq(scalar(conn, "SELECT verified_by FROM quicksilver.allowlist WHERE kind = 'feature' AND ident = 'group_by'"),
         "operator: re-added", f"{label}: a shipped row deleted and added back differently keeps the new row")


def rows_of(conn, sql):
    return conn.execute(sql).fetchall()


ROUTE_STATEMENTS = [
    ("cte", "WITH x AS (SELECT count(*) AS n FROM public.%s) SELECT n FROM x"),
    ("text_filter", "SELECT count(*) FROM public.%s WHERE c = 'k1'"),
    ("numeric_sum", "SELECT sum(amt) FROM public.%s"),
    ("numeric_cmp", "SELECT count(*) FROM public.%s WHERE amt > 10.5"),
    ("int_arith", "SELECT sum(n * 2 + 1) FROM public.%s WHERE n > 3"),
    ("group_order", "SELECT n %% 5, count(*) FROM public.%s GROUP BY 1 ORDER BY 1"),
]


def case4(args, c, root):
    """The rollout mistake: the 0.2 SQL reaches a node whose library is still ebc7ce5. The primary
    runs the new library, the standbys (A and B) the old one, and the database is 0.1 when the
    upgrade is run on the primary. The old library's standbys replay the 0.2 catalog; nothing about
    them is asserted beyond what docs/16 requires (no crash, no wrong answer): what they do is
    printed."""
    label = "case4"
    print(f"== {label} (standbys on the ebc7ce5 library: {args.old_prefix})")
    old_bin = os.path.join(args.old_prefix, "usr", "lib", "postgresql", "17", "bin")
    cl = Cluster(args, root, args.pport, args.sport, args.bport, args.hport)
    sa = sb = pc = None
    b_log = os.path.join(root, "b.log")
    try:
        cl.init_primary()
        with cl.pconn("postgres") as admin:
            admin.execute("CREATE DATABASE app")
        pc = cl.pconn()
        pc.execute("CREATE ROLE qs_duck")
        pc.execute("CREATE EXTENSION pg_duckdb")
        create_shape(args, pc, "third")
        pc.execute("GRANT qs_duck TO quicksilver_mirror_reader")
        make_tables(pc, args.rows)
        install_duckdb(pc)
        cl.make_standby("a", args.sport, "skew_a", bindir=old_bin)
        cl.switch = Switch(os.path.join(root, f".s.PGSQL.{cl.socket_port}"), args.sport)
        cl.start_sidecar()
        sa = cl.conn(args.sport)
        c.ok(wait_mirrored(sa), f"{label}: both tables are mirrored and fresh on standby A (old library, 0.1)")
        # the upgrade, on the primary, while standby A runs the old library
        pc.execute("SET lock_timeout = '5s'")
        pc.execute("ALTER EXTENSION pg_quicksilver UPDATE")
        c.ok(wait_replayed(pc, sa), f"{label}: standby A (old library) replayed the 0.2 SQL")
        for name, sql in ROUTE_STATEMENTS:
            for table in (PENDING, QUIET):
                try:
                    heap, _ = answer(sa, sql % table, "heap")
                    routed, side = answer(sa, sql % table, "auto")
                    c.eq(routed, heap, f"{label}: {name} on {table} equals the heap's (side: {side})")
                except psycopg.Error as e:
                    c.ok(False, f"{label}: {name} on {table} raised: {str(e).splitlines()[0]}")
        try:
            problems = [p for (p,) in sa.execute("SELECT * FROM quicksilver.allowlist_problems()").fetchall()]
            print(f"    info: allowlist_problems() on the old library: {problems[:3]}")
        except psycopg.Error as e:
            print(f"    info: allowlist_problems() on the old library raises: {str(e).splitlines()[0]}")

        # pending on standby B (old library, 0.2 SQL), as in case 1
        cl.make_standby("b", args.bport, "skew_b", bindir=old_bin)
        sb = cl.conn(args.bport)
        sb.execute("SELECT pg_wal_replay_pause()")
        pc.execute(f"INSERT INTO public.{PENDING} SELECT 1000000 + g, 1, 1.0, 'p' FROM generate_series(1, 200) g")
        c.ok(wait_published(pc, sa), f"{label}: the sidecar published the new rows (from standby A)")
        calls0 = fn_calls(sb, REPORT_FN)
        errs0 = log_errors(b_log, "report_starting")
        cl.switch.switch(args.bport)
        time.sleep(4)
        calls = fn_calls(sb, REPORT_FN) - calls0
        errs = log_errors(b_log, "report_starting") - errs0
        print(f"    info: while {PENDING} is pending on standby B (old library, 0.2 SQL): {calls} report calls, "
              f"{errs} report_starting ERRORs")
        for name, sql in ROUTE_STATEMENTS[:2]:
            heap, _ = answer(sb, sql % QUIET, "heap")
            routed, side = answer(sb, sql % QUIET, "auto")
            c.eq(routed, heap, f"{label}: {name} on {QUIET} while pending equals the heap's (side: {side})")
        sb.execute("SELECT pg_wal_replay_resume()")
    finally:
        for conn in (sb, sa, pc):
            if conn is not None:
                conn.close()
        cl.stop_all()


def case5(args, c, root):
    """The way back from 0.2. There is no downgrade script. This runs the only path there is,
    DROP EXTENSION and CREATE EXTENSION VERSION '0.1' with the 0.1 script, on the primary restarted
    with the ebc7ce5 library, and records what is gone afterwards."""
    label = "case5"
    print(f"== {label}")
    old_bin = os.path.join(args.old_prefix, "usr", "lib", "postgresql", "17", "bin")
    old_share = os.path.join(args.old_prefix, "usr", "share", "postgresql", "17", "extension")
    cl = Cluster(args, root, args.pport, args.sport, args.bport, args.hport)
    try:
        cl, pc = build(args, root, None)
        sa = cl.conn(args.sport)
        try:
            c.ok(wait_mirrored(sa), f"{label}: both tables are mirrored before the downgrade")
            pc.execute("INSERT INTO quicksilver.allowlist (kind, ident, options, verified_by) "
                       "VALUES ('aggregate', 'sum(smallint)', '{}', 'operator: mine')")
            pc.execute("DELETE FROM quicksilver.allowlist WHERE kind = 'feature' AND ident = 'limit'")
            pc.execute("INSERT INTO quicksilver.join_domains (heap, column_name, domain, companion) "
                       "VALUES ('public.%s'::regclass, 'id', 'opdom', 'opcomp')" % PENDING)
            state_before = {
                "allowlist rows": scalar(pc, "SELECT count(*) FROM quicksilver.allowlist"),
                "operator rows": scalar(pc, "SELECT count(*) FROM quicksilver.allowlist WHERE verified_by = 'operator: mine'"),
                "registry rows (mirrors)": scalar(pc, "SELECT count(*) FROM quicksilver.mirrors"),
                "join domain rows": scalar(pc, "SELECT count(*) FROM quicksilver.join_domains"),
                "sidecar claims": scalar(pc, "SELECT count(*) FROM quicksilver.sidecar_claims"),
            }
        finally:
            sa.close()
        cl.stop_sidecar()
        cl.switch.close()
        cl.switch = None
        # standby A and the primary go down; the primary comes back on the ebc7ce5 library
        cl.stop_all()
        cl.bindirs[cl.primary] = old_bin
        cl.servers = [cl.primary]
        run_pg([cl.pg("pg_ctl", old_bin), "-D", cl.primary, "-l", os.path.join(root, "primary-old.log"), "-w",
                "start"], cl.env(old_bin))
        pc = cl.pconn()
        print(f"    info: state before the downgrade: {state_before}")
        pc.execute("DROP EXTENSION pg_quicksilver")
        c.ok(scalar(pc, "SELECT NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_quicksilver')"),
             f"{label}: DROP EXTENSION removed the extension")
        left = [r[0] for r in pc.execute("""SELECT c.relname || ' ' || c.relkind::text FROM pg_class c
                                            WHERE c.relnamespace = 'quicksilver'::regnamespace ORDER BY 1""").fetchall()]
        print(f"    info: after DROP EXTENSION, not dropped, in schema quicksilver (sidecar-made): {left}")
        shutil.copyfile(HISTORY["third"], os.path.join(old_share, "pg_quicksilver--0.1.sql"))
        try:
            pc.execute("CREATE EXTENSION pg_quicksilver VERSION '0.1'")
        finally:
            os.remove(os.path.join(old_share, "pg_quicksilver--0.1.sql"))
        c.eq(scalar(pc, "SELECT extversion FROM pg_extension WHERE extname = 'pg_quicksilver'"), "0.1",
             f"{label}: CREATE EXTENSION VERSION '0.1' works with the ebc7ce5 library")
        c.eq(scalar(pc, "SELECT count(*) FROM quicksilver.allowlist"), 825,
             f"{label}: the 0.1 seed is back (825 rows; the operator's row and the deletion are gone)")
        c.eq(scalar(pc, "SELECT count(*) FROM quicksilver.allowlist WHERE verified_by = 'operator: mine'"), 0,
             f"{label}: the operator's allowlist row is gone")
        c.eq(scalar(pc, "SELECT count(*) FROM quicksilver.mirrors"), 0, f"{label}: the registry is empty")
        c.eq(scalar(pc, "SELECT count(*) FROM quicksilver.join_domains"), 0, f"{label}: the join domains are empty")
        c.eq(scalar(pc, "SELECT to_regclass('quicksilver.sidecar_claims') IS NOT NULL"), True,
             f"{label}: the 0.1 shape (third) has sidecar_claims")
        print(f"    info: after the downgrade: the state before (above) is gone; the lake files under the "
              f"mirror directory are not touched by DROP EXTENSION")
        pc.close()
    finally:
        cl.stop_all()


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bin", default="/usr/lib/postgresql/17/bin", help="PostgreSQL 17 binaries (initdb, pg_ctl)")
    ap.add_argument("--sharedir", required=True, help="the server's share/extension directory")
    ap.add_argument("--sidecar", required=True, help="the qs-mirror binary")
    ap.add_argument("--duckdb-ext", default="", help="a directory of the DuckDB extensions (ducklake, sqlite_scanner)")
    ap.add_argument("--root", default="/var/lib/postgresql/skew", help="working directory (created; removed at the end)")
    ap.add_argument("--pport", type=int, default=8620)
    ap.add_argument("--sport", type=int, default=8621)
    ap.add_argument("--bport", type=int, default=8622)
    ap.add_argument("--hport", type=int, default=8623)
    ap.add_argument("--rport", type=int, default=8625, help="case 3: the restored cluster's primary")
    ap.add_argument("--rows", type=int, default=1000)
    ap.add_argument("--shapes", default="first,second,third")
    ap.add_argument("--cases", default="1,3", help="comma-separated: 1,2,3,4,5 (2 runs with 1; 4 and 5 need --old-prefix)")
    ap.add_argument("--old-prefix", default="", help="cases 4 and 5: a prefix (usr/lib/postgresql/17/...) with the "
                    "ebc7ce5 library and the 0.2 SQL in its share directory")
    ap.add_argument("--keep", action="store_true", help="keep the working directory")
    args = ap.parse_args()

    c = Checks()
    c.ok(os.path.exists(INSTALL), "the 0.2 install script is in the repository")
    c.ok(os.path.exists(UPGRADE), "the 0.1 to 0.2 upgrade script is in the repository")
    root = os.path.join(args.root, f"run{os.getpid()}")
    os.makedirs(root, exist_ok=True)
    chown(args.root)
    chown(root)
    cases = set(args.cases.split(","))
    if cases & {"4", "5"} and not args.old_prefix:
        ap.error("cases 4 and 5 need --old-prefix (a prefix with the ebc7ce5 library; see the docstring)")
    try:
        if cases & {"1", "2"}:
            for shape in args.shapes.split(","):
                sub = os.path.join(root, f"c1-{shape}")
                os.makedirs(sub)
                chown(sub)
                case1(args, c, shape, sub)
        if "3" in cases:
            sub = os.path.join(root, "c3")
            os.makedirs(sub)
            chown(sub)
            case3(args, c, sub)
        if "4" in cases:
            sub = os.path.join(root, "c4")
            os.makedirs(sub)
            chown(sub)
            case4(args, c, sub)
        if "5" in cases:
            sub = os.path.join(root, "c5")
            os.makedirs(sub)
            chown(sub)
            case5(args, c, sub)
    finally:
        if not args.keep:
            shutil.rmtree(root, ignore_errors=True)
    print(f"{c.count} checks, {len(c.failures)} failed")
    for f in c.failures:
        print(f"  failed: {f}")
    return 1 if c.failures else 0


if __name__ == "__main__":
    sys.exit(main())
