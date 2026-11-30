#!/usr/bin/env python3
"""c2 timing run: every corpus SELECT on four configurations, strictly serial.

  H  standby :8321, quicksilver.route = heap
  A  standby :8321, quicksilver.route = auto
  F  standby :8321, quicksilver.route = mirror
  M  Mason   :8330 (password read from the mode-600 URL file; never printed)

Per statement and configuration: one untimed warm-up, then 3 timed runs
(execute + fetch all rows, text format, as equality.py does). Statement
timeout 60 s. A and F also record quicksilver.last_decision() after each run.
Results are appended to results.jsonl (one line per statement per config);
lines already present are skipped, so the run can be restarted.

usage: run_timing.py [H A F M ...]     (default: all four, in that order)
"""
import hashlib
import json
import os
import statistics
import sys
import time
import urllib.parse as up

C2 = "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/c2"
sys.path.insert(0, C2)
import psycopg  # noqa: E402
from equality_c2 import load, ordered  # noqa: E402

REPO_V = "/home/user/pg_quicksilver/ext/pg_quicksilver/validate"
REPO_B = "/home/user/pg_quicksilver/bench/exactness/corpus"
MASON_URL_FILE = ("/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff"
                  "/scratchpad/prof/corp/mason_url.txt")
RESULTS = os.environ.get("RESULTS", os.path.join(C2, "results.jsonl"))
LIMIT = int(os.environ.get("LIMIT", "0"))
STMT_TIMEOUT = "60s"
TIMED_RUNS = 3
ROUTE = {"H": "heap", "A": "auto", "F": "mirror"}


def corpus():
    items = []
    for f in sorted(os.listdir(REPO_B)):
        if f.endswith(".sql"):
            items += [("exactness/" + f, i, s) for i, s in load(os.path.join(REPO_B, f))]
    for f in ["corpus_own.sql", "corpus_seed.sql", "corpus_tz.sql", "corpus_join.sql"]:
        items += [(f, i, s) for i, s in load(os.path.join(REPO_V, f))]
    seen, out = {}, []
    for src, sid, sql in items:
        key = "%s|%s" % (src, sid)
        seen[key] = seen.get(key, 0) + 1
        if seen[key] > 1:
            key += "#%d" % seen[key]
        out.append((key, src, sid, sql))
    return out


def mason_dsn():
    s = open(MASON_URL_FILE, encoding="utf-8").read().strip()
    p = up.urlparse(s)
    return dict(host=p.hostname, port=p.port, dbname=p.path.lstrip("/"),
                user=up.unquote(p.username), password=up.unquote(p.password))


def connect(cfg):
    if cfg == "M":
        kw = mason_dsn()
    else:
        kw = dict(host="/tmp", port=8321, dbname="app", user="postgres")
    c = psycopg.connect(autocommit=True, connect_timeout=10, **kw)
    c.execute("SET search_path = ex, public")
    c.execute("SET TimeZone = 'UTC'")
    c.execute("SET statement_timeout = '%s'" % STMT_TIMEOUT)
    if cfg in ROUTE:
        c.execute("SET quicksilver.route = '%s'" % ROUTE[cfg])
    return c


def run_once(conn, sql):
    """Execute and fetch all rows (text format, raw bytes). Time covers execute + fetch."""
    t0 = time.perf_counter()
    try:
        cur = conn.execute(sql.encode())
        r = cur.pgresult
        nf = r.nfields
        desc = [(r.fname(i).decode(), r.ftype(i), r.fmod(i)) for i in range(nf)]
        rows = [tuple(r.get_value(j, i) for i in range(nf)) for j in range(r.ntuples)]
        return {"ms": (time.perf_counter() - t0) * 1000, "ok": True, "desc": desc, "rows": rows}
    except psycopg.Error as e:
        return {"ms": (time.perf_counter() - t0) * 1000, "ok": False,
                "sqlstate": e.sqlstate,
                "message": (e.diag.message_primary or str(e))[:200],
                "conn_lost": bool(conn.closed) or isinstance(e, psycopg.OperationalError)}


def decision(conn):
    try:
        row = conn.execute("SELECT side, reason, detail FROM quicksilver.last_decision()").fetchone()
        return list(row) if row else None
    except psycopg.Error as e:
        return ["ERR", str(e)[:120], ""]


def digest(obj):
    return hashlib.sha256(repr(obj).encode()).hexdigest()[:16]


def normalised_hash(run, is_ordered):
    rows = run["rows"]
    if not is_ordered:
        key = lambda row: tuple((x is None, x or b"") for x in row)  # noqa: E731
        rows = sorted(rows, key=key)
    return digest(rows), digest(run["desc"]), len(run["rows"])


def measure(conn, cfg, sql, is_ordered):
    routed = cfg in ("A", "F")

    def one():
        if routed:
            conn.execute("SELECT quicksilver.forget_last()")
        r = run_once(conn, sql)
        d = decision(conn) if routed else None
        return r, d

    rec = {"status": None, "ms_runs": [], "decisions": []}
    warm, wd = one()                       # untimed warm-up (also gives the answer)
    rec["warm_ms"] = warm["ms"]
    if wd is not None:
        rec["decisions"].append(wd)
    if not warm["ok"]:
        if warm.get("sqlstate") == "57014":
            rec["status"] = "timeout"
        else:
            rec["status"] = "error"
        rec.update(sqlstate=warm.get("sqlstate"), message=warm.get("message"),
                   conn_lost=warm.get("conn_lost", False))
        return rec
    rows_hash, desc_hash, nrows = normalised_hash(warm, is_ordered)
    hashes = {rows_hash}
    rec.update(rows=nrows, rows_hash=rows_hash, desc_hash=desc_hash)
    for _ in range(TIMED_RUNS):
        r, d = one()
        if d is not None and d not in rec["decisions"]:
            rec["decisions"].append(d)
        if not r["ok"]:
            rec["status"] = "timeout" if r.get("sqlstate") == "57014" else "error"
            rec.update(sqlstate=r.get("sqlstate"), message=r.get("message") + " [timed run]",
                       conn_lost=r.get("conn_lost", False))
            return rec
        rec["ms_runs"].append(r["ms"])
        h, dh, n = normalised_hash(r, is_ordered)
        hashes.add(h)
        if n != nrows:
            rec.setdefault("row_count_changed", True)
    rec["status"] = "ok"
    rec["stable"] = len(hashes) == 1
    rec["min_ms"] = min(rec["ms_runs"])
    rec["median_ms"] = statistics.median(rec["ms_runs"])
    return rec


def main():
    cfgs = sys.argv[1:] or ["H", "A", "F", "M"]
    corp = corpus()
    if LIMIT:
        corp = corp[:LIMIT]
    done = set()
    if os.path.exists(RESULTS):
        with open(RESULTS, encoding="utf-8") as f:
            for line in f:
                try:
                    r = json.loads(line)
                    done.add((r["k"], r["cfg"]))
                except Exception:
                    pass          # a torn last line from a crash: ignored, the statement is redone
    print("corpus statements: %d; already in %s: %d" % (len(corp), RESULTS, len(done)), flush=True)
    out = open(RESULTS, "a", encoding="utf-8")
    t_start = time.time()
    for cfg in ["H", "A", "F", "M"]:
        if cfg not in cfgs:
            continue
        conn = connect(cfg)
        t_cfg = time.time()
        print("== config %s start %s" % (cfg, time.strftime("%H:%M:%S")), flush=True)
        for n, (k, src, sid, sql) in enumerate(corp, 1):
            if (k, cfg) in done:
                continue
            if conn.closed:
                conn = connect(cfg)
            is_ord = ordered(sql)
            rec = measure(conn, cfg, sql, is_ord)
            rec.update(k=k, cfg=cfg, src=src, id=sid, ordered=is_ord, sql=sql)
            out.write(json.dumps(rec, ensure_ascii=False) + "\n")
            out.flush()
            if rec.get("conn_lost") or conn.closed:
                conn.close()
                conn = connect(cfg)
            if n % 100 == 0:
                print("  %s %d/%d  %.0fs" % (cfg, n, len(corp), time.time() - t_cfg), flush=True)
        try:
            conn.close()
        except Exception:
            pass
        print("== config %s done in %.0fs" % (cfg, time.time() - t_cfg), flush=True)
    out.close()
    print("ALL DONE in %.0fs" % (time.time() - t_start), flush=True)


if __name__ == "__main__":
    main()
