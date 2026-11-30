#!/usr/bin/env python3
"""TPC-H SF1 timing: 22 queries on four configurations, strictly serial.

  H  standby :8341, quicksilver.route = heap
  A  standby :8341, quicksilver.route = auto
  F  standby :8341, quicksilver.route = mirror (forced)
  M  Mason   :8350 (password read from the mode-600 URL file; never printed)

Pass 1, order H, A, F, M:
  per query: 1 untimed warm-up, then 5 timed runs (execute + fetch all rows, raw text).
  H on q17 and q20: one timed run, no warm-up.
  A and F: quicksilver.forget_last() before every run, last_decision() after every run.
  F: EXPLAIN (no ANALYZE) of every query saved to plans/F_qNN_explain.txt after its timing block.
Pass 2, order M, F, A, H: 5 timed runs per query, no warm-up; H skips q17 and q20.

Statement timeout 300 s (SET statement_timeout where the server accepts it; a client-side
conn.cancel() guard at 315 s on every configuration). A timeout or error is recorded and the
remaining runs of that query on that configuration are skipped.

Records: results.jsonl, one line per (pass, query, configuration); existing lines are skipped
on restart. Normalised answers of the first successful run of each pass-1 record are saved to
answers/pass1_qNN_CFG.json.

usage: run_tpch.py
"""
import decimal
import hashlib
import json
import os
import re
import statistics
import sys
import threading
import time
import urllib.parse as up

import psycopg

TP = "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/tpch"
QDIR = os.path.join(TP, "queries")
RESULTS = os.path.join(TP, "results.jsonl")
ANS = os.path.join(TP, "answers")
PLANS = os.path.join(TP, "plans")
MASON_URL_FILE = "/var/lib/postgresql/tpch/mason_url.txt"

STMT_TIMEOUT_S = 300
GUARD_S = 315
TIMED_RUNS = 5
ROUTE = {"H": "heap", "A": "auto", "F": "mirror"}
NUMERIC_OIDS = {700, 701, 1700}          # float4, float8, numeric
HEAP_SLOW = {"q17", "q20"}
PASS1 = ["H", "A", "F", "M"]
PASS2 = ["M", "F", "A", "H"]
CTX = decimal.Context(prec=80)
Q2 = decimal.Decimal("0.01")


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def mason_dsn():
    s = open(MASON_URL_FILE, encoding="utf-8").read().strip()   # never printed
    p = up.urlparse(s)
    return dict(host=p.hostname, port=p.port, dbname=p.path.lstrip("/") or "mason",
                user=up.unquote(p.username), password=up.unquote(p.password))


def connect(cfg):
    if cfg == "M":
        c = psycopg.connect(autocommit=True, connect_timeout=10, **mason_dsn())
    else:
        c = psycopg.connect(host="/tmp", port=8341, dbname="app", user="postgres",
                            autocommit=True, connect_timeout=10)
    for stmt in ["SET TimeZone = 'UTC'", "SET statement_timeout = '%ds'" % STMT_TIMEOUT_S]:
        try:
            c.execute(stmt)
        except psycopg.Error as e:
            log("note: '%s' not accepted on %s (%s); client-side guard only"
                % (stmt, cfg, str(e)[:100]))
    if cfg in ROUTE:
        c.execute("SET quicksilver.route = '%s'" % ROUTE[cfg])
    return c


def run_sql(conn, sql):
    """Execute and fetch all rows as raw text. The timer covers execute + fetch."""
    guard = threading.Timer(GUARD_S, conn.cancel)
    guard.daemon = True
    guard.start()
    t0 = time.perf_counter()
    try:
        cur = conn.execute(sql.encode("utf-8"))
        r = cur.pgresult
        nf = r.nfields
        cols = [r.fname(i).decode("utf-8", "replace") for i in range(nf)]
        oids = [r.ftype(i) for i in range(nf)]
        rows = [[r.get_value(j, i) for i in range(nf)] for j in range(r.ntuples)]
        return {"ok": True, "ms": (time.perf_counter() - t0) * 1000,
                "cols": cols, "oids": oids, "rows": rows}
    except psycopg.Error as e:
        return {"ok": False, "ms": (time.perf_counter() - t0) * 1000,
                "sqlstate": e.sqlstate,
                "message": (e.diag.message_primary or str(e))[:300],
                "broken": bool(conn.closed) or isinstance(e, psycopg.OperationalError)}
    finally:
        guard.cancel()


def decision(conn):
    try:
        row = conn.execute("SELECT side, reason, detail FROM quicksilver.last_decision()").fetchone()
        return list(row) if row else None
    except psycopg.Error as e:
        return ["ERR", str(e)[:120], ""]


def digest(obj):
    return hashlib.sha256(json.dumps(obj, ensure_ascii=False).encode("utf-8")).hexdigest()[:16]


def has_top_order_by(sql):
    s = re.sub(r"--[^\n]*", " ", sql)
    s = re.sub(r"'(?:[^']|'')*'", "''", s)
    toks = re.findall(r"\(|\)|[A-Za-z_]+", s)
    depth = 0
    for i, t in enumerate(toks):
        if t == "(":
            depth += 1
        elif t == ")":
            depth -= 1
        elif t.lower() == "order" and depth == 0 and i + 1 < len(toks) and toks[i + 1].lower() == "by":
            return True
    return False


def normalise(res, ordered):
    """Numeric/float cells rounded to 2 dp (ROUND_HALF_UP); text cells exact; sorted unless ordered."""
    cols = [c.lower() for c in res["cols"]]
    rows, raw = [], []
    for row in res["rows"]:
        out, rr = [], []
        for i, v in enumerate(row):
            if v is None:
                out.append(None)
                rr.append(None)
                continue
            s = v.decode("utf-8", "replace")
            rr.append(s)
            if res["oids"][i] in NUMERIC_OIDS:
                try:
                    d = decimal.Decimal(s)
                    if d.is_finite():
                        s = str(d.quantize(Q2, rounding=decimal.ROUND_HALF_UP, context=CTX))
                except decimal.InvalidOperation:
                    pass
            out.append(s)
        rows.append(out)
        raw.append(rr)
    if not ordered:
        key = lambda row: [(x is None, x or "") for x in row]  # noqa: E731
        rows.sort(key=key)
        raw.sort(key=key)
    return cols, rows, raw


def routed_run(conn, sql):
    try:
        conn.execute("SELECT quicksilver.forget_last()")
    except psycopg.Error:
        pass
    res = run_sql(conn, sql)
    return res, decision(conn)


def measure(conn, cfg, sql, ordered, warmup, timed):
    routed = cfg in ROUTE and cfg != "H"
    rec = {"ms_runs": [], "decisions": [], "stable": None}

    def one():
        if routed:
            res, d = routed_run(conn, sql)
            if d is not None and d not in rec["decisions"]:
                rec["decisions"].append(d)
        else:
            res = run_sql(conn, sql)
        return res

    def fail(res, where):
        rec["status"] = "timeout" if res.get("sqlstate") == "57014" else "error"
        rec.update(sqlstate=res.get("sqlstate"), message=res.get("message", "") + where)
        rec["broken"] = res.get("broken", False)
        return rec

    first_norm = None
    hashes = set()
    if warmup:
        w = one()
        rec["warm_ms"] = w.get("ms")
        if not w["ok"]:
            return fail(w, " [warm-up]")
        cols, rows, raw = normalise(w, ordered)
        first_norm = (cols, rows)
        hashes.add(digest(rows))
        rec.update(rows=len(rows), cols_hash=digest(cols), rows_hash=digest(rows),
                   raw_hash=digest(raw), cols=cols)
    for k in range(timed):
        r = one()
        if not r["ok"]:
            return fail(r, " [timed run %d]" % (k + 1))
        rec["ms_runs"].append(r["ms"])
        cols, rows, raw = normalise(r, ordered)
        if first_norm is None:
            first_norm = (cols, rows)
            rec.update(rows=len(rows), cols_hash=digest(cols), rows_hash=digest(rows),
                       raw_hash=digest(raw), cols=cols)
        hashes.add(digest(rows))
    rec["status"] = "ok"
    rec["stable"] = len(hashes) == 1
    rec["min_ms"] = min(rec["ms_runs"])
    rec["median_ms"] = statistics.median(rec["ms_runs"])
    rec["first_norm"] = first_norm
    return rec


def load_queries():
    qs = []
    for n in range(1, 23):
        qid = "q%02d" % n
        with open(os.path.join(QDIR, qid + ".sql"), encoding="utf-8") as f:
            sql = f.read().strip()
        qs.append((qid, sql, has_top_order_by(sql)))
    return qs


def load_done():
    """Returns (done keys, pass-1 status per (q, cfg)) from results.jsonl."""
    done, p1 = set(), {}
    if os.path.exists(RESULTS):
        with open(RESULTS, encoding="utf-8") as f:
            for line in f:
                try:
                    r = json.loads(line)
                except Exception:
                    continue
                done.add((r["pass"], r["q"], r["cfg"]))
                if r["pass"] == 1:
                    p1[(r["q"], r["cfg"])] = r.get("status")
    return done, p1


def write_rec(out, rec):
    rec_out = {k: v for k, v in rec.items() if k != "first_norm"}
    out.write(json.dumps(rec_out, ensure_ascii=False) + "\n")
    out.flush()


def save_answer(qid, cfg, rec):
    cols, rows = rec["first_norm"]
    with open(os.path.join(ANS, "pass1_%s_%s.json" % (qid, cfg)), "w", encoding="utf-8") as f:
        json.dump({"cols": cols, "rows": rows}, f, ensure_ascii=False)


def explain_f(conn, qid, sql):
    body = sql.rstrip().rstrip(";")
    res = run_sql(conn, "EXPLAIN " + body)
    path = os.path.join(PLANS, "F_%s_explain.txt" % qid)
    with open(path, "w", encoding="utf-8") as f:
        if res["ok"]:
            for row in res["rows"]:
                f.write((row[0] or b"").decode("utf-8", "replace") + "\n")
        else:
            f.write("ERROR %s: %s\n" % (res.get("sqlstate"), res.get("message")))
    return res["ok"]


def main():
    for d in (ANS, PLANS):
        os.makedirs(d, exist_ok=True)
    queries = load_queries()
    done, p1_status = load_done()
    log("queries: %d; already recorded: %d" % (len(queries), len(done)))
    out = open(RESULTS, "a", encoding="utf-8")
    t_all = time.time()

    # ------------------------------------------------------------- pass 1
    for cfg in PASS1:
        todo = [q for q in queries if (1, q[0], cfg) not in done]
        if not todo:
            log("pass 1 config %s: nothing to do" % cfg)
        conn = connect(cfg) if todo else None
        t_cfg = time.time()
        log("== pass 1 config %s start (%d queries)" % (cfg, len(todo)))
        for qid, sql, ordered in todo:
            if conn is None or conn.closed:
                conn = connect(cfg)
            heap_once = cfg == "H" and qid in HEAP_SLOW
            t0 = time.time()
            rec = measure(conn, cfg, sql, ordered, warmup=not heap_once,
                          timed=1 if heap_once else TIMED_RUNS)
            rec.update({"pass": 1, "q": qid, "cfg": cfg, "ordered": ordered,
                        "ts": time.strftime("%Y-%m-%dT%H:%M:%S")})
            if rec["status"] == "ok":
                save_answer(qid, cfg, rec)
            p1_status[(qid, cfg)] = rec["status"]
            write_rec(out, rec)
            if rec.get("broken") or conn.closed:
                try:
                    conn.close()
                except Exception:
                    pass
                conn = None
            med = rec.get("median_ms")
            log("  p1 %s %s %s  med=%s  rows=%s  wall=%.1fs"
                % (cfg, qid, rec["status"], ("%.1f" % med) if med is not None else "-",
                   rec.get("rows", "-"), time.time() - t0))
        if cfg == "F":
            # EXPLAIN (no ANALYZE) of every query, after the F timing block, not timed
            if conn is None or conn.closed:
                conn = connect("F")
            for qid, sql, _ in queries:
                ok = explain_f(conn, qid, sql)
                if not ok:
                    conn.close()
                    conn = connect("F")
            log("  F EXPLAIN files written")
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
        log("== pass 1 config %s done in %.0fs" % (cfg, time.time() - t_cfg))

    # ------------------------------------------------------------- pass 2
    for cfg in PASS2:
        t_cfg = time.time()
        conn = None
        log("== pass 2 config %s start" % cfg)
        for qid, sql, ordered in queries:
            if (2, qid, cfg) in done:
                continue
            if cfg == "H" and qid in HEAP_SLOW:
                rec = {"pass": 2, "q": qid, "cfg": cfg, "status": "skipped",
                       "message": "heap-slow query, pass 2 skipped by design"}
                write_rec(out, rec)
                continue
            prev = p1_status.get((qid, cfg))
            if prev != "ok":
                rec = {"pass": 2, "q": qid, "cfg": cfg, "status": "skipped",
                       "message": "pass 1 status %s" % prev}
                write_rec(out, rec)
                continue
            if conn is None or conn.closed:
                conn = connect(cfg)
            rec = measure(conn, cfg, sql, ordered, warmup=False, timed=TIMED_RUNS)
            rec.update({"pass": 2, "q": qid, "cfg": cfg, "ordered": ordered,
                        "ts": time.strftime("%Y-%m-%dT%H:%M:%S")})
            rec.pop("first_norm", None)
            write_rec(out, rec)
            if rec.get("broken") or conn.closed:
                try:
                    conn.close()
                except Exception:
                    pass
                conn = None
            med = rec.get("median_ms")
            log("  p2 %s %s %s  med=%s" % (cfg, qid, rec["status"],
                                           ("%.1f" % med) if med is not None else "-"))
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
        log("== pass 2 config %s done in %.0fs" % (cfg, time.time() - t_cfg))

    out.close()
    log("ALL DONE in %.0fs" % (time.time() - t_all))


if __name__ == "__main__":
    main()
