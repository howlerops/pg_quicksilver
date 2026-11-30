#!/usr/bin/env python3
"""Plans for the 5 worst F/M queries (both correct), run once after the timing passes.

For each query q:
  (a) plans/F_qNN_explain_analyze.txt   EXPLAIN (ANALYZE) on the standby, route = mirror
  (b) plans/F_qNN_duckdb_sql.txt         the DuckDB statement(s) pg_duckdb sent, from duckdb_logs
                                          (enable_logging in the same backend session, rows after
                                          the pre-run count)
  (c) plans/M_qNN_mason_explain_analyze.txt  Mason EXPLAIN ANALYZE (its rewritten SQL and per-operator times)
Connections: standby :8341 (user postgres, socket /tmp) and Mason :8350 (URL file, never printed).
"""
import json
import os
import sys
import time

import psycopg

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import run_tpch as R  # noqa: E402

PLANS = R.PLANS


def worst5():
    p1 = {}
    for line in open(R.RESULTS, encoding="utf-8"):
        try:
            r = json.loads(line)
        except Exception:
            continue
        if r["pass"] == 1:
            p1[(r["q"], r["cfg"])] = r
    rows = []
    for q in ["q%02d" % i for i in range(1, 23)]:
        f, m = p1.get((q, "F")), p1.get((q, "M"))
        if not (f and m and f.get("status") == "ok" and m.get("status") == "ok"):
            continue
        if f["rows_hash"] != m["rows_hash"] or f["cols_hash"] != m["cols_hash"]:
            continue
        rows.append((f["median_ms"] / max(m["median_ms"], 1e-3), q))
    rows.sort(reverse=True)
    return [q for _, q in rows[:5]], rows[:5]


def explain_analyze(conn, sql):
    res = R.run_sql(conn, "EXPLAIN (ANALYZE, VERBOSE, COSTS, TIMING) " + sql.rstrip().rstrip(";"))
    if not res["ok"]:
        return "ERROR %s: %s" % (res.get("sqlstate"), res.get("message"))
    return "\n".join((row[0] or b"").decode("utf-8", "replace") for row in res["rows"]) + "\n"


def duckdb_sql(conn, sql):
    def n_logs():
        return conn.execute("SELECT count(*) FROM duckdb.query($x$ SELECT 1 AS one FROM duckdb_logs WHERE type='QueryLog' $x$) r").fetchone()[0]

    def msgs():
        rows = conn.execute("SELECT r['message'] FROM duckdb.query($x$ SELECT message FROM duckdb_logs WHERE type='QueryLog' ORDER BY timestamp $x$) r").fetchall()
        return [r[0] for r in rows]

    conn.execute("SELECT duckdb.raw_query($x$ SET enable_logging = true $x$)")
    conn.execute("SELECT duckdb.raw_query($x$ SET logging_level = 'DEBUG' $x$)")
    before = n_logs()
    conn.execute("SELECT quicksilver.forget_last()")
    R.run_sql(conn, sql)
    d = R.decision(conn)
    new = msgs()[before:]
    return d, new


def main():
    qs, pairs = worst5()
    os.makedirs(PLANS, exist_ok=True)
    sqls = {q: open(os.path.join(R.QDIR, q + ".sql"), encoding="utf-8").read().strip() for q in qs}
    print("worst F/M (both correct):", pairs, flush=True)

    # (a) and (b): standby, route = mirror
    fconn = R.connect("F")
    for q in qs:
        t0 = time.time()
        txt = explain_analyze(fconn, sqls[q])
        open(os.path.join(PLANS, "F_%s_explain_analyze.txt" % q), "w", encoding="utf-8").write(txt)
        print(q, "F explain analyze %.1fs" % (time.time() - t0), flush=True)
        if fconn.closed:
            fconn = R.connect("F")
    # DuckDB SQL: per query, in the same session (logging on)
    for q in qs:
        try:
            d, new = duckdb_sql(fconn, sqls[q])
        except Exception as e:  # keep going; record the failure
            d, new = None, ["capture error: %s" % str(e)[:300]]
            fconn.close()
            fconn = R.connect("F")
        with open(os.path.join(PLANS, "F_%s_duckdb_sql.txt" % q), "w", encoding="utf-8") as f:
            f.write("routing decision: %s\n\n" % (d,))
            for m in new:
                f.write(m + "\n\n")
        print(q, "duckdb log rows captured:", len(new), flush=True)
    fconn.close()

    # (c) Mason EXPLAIN ANALYZE
    mconn = R.connect("M")
    for q in qs:
        txt = explain_analyze(mconn, sqls[q])
        open(os.path.join(PLANS, "M_%s_mason_explain_analyze.txt" % q), "w", encoding="utf-8").write(txt)
        print(q, "Mason explain analyze, %d chars" % len(txt), flush=True)
        if mconn.closed:
            mconn = R.connect("M")
    mconn.close()
    print("PLANS DONE", flush=True)


if __name__ == "__main__":
    main()
