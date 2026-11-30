#!/usr/bin/env python3
"""p5 head-to-head: heap (standby, route heap), Quicksilver routed (standby, route auto), Mason (wire).

Modes:
  ref                 run every query once on the standby with route heap; save ref5.json; EXPLAIN auto routing
  pass --order fwd    time heap, qs, mason (engine by engine); 2 warm-ups + 9 timed per query per engine
  pass --order rev    same, engines in reverse order (mason, qs, heap)
  conc                10 concurrent clients on qs and mason for count_by_status and revenue_by_month_join, 3 rounds

Every timed answer (and warm-up answer) is compared with the heap reference. Normalisation is bench.py's norm()/canon().
Q_JOIN has no ORDER BY in the spec, so its comparison is on the sorted rows (same content, order-insensitive).
"""
import argparse, datetime, decimal, json, os, statistics, sys, threading, time, uuid
import psycopg

P5 = "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p5"
STANDBY = "host=/tmp port=8301 dbname=app user=postgres options='-c timezone=UTC'"
MASON_URL = open(f"{P5}/mason_url.txt").read().strip()
LOOKUP_ID = "00000055-f67c-4720-ae14-4da1efff2287"  # first id in the heap (SELECT id FROM public.orders ORDER BY id LIMIT 1)

QUERIES = [
    ("count_by_status", "SELECT status, count(*) FROM orders GROUP BY status ORDER BY status"),
    ("revenue_by_month_join",
     "SELECT date_trunc('month', o.created_at) AS month, date_trunc('year', c.created_at) AS signup_year, "
     "sum(o.amount) AS revenue FROM orders o JOIN customers c ON c.id = o.customer_id GROUP BY 1, 2 ORDER BY 1, 2"),
    ("pk_lookup", f"SELECT * FROM orders WHERE id = '{LOOKUP_ID}'"),
    ("count_star", "SELECT count(*) FROM orders"),
    ("sum_amount", "SELECT sum(amount) FROM orders"),
    ("month_filter_agg",
     "SELECT count(*), sum(amount) FROM orders WHERE created_at >= timestamptz '2025-06-01 00:00:00+00' "
     "AND created_at < timestamptz '2025-07-01 00:00:00+00'"),
    ("q_join_month",
     "SELECT date_trunc('month', o.created_at) AS month, sum(o.amount) AS revenue, count(*) AS orders "
     "FROM public.orders o JOIN public.customers c ON c.id = o.customer_id GROUP BY 1"),
]
UNORDERED = {"q_join_month"}
CONC_QUERIES = ["count_by_status", "revenue_by_month_join"]
ENGINES = ["heap", "qs", "mason"]


def norm(v):
    if isinstance(v, decimal.Decimal):
        return format(v.normalize(), "f") if v == v.to_integral() else format(v, "f").rstrip("0")
    if isinstance(v, datetime.datetime):
        if v.tzinfo is not None:
            v = v.astimezone(datetime.timezone.utc).replace(tzinfo=None)
        return v.isoformat(sep=" ")
    if isinstance(v, uuid.UUID):
        return str(v)
    if isinstance(v, (dict, list)):
        return json.dumps(v, sort_keys=True, separators=(",", ":"))
    if isinstance(v, str) and v[:1] in "{[":
        try:
            return json.dumps(json.loads(v), sort_keys=True, separators=(",", ":"))
        except Exception:
            return v
    if isinstance(v, float):
        return repr(v)
    return v


def canon(rows, name):
    out = [[norm(v) for v in r] for r in rows]
    if name in UNORDERED:
        out = sorted(out, key=lambda r: json.dumps(r, sort_keys=True, default=str))
    return out


def connect(engine):
    if engine == "mason":
        c = psycopg.connect(MASON_URL, autocommit=True)
    else:
        c = psycopg.connect(STANDBY, autocommit=True)
        c.execute("SET quicksilver.route = '%s'" % ("heap" if engine == "heap" else "auto"))
    c.execute("SET TimeZone = 'UTC'")
    return c


def rows_of(c, sql):
    return c.execute(sql).fetchall()


def explain_lines(c, sql):
    return [r[0] for r in c.execute("EXPLAIN " + sql).fetchall()]


def mirror_info(lines):
    text = "\n".join(lines)
    return {
        "answered_by_mirror": "Quicksilver: mirror" in text,
        "join_rewritten_to_companions": "rewritten to companions" in text,
        "markers": [l.strip() for l in lines if "Quicksilver" in l or "Join keys" in l][:4],
    }


def cmp_ok(name, rows, ref):
    got = canon(rows, name)
    want = ref[name]["canon"]
    return got == want


def cmd_ref(_a):
    c = connect("heap")
    ref, explain = {}, {}
    for name, sql in QUERIES:
        t0 = time.perf_counter()
        rows = rows_of(c, sql)
        dt = (time.perf_counter() - t0) * 1000
        cn = canon(rows, name)
        ref[name] = {"sql": sql, "canon": cn, "n_rows": len(cn), "head": cn[:3], "heap_one_run_ms": dt}
        print("ref", name, "rows", len(cn), "ms", round(dt, 1), flush=True)
    qc = connect("qs")
    for name, sql in QUERIES:
        lines = explain_lines(qc, sql)
        explain[name] = {"auto": mirror_info(lines), "plan_head": lines[:6]}
        print("explain auto", name, explain[name]["auto"]["answered_by_mirror"], explain[name]["auto"]["join_rewritten_to_companions"], flush=True)
    hc = connect("heap")
    for name, sql in QUERIES:
        explain[name]["heap"] = mirror_info(explain_lines(hc, sql))
    json.dump(ref, open(f"{P5}/ref5.json", "w"), indent=1, default=str)
    json.dump(explain, open(f"{P5}/explain5.json", "w"), indent=1)


def time_engine(engine, ref):
    out = {}
    c = connect(engine)
    for name, sql in QUERIES:
        times, ok, bad = [], True, None
        for _ in range(2):  # warm-ups: discarded for timing, still answer-checked
            rows = rows_of(c, sql)
            if not cmp_ok(name, rows, ref):
                ok, bad = False, "warm-up answer differs"
        for _ in range(9):
            t0 = time.perf_counter()
            rows = rows_of(c, sql)
            times.append((time.perf_counter() - t0) * 1000)
            if not cmp_ok(name, rows, ref):
                ok, bad = False, "timed answer differs"
        out[name] = {"ms": times, "min_ms": min(times), "median_ms": statistics.median(times), "ok": ok,
                     "problem": bad, "rows": len(rows)}
        print(engine, name, "min", round(min(times), 1), "median", round(statistics.median(times), 1), "ok", ok, flush=True)
    c.close()
    return out


def cmd_pass(a):
    ref = json.load(open(f"{P5}/ref5.json"))
    order = ENGINES if a.order == "fwd" else list(reversed(ENGINES))
    res = {"order": order, "started": datetime.datetime.utcnow().isoformat()}
    for e in order:
        res[e] = time_engine(e, ref)
    res["finished"] = datetime.datetime.utcnow().isoformat()
    json.dump(res, open(f"{P5}/pass_{a.order}.json", "w"), indent=1, default=str)


def conc_round(engine, name, sql, ref, clients):
    conns = [connect(engine) for _ in range(clients)]
    for c in conns:
        rows_of(c, "SELECT 1")
    barrier = threading.Barrier(clients + 1)
    res, per = [None] * clients, [None] * clients

    def work(i):
        barrier.wait()
        t = time.perf_counter()
        try:
            res[i] = rows_of(conns[i], sql)
        except Exception as e:
            res[i] = e
        per[i] = (time.perf_counter() - t) * 1000

    th = [threading.Thread(target=work, args=(i,)) for i in range(clients)]
    for t in th:
        t.start()
    barrier.wait()
    t0 = time.perf_counter()
    for t in th:
        t.join()
    wall = (time.perf_counter() - t0) * 1000
    ok, err = True, None
    for x in res:
        if isinstance(x, Exception):
            ok, err = False, f"{type(x).__name__}: {x}"
        elif not cmp_ok(name, x, ref):
            ok, err = False, "answer differs"
    for c in conns:
        try:
            c.close()
        except Exception:
            pass
    return {"all_done_ms": wall, "client_mean_ms": statistics.mean(per), "ok": ok, "error": err}


def cmd_conc(a):
    ref = json.load(open(f"{P5}/ref5.json"))
    out = {}
    for engine in ["qs", "mason"]:
        out[engine] = {}
        for name, sql in QUERIES:
            if name not in CONC_QUERIES:
                continue
            rounds = [conc_round(engine, name, sql, ref, 10) for _ in range(3)]
            med = statistics.median(r["all_done_ms"] for r in rounds)
            out[engine][name] = {"rounds": rounds, "median_all_done_ms": med,
                                 "ok": all(r["ok"] for r in rounds)}
            print("conc", engine, name, "median_all_done_ms", round(med, 1), "ok", out[engine][name]["ok"], flush=True)
    json.dump(out, open(f"{P5}/conc5.json", "w"), indent=1, default=str)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["ref", "pass", "conc"])
    ap.add_argument("--order", default="fwd", choices=["fwd", "rev"])
    a = ap.parse_args()
    {"ref": cmd_ref, "pass": cmd_pass, "conc": cmd_conc}[a.mode](a)
