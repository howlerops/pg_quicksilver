import sys, json, time, statistics, hashlib
from decimal import Decimal
from datetime import timezone
import duckdb

CAT = "/var/lib/postgresql/prof/mirror/_ducklake/catalog.sqlite"
P3 = "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p3"
M = "lake.public.orders"
MIN15, HOUR, DAY = 900000000, 3600000000, 86400000000

B0 = f"SELECT date_trunc('month', created_at) m, sum(amount), count(*) FROM {M} GROUP BY 1"
JOIN_FROM = f"{M} o JOIN lake.public.customers c ON c.__qs_d_id = o.__qs_d_customer_id"


def c15(q=MIN15, tbl=M, alias=""):
    # two-stage C1 with bucket width q micros
    return (f"SELECT epoch_us(created_at) // {q} AS q, sum(amount) s, count(*) n FROM {tbl} GROUP BY 1")


def outer_c(inner, q, unit="month"):
    return (f"SELECT CAST(date_trunc('{unit}', make_timestamptz(q * {q})) AS TIMESTAMP) m, sum(s), sum(n) "
            f"FROM ({inner}) GROUP BY 1")


def outer_c_tz(inner, q):
    # same as outer_c but keeps the timestamptz type (for the NY / Kathmandu checks, normalized below)
    return (f"SELECT date_trunc('month', make_timestamptz(q * {q})) m, sum(s), sum(n) "
            f"FROM ({inner}) GROUP BY 1")


C1_15 = outer_c(c15(MIN15), MIN15)
C1_1H = outer_c(c15(HOUR), HOUR)
C1_1D = outer_c(c15(DAY), DAY)
C1_15_TZ = outer_c_tz(c15(MIN15), MIN15)
B0_TZ = f"SELECT date_trunc('month', created_at) m, sum(amount), count(*) FROM {M} GROUP BY 1"

C2 = (f"SELECT CAST(date_trunc('month', d) AS TIMESTAMP) m, sum(s), sum(n) FROM "
      f"(SELECT CAST(created_at AS DATE) d, sum(amount) s, count(*) n FROM {M} GROUP BY 1) GROUP BY 1")
C3 = (f"SELECT make_timestamptz(y, mo, 1, 0, 0, 0.0) m, sum(s), sum(n) FROM "
      f"(SELECT year(created_at) y, month(created_at) mo, sum(amount) s, count(*) n FROM {M} GROUP BY 1, 2) GROUP BY 1")
C3_NAIVE = C3.replace("make_timestamptz(y, mo, 1, 0, 0, 0.0)", "CAST(make_timestamptz(y, mo, 1, 0, 0, 0.0) AS TIMESTAMP)")

D1 = f"SELECT date_trunc('month', o.created_at) m, sum(o.amount), count(*) FROM {JOIN_FROM} GROUP BY 1"
D2 = outer_c(
    f"SELECT epoch_us(o.created_at) // {MIN15} AS q, sum(o.amount) s, count(*) n FROM {JOIN_FROM} GROUP BY 1",
    MIN15)

ISO = {
    "B1_max_month": f"SELECT max(date_trunc('month', created_at)) FROM {M}",
    "B2_max_month_castTS": f"SELECT max(date_trunc('month', CAST(created_at AS TIMESTAMP))) FROM {M}",
    "B3a_max_day": f"SELECT max(date_trunc('day', created_at)) FROM {M}",
    "B3b_max_hour": f"SELECT max(date_trunc('hour', created_at)) FROM {M}",
    "B4a_max_epoch_us": f"SELECT max(epoch_us(created_at)) FROM {M}",
    "B4b_max_created_at": f"SELECT max(created_at) FROM {M}",
    "B5_max_year_month_arith": f"SELECT max(year(created_at)*12 + month(created_at)) FROM {M}",
    "B6_max_time_bucket_1month": f"SELECT max(time_bucket(INTERVAL '1 month', created_at)) FROM {M}",
}

CHEAP_UTC = {
    "C1_15min_two_stage": C1_15,
    "C1_1hour_two_stage": C1_1H,
    "C1_1day_two_stage": C1_1D,
    "C2_date_two_stage": C2,
    "C3_year_month_rebuild": C3,
}


def norm(rows):
    out = []
    for m, rev, o in rows:
        if getattr(m, "tzinfo", None) is not None:
            m = m.astimezone(timezone.utc)
        out.append(f"{m:%Y-%m-%d %H:%M:%S}|{Decimal(rev):.2f}|{int(o)}")
    return sorted(out)


def digest(rows):
    lines = norm(rows)
    return {"rows": len(lines), "md5": hashlib.md5("\n".join(lines).encode()).hexdigest(), "lines": lines}


def timeit(con, sql, n=7):
    first = con.execute(sql).fetchall()  # warm-up, discarded for timing, kept for answer check
    xs = []
    for _ in range(n):
        t0 = time.perf_counter()
        con.execute(sql).fetchall()
        xs.append((time.perf_counter() - t0) * 1000)
    return {"min": min(xs), "median": statistics.median(xs), "raw": xs}, first


def run(con, results, name, sql, ref, threads, tz, note=""):
    con.execute(f"SET threads={threads}")
    con.execute(f"SET TimeZone='{tz}'")
    st, first = timeit(con, sql)
    if ref is None:
        eq = "n.a."
        ans = None
        if len(first) <= 3:
            ans = [[str(x) for x in r] for r in first]
    else:
        d = digest(first)
        eq = d["md5"] == ref["md5"] and d["rows"] == ref["rows"]
        ans = {"rows": d["rows"], "md5": d["md5"]}
    st.update({"sql": sql, "tz": tz, "threads": threads, "equal": eq, "answer": ans, "note": note})
    results[f"{name}|t={threads}|tz={tz}"] = st
    print(f"{name:28s} thr={threads} tz={tz:18s} min={st['min']:9.1f} med={st['median']:9.1f} equal={eq} {note}", flush=True)
    return st


def main():
    group = sys.argv[1]
    thr_list = [int(x) for x in sys.argv[2].split(",")] if len(sys.argv) > 2 else [4, 1]
    con = duckdb.connect()
    con.execute(f"ATTACH 'ducklake:sqlite:{CAT}' AS lake (READ_ONLY)")
    print("duckdb", duckdb.__version__, "default threads", con.execute("SELECT current_setting('threads')").fetchone()[0], flush=True)
    results = {}
    refs = {}

    for thr in thr_list:
        if group == "isolate":
            # reference first (UTC)
            con.execute("SET TimeZone='UTC'"); con.execute(f"SET threads={thr}")
            _, first = timeit(con, B0)
            refs["UTC"] = digest(first)
            run(con, results, "B0_reference", B0, refs["UTC"], thr, "UTC")
            for k, sql in ISO.items():
                run(con, results, k, sql, None, thr, "UTC")

        elif group == "cheap":
            con.execute("SET TimeZone='UTC'"); con.execute(f"SET threads={thr}")
            _, first = timeit(con, B0)
            refs["UTC"] = digest(first)
            for k, sql in CHEAP_UTC.items():
                run(con, results, k, sql, refs["UTC"], thr, "UTC")
            # C3 variant with naive rebuild is compared under UTC only (rows print as naive UTC)
            run(con, results, "C3b_year_month_rebuild_naive", C3_NAIVE, refs["UTC"], thr, "UTC")

        elif group == "tz":
            for zone in ("America/New_York", "Asia/Kathmandu"):
                con.execute(f"SET TimeZone='{zone}'"); con.execute(f"SET threads={thr}")
                _, first = timeit(con, B0_TZ)
                refs[zone] = digest(first)
                run(con, results, "B0_reference_tz", B0_TZ, refs[zone], thr, zone)
                run(con, results, "C1_15min_two_stage", C1_15_TZ, refs[zone], thr, zone)
            con.execute("SET TimeZone='UTC'")

        elif group == "join":
            con.execute("SET TimeZone='UTC'"); con.execute(f"SET threads={thr}")
            _, first = timeit(con, B0)
            refs["UTC"] = digest(first)
            run(con, results, "D1_join_companion", D1, refs["UTC"], thr, "UTC")
            run(con, results, "D2_join_C1_15min", D2, refs["UTC"], thr, "UTC")

    json.dump({"refs": {k: {"rows": v["rows"], "md5": v["md5"]} for k, v in refs.items()}, "results": results},
              open(f"{P3}/{group}_t{'-'.join(map(str, thr_list))}.json", "w"), indent=1, default=str)
    print("wrote", group, flush=True)


if __name__ == "__main__":
    main()
