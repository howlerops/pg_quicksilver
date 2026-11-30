"""In-process DuckDB 2.0.1 over the pg_quicksilver DuckLake mirror (read-only attach), TPC-H SF1, serial.

Timing: 1 warm-up + 5 timed runs per query (execute + fetchall), threads=4, TimeZone UTC.
Answers: converted to the PostgreSQL text form and compared with the same rule as run_tpch.py
(numerics rounded to 2 dp ROUND_HALF_UP, text exact, sorted unless the query has a top-level ORDER BY).
Reference: answers/pass1_qNN_H.json (heap); q17 and q20 have no heap reference, compared with _M.json.
"""
import datetime, decimal, hashlib, json, os, statistics, threading, time
import duckdb

TP = "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/tpch"
CAT = "/var/lib/postgresql/tpch/mirror/_ducklake/catalog.sqlite"
ANS = os.path.join(TP, "answers")
QDIR = os.path.join(TP, "queries")
CEIL = os.path.join(TP, "ceiling")
TIMED_RUNS = 5
GUARD_S = 300
CTX = decimal.Context(prec=80)
Q2 = decimal.Decimal("0.01")
NO_HEAP = {"q17", "q20"}


# ---- copied from run_tpch.py ------------------------------------------------------------
def has_top_order_by(sql):
    import re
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


def sort_key(row):
    return [(x is None, x or "") for x in row]


# ---- DuckDB value -> PostgreSQL-style text --------------------------------------------------
def cell(v):
    """Returns (text or None, is_numeric). Numeric (DECIMAL/DOUBLE) cells are rounded to 2 dp like normalise()."""
    if v is None:
        return None, False
    if isinstance(v, bool):
        return ("t" if v else "f"), False
    if isinstance(v, decimal.Decimal):
        if v.is_finite():
            return str(v.quantize(Q2, rounding=decimal.ROUND_HALF_UP, context=CTX)), True
        return str(v), True
    if isinstance(v, float):
        if v != v or v in (float("inf"), float("-inf")):
            return str(v), True
        d = decimal.Decimal(repr(v))
        return str(d.quantize(Q2, rounding=decimal.ROUND_HALF_UP, context=CTX)), True
    if isinstance(v, int):
        return str(v), False
    if isinstance(v, datetime.datetime):
        return v.isoformat(sep=" "), False
    if isinstance(v, datetime.date):
        return v.isoformat(), False
    return str(v), False


def normalise(cols, rows, types, ordered, strip_text=False):
    out = []
    for row in rows:
        r = []
        for i, v in enumerate(row):
            s, _ = cell(v)
            if strip_text and s is not None and isinstance(v, str):
                s = s.rstrip(" ")
            r.append(s)
        out.append(r)
    if not ordered:
        out.sort(key=sort_key)
    return [c.lower() for c in cols], out


def digest(obj):
    return hashlib.sha256(json.dumps(obj, ensure_ascii=False).encode("utf-8")).hexdigest()[:16]


def first_diff(a, b):
    for i in range(max(len(a), len(b))):
        ra = a[i] if i < len(a) else "<missing>"
        rb = b[i] if i < len(b) else "<missing>"
        if ra != rb:
            return i, ra, rb
    return None


def classify(mine, ref):
    """One-line automatic class of the first difference, plus sub-classes over all differing rows."""
    if len(mine) != len(ref):
        return "row count %d vs %d" % (len(mine), len(ref))
    cats = set()
    for a, b in zip(sorted(mine, key=sort_key), sorted(ref, key=sort_key)):
        if a == b:
            continue
        for x, y in zip(a, b):
            if x == y:
                continue
            if x is not None and y is not None and x.rstrip(" ") == y.rstrip(" "):
                cats.add("trailing spaces")
                continue
            try:
                dx, dy = decimal.Decimal(x), decimal.Decimal(y)
                cats.add("numeric value (differs beyond rounding)")
                continue
            except Exception:
                pass
            cats.add("other text value")
    if not cats:
        return "same multiset of rows, different order (ties or NULL placement)"
    return "; ".join(sorted(cats))


def main():
    con = duckdb.connect()
    con.execute("SET threads=4")
    con.execute(f"ATTACH 'ducklake:sqlite:{CAT}' AS lake (READ_ONLY)")
    con.execute("USE lake.public")
    con.execute("SET TimeZone='UTC'")
    print("threads", con.execute("SELECT current_setting('threads')").fetchall(), flush=True)

    results = []
    for n in range(1, 23):
        qid = "q%02d" % n
        sql = open(os.path.join(QDIR, qid + ".sql"), encoding="utf-8").read().strip()
        ordered = has_top_order_by(sql)
        rec = {"q": qid, "ordered": ordered, "runs_ms": [], "status": "ok"}

        def run():
            timer = threading.Timer(GUARD_S, con.interrupt)
            timer.daemon = True
            timer.start()
            t0 = time.perf_counter()
            try:
                rel = con.execute(sql)
                rows = rel.fetchall()
                ms = (time.perf_counter() - t0) * 1000
                cols = [d[0] for d in rel.description]
                types = [str(d[1]) for d in rel.description]
                return ms, cols, types, rows
            finally:
                timer.cancel()

        try:
            ms, cols, types, rows = run()          # warm-up (also the answer for comparison)
            warm_rows = len(rows)
            rec["warm_ms"] = ms
            c1, mine = normalise(cols, rows, types, ordered)
            rec.update(rows=len(mine), cols=c1, types=types, rows_hash=digest(mine))
            stable = True
            for _ in range(TIMED_RUNS):
                ms, cols2, _, rows2 = run()
                rec["runs_ms"].append(ms)
                if len(rows2) != warm_rows:
                    stable = False
            rec["stable_rowcount"] = stable
            rec["min_ms"] = min(rec["runs_ms"])
            rec["median_ms"] = statistics.median(rec["runs_ms"])
        except Exception as e:
            rec["status"] = "error"
            rec["message"] = str(e)[:300]
            results.append(rec)
            print(qid, "ERROR", rec["message"], flush=True)
            continue

        ref_name = "pass1_%s_%s.json" % (qid, "M" if qid in NO_HEAP else "H")
        ref = json.load(open(os.path.join(ANS, ref_name), encoding="utf-8"))
        rec["ref"] = "Mason" if qid in NO_HEAP else "heap"
        ref_rows = ref["rows"]
        eq = mine == ref_rows
        rec["cols_match"] = [c.lower() for c in ref["cols"]] == c1
        rec["ref_cols"] = ref["cols"]
        rec["equal"] = eq
        if not eq:
            fd = first_diff(mine, ref_rows)
            rec["first_diff"] = {"index": fd[0], "duckdb": fd[1], "reference": fd[2]} if fd else None
            rec["class"] = classify(mine, ref_rows)
            # alternative 1: trailing spaces stripped from text cells on both sides
            _, m_s = normalise(cols, rows, types, ordered, strip_text=True)
            r_s = [[(x.rstrip(" ") if isinstance(x, str) else x) for x in row] for row in ref_rows]
            if not ordered:
                r_s.sort(key=sort_key)
            rec["equal_if_trailing_stripped"] = m_s == r_s
            # alternative 2: numerics at 2 dp (the rule itself, so identical to the main comparison)
            rec["equal_if_numerics_2dp"] = eq
        else:
            rec["class"] = None
        print("%s min=%.1f med=%.1f rows=%d %s %s" % (
            qid, rec["min_ms"], rec["median_ms"], rec["rows"],
            "EQUAL" if eq else "DIFFERENT", rec["ref"]), flush=True)
        results.append(rec)

    # types: DESCRIBE was run in describe.py (describe.txt); nothing more here
    json.dump(results, open(os.path.join(CEIL, "results.json"), "w"), indent=1, default=str, ensure_ascii=False)
    print("written", flush=True)


if __name__ == "__main__":
    main()
