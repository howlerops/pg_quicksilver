import decimal, json, os, sys
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/tpch/ceiling")
import duckdb
import ceiling as C

def cells_by_value(rows):
    """Numeric-looking cells compared by value at 2 dp (scale-insensitive); text untouched."""
    out = []
    for row in rows:
        r = []
        for x in row:
            if x is None:
                r.append(None); continue
            try:
                d = decimal.Decimal(x)
                if d.is_finite() and ("." in x or x.lstrip("-").isdigit()):
                    r.append(str(d.quantize(C.Q2, rounding=decimal.ROUND_HALF_UP, context=C.CTX)))
                    continue
            except Exception:
                pass
            r.append(x)
        out.append(r)
    return out

def cell_kind(x, y):
    if x == y: return None
    if x is not None and y is not None and x.rstrip(" ") == y.rstrip(" "): return "trailing spaces"
    try:
        dx, dy = decimal.Decimal(x), decimal.Decimal(y)
        if dx == dy: return "numeric scale only (same value at 2 dp)"
        return "numeric value"
    except Exception:
        return "other text / NULL"

def classify(mine, ref, ordered):
    if len(mine) != len(ref):
        # row count difference: check what the sets look like
        return "row count %d vs %d" % (len(mine), len(ref))
    kinds = set()
    for a, b in zip(sorted(mine, key=C.sort_key), sorted(ref, key=C.sort_key)):
        for x, y in zip(a, b):
            k = cell_kind(x, y)
            if k: kinds.add(k)
    if not kinds:
        return "same multiset, different order (ordering)" if mine != ref else "equal"
    return "; ".join(sorted(kinds))

con = duckdb.connect()
con.execute("SET threads=4")
con.execute("ATTACH 'ducklake:sqlite:%s' AS lake (READ_ONLY)" % C.CAT)
con.execute("USE lake.public")
con.execute("SET TimeZone='UTC'")

R = json.load(open(os.path.join(C.CEIL, "results.json")))
out = {}
for r in R:
    q = r["q"]
    sql = open(os.path.join(C.QDIR, q + ".sql"), encoding="utf-8").read().strip()
    ordered = r["ordered"]
    rel = con.execute(sql); rows = rel.fetchall(); cols = [d[0] for d in rel.description]
    _, mine = C.normalise(cols, rows, None, ordered)
    ref_name = "pass1_%s_%s.json" % (q, "M" if r["ref"] == "Mason" else "H")
    ref = json.load(open(os.path.join(C.ANS, ref_name), encoding="utf-8"))
    refrows = ref["rows"]
    eq = mine == refrows
    d = {"ref": r["ref"], "equal": eq, "rows": len(mine), "ref_rows": len(refrows),
         "ref_cols": ref["cols"], "duck_cols": [c.lower() for c in cols]}
    if not eq:
        d["class"] = classify(mine, refrows, ordered)
        fd = C.first_diff(mine, refrows)
        d["first_diff"] = {"i": fd[0], "duck": fd[1], "ref": fd[2]} if fd else None
        # alt 1: trailing spaces stripped on text cells, both sides, same ordering rule
        _, m1 = C.normalise(cols, rows, None, ordered, strip_text=True)
        r1 = [[(x.rstrip(" ") if isinstance(x, str) else x) for x in row] for row in refrows]
        if not ordered: r1.sort(key=C.sort_key)
        d["eq_if_trailing_stripped"] = m1 == r1
        # alt 2: numerics compared by value at 2 dp (scale-insensitive), text exact
        m2 = cells_by_value(mine); r2 = cells_by_value(refrows)
        if not ordered:
            m2.sort(key=C.sort_key); r2.sort(key=C.sort_key)
        d["eq_if_numeric_value_2dp"] = m2 == r2
        # alt 2 on the ordered rows only if no ordering issue: already covered by sort for unordered
    out[q] = d
    print(q, "EQ" if eq else "DIFF", d.get("class", ""), "| trimEq=", d.get("eq_if_trailing_stripped", "-"),
          "| numValEq=", d.get("eq_if_numeric_value_2dp", "-"), "| cols", "match" if d["ref_cols"] == d["duck_cols"] else "DIFF", flush=True)
json.dump(out, open(os.path.join(C.CEIL, "analysis.json"), "w"), indent=1, ensure_ascii=False)
