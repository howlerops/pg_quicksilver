#!/usr/bin/env python3
"""Analysis of c2/results.jsonl (written by run_timing.py). Plain-text tables to stdout and c2/analysis.txt.

Conventions
  H = reference (standby, route heap). A = standby auto. F = standby mirror. M = Mason.
  state(X): h_err (H errored, excluded) | same | diff_rows | diff_desc | err:<status> | missing
  ratio X/Y = median_ms(X) / median_ms(Y).  X/Y < 0.8 means X is faster by more than 1.25x.
  (a) = statement reads public.orders; (b) = every other statement (small ex.* tables and,
      for the 10k/20k public tables, public.customers / public.qs_types).
"""
import collections
import json
import math
import os
import re
import statistics
import sys

C2 = "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/c2"
RES = os.path.join(C2, "results.jsonl")
OUT = os.path.join(C2, "analysis.txt")
LINES = []


def P(*a):
    s = " ".join(str(x) for x in a)
    LINES.append(s)
    print(s)


R, order, seen = {}, [], set()
bad = 0
for line in open(RES, encoding="utf-8"):
    try:
        r = json.loads(line)
    except Exception:
        bad += 1
        continue
    R[(r["k"], r["cfg"])] = r
    if r["cfg"] == "H" and r["k"] not in seen:
        seen.add(r["k"])
        order.append(r["k"])
if bad:
    P("note: %d unparsable lines skipped" % bad)


def g(k, c):
    return R.get((k, c))


def ok(r):
    return r is not None and r["status"] == "ok"


def sql_of(k):
    return g(k, "H")["sql"]


def short(s, n=160):
    return " ".join(s.split())[:n]


def state(k, c):
    h, x = g(k, "H"), g(k, c)
    if not ok(h):
        return "h_err"
    if x is None:
        return "missing"
    if x["status"] != "ok":
        return "err:" + x["status"]
    if x["rows_hash"] != h["rows_hash"]:
        return "diff_rows"
    if x["desc_hash"] != h["desc_hash"]:
        return "diff_desc"
    return "same"


def side(k, c):
    x = g(k, c)
    if x is None or x.get("status") != "ok" or not x.get("decisions"):
        return None
    s = {d[0] for d in x["decisions"]}
    return s.pop() if len(s) == 1 else "mixed"


def reason(k, c):
    x = g(k, c)
    if x is None or not x.get("decisions"):
        return None
    return x["decisions"][0][1]


def cat(k):
    return "a" if re.search(r"\bpublic\s*\.\s*orders\b", sql_of(k), re.I) else "b"


def pct(vals, p):
    if not vals:
        return None
    s = sorted(vals)
    kk = (len(s) - 1) * p / 100.0
    f, c = math.floor(kk), math.ceil(kk)
    return s[f] + (s[c] - s[f]) * (kk - f)


def fmt(x, nd=3):
    return "-" if x is None else ("%." + str(nd) + "f") % x


def ratio(k, x, y):
    a, b = g(k, x), g(k, y)
    if not (ok(a) and ok(b)):
        return None
    return max(a["median_ms"], 1e-3) / max(b["median_ms"], 1e-3)


def med(k, c):
    x = g(k, c)
    return x["median_ms"] if ok(x) else None


# ---------------------------------------------------------------- 1. counts
P("=" * 100)
P("1. COUNTS")
P("=" * 100)
total = len(order)
srcs = collections.Counter(g(k, "H")["src"] for k in order)
P("statements (H records): %d   by source: %s" % (total, dict(srcs)))
for c in ["H", "A", "F", "M"]:
    recs = [g(k, c) for k in order if g(k, c)]
    st = collections.Counter(r["status"] for r in recs)
    P("  %s: records %d  status %s" % (c, len(recs), dict(st)))
P("H ok: %d   (H errors/timeouts excluded from every comparison: %d)"
  % (sum(ok(g(k, "H")) for k in order), sum(not ok(g(k, "H")) for k in order)))

for c, title in [("A", "A (auto) stayed on heap / answered by mirror"),
                 ("F", "F (mirror) answered by mirror / refused")]:
    sides = collections.Counter()
    reasons = collections.Counter()
    ex = {}
    for k in order:
        if not ok(g(k, c)):
            continue
        s = side(k, c)
        sides[s] += 1
        if s != "mirror":
            rs = reason(k, c) or "(no decision row)"
            reasons[rs] += 1
            dd = g(k, c).get("decisions") or [[None, None, ""]]
            ex.setdefault(rs, (dd[0][2] or "")[:120])
    P("\n%s:" % title)
    P("  mirror: %d   heap: %d   mixed across runs: %d   other: %d"
      % (sides["mirror"], sides["heap"], sides["mixed"], sum(v for s, v in sides.items() if s not in ("mirror", "heap", "mixed"))))
    P("  top 10 %s reasons:" % ("heap" if c == "A" else "refusal"))
    for rs, n in reasons.most_common(10):
        P("    %5d  %s   [e.g. %s]" % (n, rs, ex.get(rs, "")))

errs = collections.Counter()
mok = 0
for k in order:
    x = g(k, "M")
    if x is None:
        continue
    if ok(x):
        mok += 1
    else:
        errs[((x.get("sqlstate") or "-"), (x.get("message") or "")[:110], x["status"])] += 1
P("\nM (Mason): answered %d   error/timeout %d" % (mok, sum(errs.values())))
P("  top 10 Mason error messages:")
for (sq, msg, st), n in errs.most_common(10):
    P("    %5d  [%s %s] %s" % (n, sq, st, msg))

# ---------------------------------------------------------------- 2. correctness
P("\n" + "=" * 100)
P("2. CORRECTNESS (vs H; statements where H ok)")
P("=" * 100)
hok = [k for k in order if ok(g(k, "H"))]
for c in ["A", "F", "M"]:
    cnt = collections.Counter(state(k, c) for k in hok)
    P("%s: same %d | different rows %d | different RowDescription %d | errored %d (timeouts %d) | missing %d"
      % (c, cnt["same"], cnt["diff_rows"], cnt["diff_desc"],
         sum(v for s, v in cnt.items() if s.startswith("err:")), cnt["err:timeout"], cnt["missing"]))
    diffs = [k for k in hok if state(k, c) in ("diff_rows", "diff_desc")]
    if diffs:
        P("  DIFFERENT examples (up to 15):")
        for k in diffs[:15]:
            extra = ""
            if c in ("A", "F"):
                extra = " side=%s" % side(k, c)
            P("    [%s] %s  rows H=%s %s=%s%s" % (state(k, c), short(sql_of(k)), g(k, "H")["rows"], c,
                                                 g(k, c)["rows"], extra))
    errk = [k for k in hok if state(k, c).startswith("err:")]
    if errk:
        P("  ERRORED examples (up to 5):")
        for k in errk[:5]:
            P("    [%s] %s  -> %s" % (state(k, c), short(sql_of(k)), (g(k, c).get("message") or "")[:120]))

# ---------------------------------------------------------------- 3. speed distributions
P("\n" + "=" * 100)
P("3. SPEED DISTRIBUTIONS  (ratio = median_ms(X)/median_ms(Y); X faster by >1.25x when ratio < 0.8,")
P("   Y faster by >1.25x when ratio > 1.25; only statements where both sides are correct vs H)")
P("=" * 100)


def pair_sets():
    return [
        ("H/A", "H", "A", lambda k: state(k, "A") == "same"),
        ("H/F (mirror-answered only)", "H", "F", lambda k: state(k, "F") == "same" and side(k, "F") == "mirror"),
        ("M/F", "M", "F", lambda k: state(k, "M") == "same" and state(k, "F") == "same"),
        ("M/A", "M", "A", lambda k: state(k, "M") == "same" and state(k, "A") == "same"),
    ]


def ratio_row(label, rs):
    if not rs:
        return "  %-28s n=0" % label
    xw = sum(1 for r in rs if r < 0.8)
    yw = sum(1 for r in rs if r > 1.25)
    return ("  %-28s n=%-5d p10=%-7s p25=%-7s p50=%-7s p75=%-7s p90=%-7s  X faster>1.25x: %-5d Y faster>1.25x: %-5d"
            % (label, len(rs), fmt(pct(rs, 10)), fmt(pct(rs, 25)), fmt(pct(rs, 50)), fmt(pct(rs, 75)),
               fmt(pct(rs, 90)), xw, yw))


for cc, title in [("a", "(a) statements reading public.orders"), ("b", "(b) statements not reading public.orders")]:
    P("\n" + title)
    for label, x, y, flt in pair_sets():
        rs = [ratio(k, x, y) for k in order if cat(k) == cc and flt(k)]
        rs = [r for r in rs if r is not None]
        P(ratio_row(label, rs))

# ---------------------------------------------------------------- 4. absolute medians
P("\n" + "=" * 100)
P("4. ABSOLUTE MEDIAN ms PER CONFIGURATION (statements that ran ok, whether or not correct)")
P("=" * 100)
for cc, title in [("a", "(a) reading public.orders"), ("b", "(b) not reading public.orders")]:
    P(title)
    for c in ["H", "A", "F", "M"]:
        vals = [med(k, c) for k in order if cat(k) == cc and med(k, c) is not None]
        P("  %s  n=%-5d p50=%-10s p90=%-10s" % (c, len(vals), fmt(pct(vals, 50)), fmt(pct(vals, 90))))

# ---------------------------------------------------------------- 5. where we lose
P("\n" + "=" * 100)
P("5. WHERE WE LOSE (F vs M, both correct)")
P("=" * 100)
FM = [k for k in order if state(k, "F") == "same" and state(k, "M") == "same"]
P("statements with F and M both correct: %d" % len(FM))
by_ratio = sorted(FM, key=lambda k: -(ratio(k, "F", "M") or 0))
P("\n20 largest F/M time ratio (F slower than M):")
for k in by_ratio[:20]:
    P("  ratio %7s   F %10s ms   M %10s ms   %s" % (fmt(ratio(k, "F", "M"), 2), fmt(med(k, "F"), 1),
                                                  fmt(med(k, "M"), 1), short(sql_of(k))))
by_gap = sorted(FM, key=lambda k: -(med(k, "F") - med(k, "M")))
P("\n20 largest absolute gap (F ms minus M ms, F slower):")
for k in by_gap[:20]:
    P("  gap %10s ms   F %10s ms   M %10s ms   %s" % (fmt(med(k, "F") - med(k, "M"), 1), fmt(med(k, "F"), 1),
                                                    fmt(med(k, "M"), 1), short(sql_of(k))))

FEATS = [
    ("join", r"\bjoin\b"),
    ("group by", r"\bgroup\s+by\b"),
    ("order by", r"\border\s+by\b"),
    ("distinct", r"\bdistinct\b"),
    ("window over (", r"\bover\s*\("),
    ("date_trunc", r"\bdate_trunc\s*\("),
    ("like/ilike/regex", r"\bi?like\b|~\*?|!~|\bsimilar\s+to\b|regexp_"),
    ("count(distinct", r"count\s*\(\s*distinct\b"),
    ("jsonb ops (-> #>)", r"->|#>"),
    ("subquery (select", r"\(\s*select\b"),
    ("limit", r"\blimit\b"),
    ("interval", r"\binterval\b"),
    ("timestamptz", r"timestamptz|with\s+time\s+zone|at\s+time\s+zone|\bnow\s*\(|current_timestamp"),
    ("case", r"\bcase\b"),
    ("aggregate w/o group by", None),
]
AGG = re.compile(r"\b(count|sum|avg|min|max|array_agg|string_agg|bool_and|bool_or|stddev|variance|percentile_cont)\s*\(", re.I)
GRP = re.compile(r"\bgroup\s+by\b", re.I)


def feats(sql):
    s = re.sub(r"'(?:[^']|'')*'", "''", sql)
    out = set()
    for name, pat in FEATS:
        if pat is None:
            if AGG.search(s) and not GRP.search(s):
                out.add(name)
        elif re.search(pat, s, re.I):
            out.add(name)
    return out


FT = {k: feats(sql_of(k)) for k in order}
P("\nfeature table (F/M over statements both correct; A/H over statements where A is correct)")
P("  %-24s %6s %10s %6s %10s" % ("feature", "n F/M", "med F/M", "n A/H", "med A/H"))
for name, _ in FEATS:
    fm = [ratio(k, "F", "M") for k in FM if name in FT[k]]
    fm = [r for r in fm if r is not None]
    ah_keys = [k for k in order if state(k, "A") == "same" and name in FT[k]]
    ah = [ratio(k, "A", "H") for k in ah_keys]
    ah = [r for r in ah if r is not None]
    P("  %-24s %6d %10s %6d %10s" % (name, len(fm), fmt(pct(fm, 50), 2), len(ah), fmt(pct(ah, 50), 2)))

# ---------------------------------------------------------------- 6. Mason loses or fails
P("\n" + "=" * 100)
P("6. WHERE MASON LOSES OR FAILS")
P("=" * 100)
MF = [k for k in order if state(k, "F") == "same" and state(k, "M") == "same"]
mf_sorted = sorted(MF, key=lambda k: -(ratio(k, "M", "F") or 0))
P("20 largest M/F time ratio (Mason slower than F), both correct:")
for k in mf_sorted[:20]:
    P("  ratio %7s   M %10s ms   F %10s ms   %s" % (fmt(ratio(k, "M", "F"), 2), fmt(med(k, "M"), 1),
                                                  fmt(med(k, "F"), 1), short(sql_of(k))))
P("\nMason feature table (over all H-ok statements; M/F ratio over both-correct)")
P("  %-24s %6s %6s %6s %6s %10s" % ("feature", "n", "M err", "M diff", "n M/F", "med M/F"))
for name, _ in FEATS:
    allk = [k for k in hok if name in FT[k]]
    merr = sum(1 for k in allk if state(k, "M").startswith("err:"))
    mdif = sum(1 for k in allk if state(k, "M") in ("diff_rows", "diff_desc"))
    rr = [ratio(k, "M", "F") for k in MF if name in FT[k]]
    rr = [r for r in rr if r is not None]
    P("  %-24s %6d %6d %6d %6d %10s" % (name, len(allk), merr, mdif, len(rr), fmt(pct(rr, 50), 2)))

P("\nM statements with H ok where Mason is not correct, by sqlstate/status:")
bys = collections.Counter()
for k in hok:
    s = state(k, "M")
    if s != "same":
        bys[s + " " + ((g(k, "M").get("sqlstate") or "") if s.startswith("err:") else "")] += 1
for s, n in bys.most_common():
    P("  %5d  %s" % (n, s))

with open(OUT, "w", encoding="utf-8") as f:
    f.write("\n".join(LINES) + "\n")
print("\nwritten: " + OUT)
