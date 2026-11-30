#!/usr/bin/env python3
"""Analysis of tpch/results.jsonl (written by run_tpch.py). Writes tpch/analysis.txt and prints it.

Reference answer: H (heap) pass-1 hash. Where H did not answer (q17, q20 if they timed out),
the reference is the agreement of F and M (reported as the weaker check).
Equality: rows and column names after 2-dp rounding of numeric/float cells (see run_tpch.py);
raw text is also hashed so scale/trailing-zero-only differences are reported separately.
"""
import collections
import json
import math
import os
import statistics

TP = "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/tpch"
RES = os.path.join(TP, "results.jsonl")
ANS = os.path.join(TP, "answers")
OUT = os.path.join(TP, "analysis.txt")
CFGS = ["H", "A", "F", "M"]
QS = ["q%02d" % i for i in range(1, 23)]
LINES = []


def P(*a):
    s = " ".join(str(x) for x in a)
    LINES.append(s)
    print(s)


P1, P2 = {}, {}
for line in open(RES, encoding="utf-8"):
    try:
        r = json.loads(line)
    except Exception:
        continue
    (P1 if r["pass"] == 1 else P2)[(r["q"], r["cfg"])] = r


def g(d, q, c):
    return d.get((q, c))


def ok(r):
    return r is not None and r.get("status") == "ok"


def med(r):
    return r["median_ms"] if ok(r) else None


def answer(q, c):
    p = os.path.join(ANS, "pass1_%s_%s.json" % (q, c))
    if not os.path.exists(p):
        return None
    return json.load(open(p, encoding="utf-8"))


def reference(q):
    """Returns (ref_rows_hash, ref_cols_hash, kind)."""
    h = g(P1, q, "H")
    if ok(h):
        return h["rows_hash"], h["cols_hash"], "H"
    f, m = g(P1, q, "F"), g(P1, q, "M")
    if ok(f) and ok(m) and f["rows_hash"] == m["rows_hash"] and f["cols_hash"] == m["cols_hash"]:
        return f["rows_hash"], f["cols_hash"], "F=M (H unanswered)"
    return None, None, None


def state(q, c, ref):
    """equal / different / error:<status> / missing, for pass-1 record vs reference."""
    r = g(P1, q, c)
    if r is None:
        return "missing"
    if r.get("status") != "ok":
        return r.get("status", "?")
    rh, ch, kind = ref
    if rh is None:
        return "no-ref"
    if r["rows_hash"] == rh and r["cols_hash"] == ch:
        return "equal"
    return "different"


def side_of(r):
    if r is None or not r.get("decisions"):
        return None
    sides = {d[0] for d in r["decisions"]}
    return sides.pop() if len(sides) == 1 else "mixed"


def reason_of(r):
    if r is None or not r.get("decisions"):
        return None
    return r["decisions"][0][1]


def diff_example(q, c):
    """First differing row between config c and the H (or F) answer, for 'different' states."""
    a = answer(q, "H") or answer(q, "F")
    b = answer(q, c)
    if a is None or b is None:
        return "(answer files missing)"
    if a["cols"] != b["cols"]:
        return "column names differ: %s vs %s" % (a["cols"], b["cols"])
    if len(a["rows"]) != len(b["rows"]):
        return "row count %d vs %d" % (len(a["rows"]), len(b["rows"]))
    for i, (x, y) in enumerate(zip(a["rows"], b["rows"])):
        if x != y:
            return "row %d: %s  vs  %s" % (i, x, y)
    return "rows equal"


def geomean(xs):
    xs = [x for x in xs if x and x > 0]
    return math.exp(sum(math.log(x) for x in xs) / len(xs)) if xs else None


P("=" * 110)
P("TPC-H SF1 timing, 22 queries x {H, A, F, M}, pass 1 (warm-up + 5 runs) and pass 2 (5 runs)")
P("=" * 110)
missing = [(p, q, c) for p, d in ((1, P1), (2, P2)) for q in QS for c in CFGS if (q, c) not in d]
P("records: pass1 %d, pass2 %d; missing records: %d %s" % (len(P1), len(P2), len(missing), missing[:10]))

# ------------------------------------------------------------------ 1. table
refs = {q: reference(q) for q in QS}
states = {(q, c): state(q, c, refs[q]) for q in QS for c in CFGS}
P("")
P("1. TABLE: median ms pass1 / pass2, answer status vs reference, routing (A and F)")
P("   reference kind per query: " + ", ".join("%s:%s" % (q, refs[q][2] or "NONE") for q in QS))
hdr = "%-4s | %-22s | %-22s | %-22s | %-22s | %s" % ("q", "H", "A", "F", "M", "routing A / F")
P(hdr)
P("-" * len(hdr))


def cell(q, c):
    r1, r2 = g(P1, q, c), g(P2, q, c)
    st = states[(q, c)]
    m1 = "%.1f" % med(r1) if ok(r1) else "-"
    m2 = "%.1f" % med(r2) if ok(r2) else ("skip" if r2 and r2.get("status") == "skipped" else "-")
    return "%s/%s %s" % (m1, m2, st)


for q in QS:
    ra, rf = g(P1, q, "A"), g(P1, q, "F")
    route = "A:%s(%s) F:%s" % (side_of(ra), (reason_of(ra) or "-")[:40], side_of(rf))
    P("%-4s | %-22s | %-22s | %-22s | %-22s | %s" % (q, cell(q, "H"), cell(q, "A"), cell(q, "F"), cell(q, "M"), route))

# ------------------------------------------------------------------ 2. totals
P("")
P("2. TOTALS (sum and geometric mean of medians, pass 1 and pass 2)")
all4 = [q for q in QS if all(states[(q, c)] == "equal" for c in CFGS)]
answered = {c: [q for q in QS if ok(g(P1, q, c))] for c in CFGS}
P("queries where all four answered and matched the reference: %d: %s" % (len(all4), " ".join(all4)))
for label, qset in [("over the %d queries all four answered correctly" % len(all4), all4)]:
    for c in CFGS:
        m1 = [med(g(P1, q, c)) for q in qset]
        m2 = [med(g(P2, q, c)) for q in qset if ok(g(P2, q, c))]
        P("  %s: pass1 sum %.1f ms, geomean %.1f ms | pass2 sum %.1f ms (n=%d), geomean %.1f ms (n=%d)"
          % (c, sum(m1), geomean(m1), sum(m2), len(m2), geomean(m2) or 0, len(m2)))
P("over all queries each configuration answered (pass 1 ok):")
for c in CFGS:
    qset = answered[c]
    m1 = [med(g(P1, q, c)) for q in qset]
    P("  %s: n=%d, pass1 sum %.1f ms, geomean %.1f ms" % (c, len(qset), sum(m1), geomean(m1) or 0))

# ------------------------------------------------------------------ 3. counts
P("")
P("3. COUNTS")
for c in ["A", "F"]:
    sides = collections.Counter(side_of(g(P1, q, c)) for q in QS if ok(g(P1, q, c)))
    P("  %s: answered %d; by side %s" % (c, sum(sides.values()), dict(sides)))
    rs = collections.Counter()
    for q in QS:
        r = g(P1, q, c)
        if ok(r) and side_of(r) != "mirror":
            rs[(side_of(r), reason_of(r) or "(no decision row)")] += 1
    for (s, rsn), n in rs.most_common():
        P("     not mirror: side=%s reason=%s  x%d" % (s, rsn, n))
for c in ["H", "A", "F", "M"]:
    st = collections.Counter(states[(q, c)] for q in QS)
    P("  %s pass1 status vs reference: %s" % (c, dict(st)))
P("  H pass1 raw statuses: %s" % dict(collections.Counter(
    (g(P1, q, "H") or {}).get("status", "missing") for q in QS)))

# ------------------------------------------------------------------ 4. ratios
P("")
P("4. RATIOS (median pass1 ms; ratio < 1 means first config faster)")
pairs = [("F", "M"), ("A", "M"), ("H", "A")]
for x, y in pairs:
    vals = []
    for q in QS:
        a, b = med(g(P1, q, x)), med(g(P1, q, y))
        if a is not None and b is not None:
            vals.append((a / max(b, 1e-3), q))
    vals.sort(reverse=True)
    P("  %s/%s (n=%d, geomean %.2f), sorted worst first:" % (x, y, len(vals),
                                                         geomean([v for v, _ in vals]) or 0))
    P("    " + "  ".join("%s %.2f" % (q, v) for v, q in vals))

# ------------------------------------------------------------------ 5. worst F/M
both = [(med(g(P1, q, "F")) / max(med(g(P1, q, "M")), 1e-3), q) for q in QS
        if ok(g(P1, q, "F")) and ok(g(P1, q, "M")) and states[(q, "F")] == "equal"
        and states[(q, "M")] == "equal"]
both.sort(reverse=True)
worst5 = [q for _, q in both[:5]]
P("")
P("5. WORST F/M QUERIES (both correct): %s" % " ".join("%s(%.2f)" % (q, v) for v, q in both[:5]))
P("   plan comparison: see plans/ (F explain, F explain analyze, DuckDB SQL, Mason EXPLAIN ANALYZE)")

# ------------------------------------------------------------------ answer details
P("")
P("ANSWER DETAILS")
for q in QS:
    for c in CFGS:
        st = states[(q, c)]
        if st in ("different", "error", "timeout", "missing"):
            P("  %s %s: %s  %s" % (q, c, st, diff_example(q, c) if st == "different" else
                                    (g(P1, q, c) or {}).get("message", "")))
    for c in CFGS:
        r = g(P1, q, c)
        if ok(r) and states[(q, c)] == "equal" and r.get("raw_hash") != refs[q][0] and False:
            pass
raw_only = []
for q in QS:
    h = g(P1, q, "H")
    for c in CFGS:
        r = g(P1, q, c)
        if ok(r) and states[(q, c)] == "equal" and ok(h) and r.get("raw_hash") != h.get("raw_hash"):
            raw_only.append((q, c))
P("  equal after 2-dp rounding but raw text differs (scale/trailing zeros): %s"
  % (" ".join("%s/%s" % x for x in raw_only) or "none"))
heap_slow_ok = [(q, c, states[(q, c)]) for q in ("q17", "q20") for c in CFGS]
P("  q17/q20 status: %s" % heap_slow_ok)
P("  pass1 stability (all runs same answer): %s"
  % [(q, c) for q in QS for c in CFGS if ok(g(P1, q, c)) and g(P1, q, c).get("stable") is False])
P("  pass2 stability: %s"
  % [(q, c) for q in QS for c in CFGS if ok(g(P2, q, c)) and g(P2, q, c).get("stable") is False])

with open(OUT, "w", encoding="utf-8") as f:
    f.write("\n".join(LINES) + "\n")
P("")
P("written: " + OUT)
