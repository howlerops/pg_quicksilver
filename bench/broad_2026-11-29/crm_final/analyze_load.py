"""usage: analyze_load.py  -> prints B table per setting (mirror fraction, medians, top reasons), heap under load,
the C staleness distribution, and sampler lag summary. Writes read/B_report.json and read/C_report.json."""
import json, os, statistics
READ = os.path.dirname(os.path.abspath(__file__))
B = [json.loads(l) for l in open(os.path.join(READ, "B.jsonl")) if l.strip()]
summ = json.load(open(os.path.join(READ, "B_summary.json")))
print("== B per setting (auto unless noted)")
for k, v in summ.items():
    print(k, {x: v[x] for x in ["n", "pct_mirror", "median_ms_mirror", "median_ms_heap", "median_ms_all", "errors"]})
    for side, reason, cnt in v["top_reasons"]:
        print("    ", cnt, side, "|", reason)
print("== B per statement (auto): setting, stmt, sides, median ms, rows")
by = {}
for r in B:
    if r.get("phase") == "B_auto":
        by.setdefault((r["setting"], r["stmt"]), []).append(r)
for (s, st), rs in by.items():
    print(s, st, sorted(set(x["side"] for x in rs)), round(statistics.median(x["ms"] for x in rs), 1),
          set(x["nrows"] for x in rs))
print("== B heap under load per statement")
for r in B:
    if r.get("phase") == "B_heap":
        pass
hp = {}
for r in B:
    if r.get("phase") == "B_heap":
        hp.setdefault(r["stmt"], []).append(r["ms"])
for st, ms in hp.items():
    print(st, "heap median", round(statistics.median(ms), 1), "min", round(min(ms), 1), "n", len(ms))

C = [json.loads(l) for l in open(os.path.join(READ, "C.jsonl")) if l.strip()]
ok = [c for c in C if "err" not in c]
print("== C ticks", len(C), "errors", len(C) - len(ok))
mirror_ticks = [c for c in ok if c["auto_side"] == "mirror"]
print("auto answered by mirror:", len(mirror_ticks), "of", len(ok), f"({100.0 * len(mirror_ticks) / max(1, len(ok)):.1f}%)")
from collections import Counter
print("auto reasons:", Counter((c["auto_side"], (c.get("auto_reason") or "")[:140]) for c in ok).most_common(5))
dc = [c["heap_count"] - c["auto_count"] for c in ok]
print("count diff heap - auto: min", min(dc), "median", statistics.median(dc), "max", max(dc))
from datetime import datetime
def ts(s):
    s = s.replace("+00", "+00:00") if s and s.endswith("+00") else s
    return datetime.fromisoformat(s)
dd = []
for c in ok:
    if c["heap_max"] != "None" and c["auto_max"] != "None":
        dd.append((ts(c["heap_max"]) - ts(c["auto_max"])).total_seconds())
if dd:
    print("max(changed_at) diff heap - auto (s): min", round(min(dd), 3), "median", round(statistics.median(dd), 3),
          "max", round(max(dd), 3), "n", len(dd))
print("heap side ticks:", Counter(c["heap_side"] for c in ok))
print("sample of ticks:")
for c in ok[:3] + ok[-3:]:
    print({k: c[k] for k in ["k", "t", "heap_count", "auto_count", "auto_side", "auto_reason"]})
