"""usage: analyze_idle.py TAG  -> prints per statement: heap / auto / forced median and min ms, decision, equal, reasons.
Writes read/TAG_table.json."""
import json, os, statistics, sys
READ = os.path.dirname(os.path.abspath(__file__))
tag = sys.argv[1]
rows = [json.loads(l) for l in open(os.path.join(READ, tag + ".jsonl"))]
runs = [r for r in rows if "stmt" in r and not r.get("warmup")]
caught = [r for r in rows if r.get("event") == "caught_up"]
table = {}
for r in runs:
    t = table.setdefault(r["stmt"], {})
    d = t.setdefault(r["route"], {"ms": [], "sides": [], "reasons": set(), "equal": [], "errs": [], "explain": None,
                                  "nrows": None})
    d["ms"].append(r["ms"])
    d["sides"].append(r["side"])
    d["reasons"].add(f'{r["side"]}: {r["reason"]}' + (f' | {r["detail"]}' if r["detail"] else ""))
    d["equal"].append(r["equal_heap"])
    if r["err"]:
        d["errs"].append(r["err"][:200])
    if r.get("explain_quicksilver"):
        d["explain"] = r["explain_quicksilver"]
    d["nrows"] = r["nrows"]
out = []
for stmt in sorted(table, key=lambda s: (s[:2], s)):
    t = table[stmt]
    line = {"stmt": stmt}
    for route in ["heap", "auto", "mirror"]:
        if route not in t:
            continue
        d = t[route]
        ms = d["ms"]
        line[route] = {"min": round(min(ms), 1), "median": round(statistics.median(ms), 1),
                       "sides": sorted(set(d["sides"])), "reasons": sorted(d["reasons"]),
                       "equal_heap_all": all(x is True for x in d["equal"]) if d["equal"] else None,
                       "errs": d["errs"][:2], "explain": d["explain"], "nrows": d["nrows"]}
    out.append(line)
json.dump({"caught_up": caught, "rows": out}, open(os.path.join(READ, tag + "_table.json"), "w"), indent=1)
for l in out:
    h = l.get("heap", {})
    print(l["stmt"], "| heap", h.get("min"), h.get("median"),
          "| auto", l.get("auto", {}).get("min"), l.get("auto", {}).get("median"), l.get("auto", {}).get("sides"),
          "| forced", l.get("mirror", {}).get("min"), l.get("mirror", {}).get("median"), l.get("mirror", {}).get("sides"),
          "| equal", l.get("auto", {}).get("equal_heap_all"), l.get("mirror", {}).get("equal_heap_all"))
