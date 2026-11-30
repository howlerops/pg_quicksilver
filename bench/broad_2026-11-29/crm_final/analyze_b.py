"""usage: analyze_b.py -> prints the phase B / C / C2 summary and writes bc/summary.json"""
import json, statistics, sys
from datetime import datetime
D = "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/fan/crm2/work"
R = D + "/bc/read/"
ROUTABLE = {"d1", "d2.1", "d2.2", "d3", "d5", "d7", "d8"}   # routed at idle in phase A (rerun, prepare off)
def med(xs):
    xs = [x for x in xs if x is not None]
    return round(statistics.median(xs), 1) if xs else None
B = [json.loads(l) for l in open(R + "B.jsonl")]
summary = {"B": {}}
order = []
for r in B:
    if r["setting"] not in order: order.append(r["setting"])
for s in order:
    rs = [r for r in B if r["setting"] == s]
    mir = [r for r in rs if r["side"] == "mirror"]
    hp = [r for r in rs if r["side"] == "heap"]
    rt = [r for r in rs if r["stmt"] in ROUTABLE]
    rt_m = [r for r in rt if r["side"] == "mirror"]
    reasons = {}
    for r in hp:
        k = (r["reason"] or r["err"] or "")[:100]
        reasons[k] = reasons.get(k, 0) + 1
    summary["B"][s] = {"n": len(rs), "pct_mirror_all": round(100 * len(mir) / len(rs), 1),
                       "n_routable": len(rt), "pct_mirror_routable": round(100 * len(rt_m) / len(rt), 1) if rt else None,
                       "median_ms_mirror": med([r["ms"] for r in mir]), "median_ms_heap": med([r["ms"] for r in hp]),
                       "median_ms_routable_mirror": med([r["ms"] for r in rt_m]),
                       "heap_reasons": reasons, "errors": sum(1 for r in rs if r["err"])}
# samples
S = [json.loads(l) for l in open(R + "B_samples.jsonl")]
S = [s for s in S if "readyz_code" in s]
lags = [s["m_lag_seconds"] for s in S if s.get("m_lag_seconds") is not None]
summary["samples"] = {
    "n": len(S), "lag_seconds_max": max(lags) if lags else None,
    "lag_seconds_median": med(lags),
    "lag_bytes_max": max([s["m_lag_bytes"] for s in S if s.get("m_lag_bytes") is not None] or [None]),
    "readyz_non200": sum(1 for s in S if s["readyz_code"] != 200), "readyz_samples": len(S),
    "sidecar_rss_kb_max": max([s["sidecar_rss_kb"] for s in S if s.get("sidecar_rss_kb")] or [None]),
    "sidecar_hwm_kb_max": max([s["sidecar_hwm_kb"] for s in S if s.get("sidecar_hwm_kb")] or [None]),
    "mirror_files_max": max([s["mirror_files"] for s in S if s.get("mirror_files") is not None] or [None]),
    "mirror_files_last": S[-1].get("mirror_files"), "mirror_bytes_max": max([s["mirror_bytes"] for s in S if s.get("mirror_bytes")] or [None]),
    "standby_replay_lag_bytes_max": max([s["standby_replay_lag_bytes"] for s in S if s.get("standby_replay_lag_bytes") is not None] or [None]),
    "db_err_samples": sum(1 for s in S if s.get("db_err")),
}
def ts(x):
    try:
        return datetime.fromisoformat(x.replace("+00:00", "+00:00"))
    except Exception:
        return None
def cdist(rows, hk, ak, mk, sk):
    diffs = [h - a for h, a in ((r[hk], r[ak]) for r in rows if r.get(hk) is not None and r.get(ak) is not None)]
    tdiff = []
    for r in rows:
        h, a = ts(str(r.get(mk, "")) ), ts(str(r.get(sk, "")))
        if h and a:
            tdiff.append((h - a).total_seconds())
    q = lambda xs, p: round(sorted(xs)[min(len(xs)-1, int(p*len(xs)))], 3) if xs else None
    return {"n": len(rows), "count_diff_heap_minus_mirror": {"min": min(diffs) if diffs else None, "p50": q(diffs,0.5),
            "p90": q(diffs,0.9), "max": max(diffs) if diffs else None, "zero_share": round(sum(1 for d in diffs if d == 0)/len(diffs),3) if diffs else None},
            "max_changed_at_diff_s": {"min": round(min(tdiff),2) if tdiff else None, "p50": q(tdiff,0.5), "p90": q(tdiff,0.9), "max": round(max(tdiff),2) if tdiff else None}}
C = [json.loads(l) for l in open(R + "C.jsonl")]
Cok = [c for c in C if "auto_side" in c]
summary["C_max_lag_16MB"] = {"errors": len(C) - len(Cok), "mirror_fraction": round(sum(1 for c in Cok if c["auto_side"] == "mirror")/len(Cok),3) if Cok else None,
                              "reasons_heap": {k: sum(1 for c in Cok if c["auto_side"] != "mirror" and c["auto_reason"] == k) for k in set(c["auto_reason"] for c in Cok if c["auto_side"] != "mirror")}}
summary["C_max_lag_16MB"].update(cdist(Cok, "heap_count", "auto_count", "heap_max", "auto_max"))
try:
    C2 = [json.loads(l) for l in open(R + "C_strict.jsonl")]
    C2ok = [c for c in C2 if "routed_side" in c]
    viol = [c for c in C2ok if c["violation"]]
    summary["C2_strict_default"] = {"ticks": len(C2), "errors": len(C2) - len(C2ok), "mirror_fraction": round(sum(1 for c in C2ok if c["routed_side"] == "mirror")/len(C2ok),3) if C2ok else None,
                                    "violations": len(viol), "violation_examples": viol[:5],
                                    "reasons_heap": {k: sum(1 for c in C2ok if c["routed_side"] != "mirror" and c["routed_reason"] == k) for k in set(c["routed_reason"] for c in C2ok if c["routed_side"] != "mirror")}}
    summary["C2_strict_default"].update({"x": None})
    del summary["C2_strict_default"]["x"]
    summary["C2_strict_default"].update({"count_stats_routed_minus_heap_before": cdist(C2ok, "heap_before_count", "routed_count", "heap_before_max", "routed_max")})
except FileNotFoundError:
    summary["C2_strict_default"] = "not run"
json.dump(summary, open(D + "/bc/summary.json", "w"), indent=1, default=str)
print(json.dumps(summary, indent=1, default=str)[:6000])
