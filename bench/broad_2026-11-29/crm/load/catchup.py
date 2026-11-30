"""usage: catchup.py LABEL TIMEOUT_S [TARGET_LSN]
Polls the sidecar (readyz applied_lsn) until it reaches TARGET (default: the primary's current LSN), then polls
heap vs mirror counts on the standby for crm.activities and crm.opportunity_stage_history until equal (or timeout).
Prints JSON with seconds-to-applied, seconds-to-counts-equal, and the final counts."""
import json, sys, time
from h import *

label, timeout = sys.argv[1], float(sys.argv[2])
P = conn(PPORT)
S = conn(SPORT)
target = sys.argv[3] if len(sys.argv) > 3 else P.execute("SELECT pg_current_wal_lsn()::text").fetchone()[0]
tgt = lsn_int(target)
TOL = int(__import__('os').environ.get('CATCHUP_TOL_BYTES', '4096'))  # applied_lsn only moves on commits; trailing non-commit WAL is tolerated
t0 = time.time()
t_applied = None
last_applied = None
while time.time() - t0 < timeout:
    code, rz = readyz()
    a = lsn_int(rz.get("applied_lsn"))
    last_applied = rz.get("applied_lsn")
    if a is not None and a >= tgt - TOL:
        t_applied = time.time() - t0
        break
    time.sleep(0.5)
res = {"label": label, "target_lsn": target, "tolerance_bytes": TOL, "applied_lsn": last_applied,
       "sec_to_applied_ge_target": round(t_applied, 2) if t_applied is not None else None}
t_eq = None
counts = {}
while time.time() - t0 < timeout:
    eq = True
    counts = {}
    for tbl in ["crm.activities", "crm.opportunity_stage_history"]:
        S.execute("SET quicksilver.route = 'heap'")
        h = S.execute(f"SELECT count(*) FROM {tbl}").fetchone()[0]
        S.execute("SET quicksilver.route = 'mirror'")
        m = S.execute(f"SELECT count(*) FROM {tbl}").fetchone()[0]
        counts[tbl] = {"heap": h, "mirror": m}
        eq = eq and h == m
    if eq:
        t_eq = time.time() - t0
        break
    time.sleep(1.0)
res["sec_to_counts_equal"] = round(t_eq, 2) if t_eq is not None else None
res["counts"] = counts
res["readyz_code"] = readyz()[0]
print(json.dumps(res, indent=1))
