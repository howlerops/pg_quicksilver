"""Sample every INTERVAL seconds until STOPFILE exists. usage: sampler.py OUT.jsonl STOPFILE [INTERVAL] [SIDE 0|1]"""
import json, sys, time
import psycopg
from h import *

out, stopf = sys.argv[1], sys.argv[2]
interval = float(sys.argv[3]) if len(sys.argv) > 3 else 5.0
side = (sys.argv[4] == "1") if len(sys.argv) > 4 else True

P = S = None
t0 = time.time()


def ensure():
    global P, S
    if P is None or P.closed:
        P = conn(PPORT)
    if S is None or S.closed:
        S = conn(SPORT)
        S.execute("SET quicksilver.route = 'heap'")


f = open(out, "a", buffering=1)
while not __import__("os").path.exists(stopf):
    rec = {"t": round(time.time(), 2), "el": round(time.time() - t0, 1)}
    try:
        ensure()
        p_lsn = P.execute("SELECT pg_current_wal_lsn()::text").fetchone()[0]
        r_lsn = S.execute("SELECT pg_last_wal_replay_lsn()::text").fetchone()[0]
        rec["primary_lsn"] = p_lsn
        rec["replay_lsn"] = r_lsn
        rec["standby_replay_lag_bytes"] = lsn_int(p_lsn) - lsn_int(r_lsn)
        slots = P.execute("SELECT slot_name, pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint, "
                          "pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint, "
                          "coalesce(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint, -1) "
                          "FROM pg_replication_slots").fetchall()
        rec["slots"] = {s[0]: {"restart_retained_bytes": s[1], "flush_lag_bytes": s[2]} for s in slots}
        rec["slot_retained_bytes_qs"] = rec["slots"].get("qs_crm", {}).get("restart_retained_bytes")
    except Exception as e:
        rec["db_err"] = str(e)[:160]
        P = S = None
    rec["free_bytes"] = free_bytes()
    if side:
        pid = sidecar_pid()
        rec["sidecar_pid"] = pid
        rss, hwm, cpu = proc_stats(pid)
        rec["sidecar_rss_kb"], rec["sidecar_hwm_kb"], rec["sidecar_cpu_s"] = rss, hwm, cpu
        code, rz = readyz()
        rec["readyz_code"] = code
        rec["applied_lsn"] = rz.get("applied_lsn")
        rec["head_lsn"] = rz.get("head_lsn")
        rec["readyz_lag_bytes"] = rz.get("lag_bytes")
        rec["readyz_lag_seconds"] = rz.get("lag_seconds")
        rec["halted_tables"] = len(rz.get("halted_tables") or {})
        m = metrics()
        rec["m_lag_seconds"] = mget(m, "quicksilver_lag_seconds")
        rec["m_lag_bytes"] = mget(m, "quicksilver_lag_bytes")
        rec["m_slot_retained_bytes"] = mget(m, "quicksilver_slot_retained_bytes")
        rec["m_halted_tables"] = mget(m, "quicksilver_halted_tables")
        rec["m_ducklake_lag_seconds_max"] = max(
            [v for k, v in m.items() if k.startswith("quicksilver_ducklake_lag_seconds")] or [None],
            key=lambda x: -1 if x is None else x)
        size, files = mirror_size()
        rec["mirror_bytes"], rec["mirror_files"] = size, files
    f.write(json.dumps(rec) + "\n")
    time.sleep(interval)
