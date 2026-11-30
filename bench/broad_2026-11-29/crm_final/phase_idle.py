"""usage: phase_idle.py TAG ROUTES   (ROUTES e.g. heap,auto,mirror)
Idle measurement on the standby. Waits for the sidecar to catch up first. Per statement and route: one warm-up and
5 timed runs (same connection). Every run's answer hash is compared with the heap warm-up answer. Output:
read/TAG.jsonl (one line per run) and read/TAG_files_before.json / _after.json."""
import json, os, subprocess, sys, time, urllib.request
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from dash import STMTS, run_one, connect_standby, set_route  # noqa
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/fan/crm2/work")
from h import conn, PPORT, SPORT, readyz, lsn_int  # noqa

READ = os.path.dirname(os.path.abspath(__file__))
tag = sys.argv[1]
routes = sys.argv[2].split(",")


def files():
    return json.loads(subprocess.check_output([sys.executable, "-I", os.path.join(READ, "files_count.py")]))


MIRROR_TABLES = ["crm.users", "crm.accounts", "crm.contacts", "crm.opportunities", "crm.activities",
                 "crm.opportunity_stage_history", "crm.tags", "crm.account_tags"]


def counts_equal(S):
    """heap vs mirror count for every mirrored table; a mirror refusal counts as not equal."""
    res = {}
    for t in MIRROR_TABLES:
        set_route(S, "heap")
        h = S.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
        set_route(S, "mirror")
        try:
            m = S.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
        except Exception:
            m = None
        res[t] = (h, m)
    return all(h == m for h, m in res.values()), res


def wait_caught_up(timeout=300):
    """The sidecar's applied_lsn moves only on commits to mirrored tables, so it can sit behind the head by
    unmirrored WAL. Caught up here means: readyz ready, lag_seconds < 1, and heap and mirror counts equal."""
    S = conn(SPORT)
    t0 = time.time()
    rz = {}
    while time.time() - t0 < timeout:
        code, rz = readyz()
        if code == 200 and rz.get("ready") and (rz.get("lag_seconds") or 0) < 1.0:
            eq, res = counts_equal(S)
            if eq:
                set_route(S, "auto")
                return {"caught_up_s": round(time.time() - t0, 1), "readyz": rz, "counts": res}
        time.sleep(2)
    set_route(S, "auto")
    return {"caught_up_s": None, "readyz": rz}


out = open(os.path.join(READ, tag + ".jsonl"), "w", buffering=1)
w = wait_caught_up()
out.write(json.dumps({"event": "caught_up", **{k: v for k, v in w.items() if k != "readyz"},
                      "compaction_backlog": w["readyz"].get("compaction_backlog"),
                      "lag_bytes": w["readyz"].get("lag_bytes")}) + "\n")
json.dump(files(), open(os.path.join(READ, tag + "_files_before.json"), "w"), indent=1)

S = connect_standby()
for name, sql in STMTS:
    ref = None
    for route in routes:
        set_route(S, "heap")
        set_route(S, route)
        runs = []
        for i in range(6):  # i==0 is the warm-up
            r = run_one(S, route, sql, want_explain=(route == "mirror" and i == 1))
            r.update({"stmt": name, "run": i, "warmup": i == 0})
            if route == "heap" and i == 0:
                ref = r["hash"]
            r["equal_heap"] = (r["hash"] == ref) if r["err"] is None and ref is not None else None
            out.write(json.dumps(r) + "\n")
            if i > 0:
                runs.append(r)
        if any(x.get("err") for x in runs):
            print(name, route, "ERRORS:", [x["err"] for x in runs if x.get("err")][:1], flush=True)
        print(name, route, "median_ms", sorted(x["ms"] for x in runs)[2],
              "sides", sorted(set(str(x["side"]) for x in runs)), flush=True)
out.write(json.dumps({"event": "done"}) + "\n")
out.close()
json.dump(files(), open(os.path.join(READ, tag + "_files_after.json"), "w"), indent=1)
print("DONE", tag, flush=True)
