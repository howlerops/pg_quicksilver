"""Dashboard statements d1..d8 (two statements in d2 are measured separately), run on the standby.

run_one(conn, route, sql) sets quicksilver.route, times one execution (client side, fetchall included),
then reads quicksilver.last_decision() for the side that answered and the reason/detail.
For a forced (route=mirror) run that the mirror did not answer, the EXPLAIN VERBOSE Quicksilver lines are kept too.
"""
import glob, hashlib, os, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/fan/crm2/work")
from h import conn, SPORT, PPORT  # noqa: E402

DASH = "/var/lib/postgresql/crm/dash"


def load_stmts():
    out = []
    for f in sorted(glob.glob(DASH + "/d*.sql")):
        base = os.path.basename(f)[:2]  # d1..d8
        parts = [p.strip() for p in open(f).read().split(";\n")]
        parts = [p.rstrip(";").strip() for p in parts if p.strip()]
        multi = len(parts) > 1
        for i, p in enumerate(parts, 1):
            name = f"{base}.{i}" if multi else base
            out.append((name, p))
    return out


STMTS = load_stmts()


def set_route(c, route):
    c.execute(f"SET quicksilver.route = '{route}'")


def run_one(c, route, sql, want_explain=False):
    set_route(c, route)
    t = time.perf_counter()
    err = None
    rows = None
    try:
        rows = c.execute(sql).fetchall()
    except Exception as e:  # refusal surfaced as an error is part of the result
        err = str(e).strip()[:400]
    ms = (time.perf_counter() - t) * 1000.0
    side = reason = detail = None
    if err is None:
        side, reason, detail = c.execute(
            "SELECT side, reason, left(detail, 600) FROM quicksilver.last_decision()").fetchone()
    res = {"route": route, "ms": round(ms, 2), "side": side, "reason": reason, "detail": detail,
           "err": err, "nrows": None if rows is None else len(rows),
           "hash": None if rows is None else hashlib.sha1(repr(rows).encode()).hexdigest()[:12]}
    if want_explain and err is None and side != "mirror":
        try:
            plan = [r[0] for r in c.execute("EXPLAIN (VERBOSE) " + sql).fetchall()]
            res["explain_quicksilver"] = [p.strip()[:600] for p in plan if "uicksilver" in p]
        except Exception as e:
            res["explain_quicksilver"] = ["EXPLAIN error: " + str(e).strip()[:300]]
    return res


def median(xs):
    xs = sorted(x for x in xs if x is not None)
    if not xs:
        return None
    n = len(xs)
    return xs[n // 2] if n % 2 else (xs[n // 2 - 1] + xs[n // 2]) / 2


def connect_standby():
    return conn(SPORT)
