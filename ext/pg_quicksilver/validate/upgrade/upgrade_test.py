#!/usr/bin/env python3
"""Upgrading an existing pg_quicksilver "0.1" to 0.2, from each of the three shapes "0.1" has had.

The version string was 0.1 for the first release (history/pg_quicksilver--0.1-first.sql), for the
second (history/...-second.sql) and for the last one (history/...-third.sql), and the install scripts
differ: A has 410 allowlist rows and no sidecar_claims; B has the same rows and sidecar_claims; C has
825 rows and the 'timezone_date' kind. For each shape, and for a database with and without operator
changes, this test:

  1. installs that shape's script as the 0.1 install script (into the server's extension directory,
     which needs write access there) and CREATE EXTENSION pg_quicksilver VERSION '0.1';
  2. checks the shape, and that the library reports the version mismatch in allowlist_problems();
  3. with operator changes: inserts an operator row and deletes one seed row;
  4. ALTER EXTENSION pg_quicksilver UPDATE, then checks: the 0.2 objects exist and belong to the
     extension; the allowlist is the 0.2 seed plus the operator's row minus the deleted seed row; the
     constructs the new seed admits (a CTE, a char(n) comparison) are no longer refused; the version
     mismatch is gone; and the catalog equals a fresh 0.2 database's, the allowlist rows compared
     without the operator's row and the deleted one;
  5. runs the upgrade script again on the upgraded database: no row and no object changes, and the
     deleted seed row does not come back.

    python3 validate/upgrade/upgrade_test.py --port 5580 --sharedir /usr/share/postgresql/17/extension

Needs psycopg and a running server with pg_quicksilver installed (make install), the 0.2 install and
upgrade scripts in --sharedir. It creates and drops databases named qsu_* and a table public.qsu_t in
each of them. No mirror is needed: routing is decided by the allowlist, and
quicksilver.unsafe_constructs() shows what keeps a statement on the heap. Exit status 0 when every
check passes.
"""

import argparse
import os
import shutil
import sys

import psycopg

HERE = os.path.dirname(os.path.abspath(__file__))
EXT = os.path.join(HERE, "..", "..")  # ext/pg_quicksilver
HISTORY = {
    "first": os.path.join(HERE, "history", "pg_quicksilver--0.1-first.sql"),
    "second": os.path.join(HERE, "history", "pg_quicksilver--0.1-second.sql"),
    "third": os.path.join(HERE, "history", "pg_quicksilver--0.1-third.sql"),
}
UPGRADE = os.path.join(EXT, "pg_quicksilver--0.1--0.2.sql")
INSTALL = os.path.join(EXT, "pg_quicksilver--0.2.sql")

# A seed row of 0.1 (all three shapes) that the operator deletes: it must stay deleted.
DELETED = ("feature", "limit")
# An operator's own row: it must survive the upgrade.
OPERATOR = ("aggregate", "sum(smallint)", "operator: mine")
# The seed of 0.2: 410 rows of the first release, 415 more. Seed rows only, the test adds one and removes one.
SEED_0_2 = 825
TIMEZONE_DATE_ROWS = 367

CATALOG_QUERIES = {
    "columns": """SELECT c.relname || ' ' || a.attname || ' ' || format_type(a.atttypid, a.atttypmod) || ' '
                    || a.attnotnull || ' ' || coalesce(pg_get_expr(d.adbin, d.adrelid), '-')
               FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid
               LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
               WHERE c.relnamespace = 'quicksilver'::regnamespace AND c.relkind = 'r' AND a.attnum > 0
                 AND NOT a.attisdropped ORDER BY 1""",
    "constraints": """SELECT conrelid::regclass || ' ' || conname || ' ' || pg_get_constraintdef(oid)
                      FROM pg_constraint WHERE connamespace = 'quicksilver'::regnamespace ORDER BY 1""",
    "indexes": """SELECT pg_get_indexdef(i.indexrelid) FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid
                  WHERE c.relnamespace = 'quicksilver'::regnamespace ORDER BY 1""",
    "triggers": """SELECT tgrelid::regclass || ' ' || tgname || ' ' || pg_get_triggerdef(oid)
                   FROM pg_trigger WHERE NOT tgisinternal AND tgrelid::regclass::text LIKE 'quicksilver.%'
                   ORDER BY 1""",
    "functions": """SELECT p.proname || '(' || pg_get_function_identity_arguments(p.oid) || ') acl='
                      || coalesce(p.proacl::text, '-') || E'\\n' || pg_get_functiondef(p.oid)
                    FROM pg_proc p WHERE p.pronamespace = 'quicksilver'::regnamespace ORDER BY 1""",
    "acls": """SELECT r.relname || ' ' || coalesce(r.relacl::text, '-') FROM pg_class r
               WHERE r.relnamespace = 'quicksilver'::regnamespace ORDER BY 1""",
    # every object the extension owns, described by name (OIDs differ between databases)
    "members": """SELECT pg_describe_object(d.classid, d.objid, d.objsubid) || ' ' || d.deptype::text
                  FROM pg_depend d JOIN pg_extension e ON e.oid = d.refobjid
                  WHERE e.extname = 'pg_quicksilver' AND d.deptype = 'e' ORDER BY 1""",
}

ROWS = """SELECT kind, ident, collation_rule, volatility, options::text, verified_by, coalesce(note, '')
          FROM quicksilver.allowlist ORDER BY 1, 2"""

CTE = "WITH x AS (SELECT 1 AS a) SELECT a FROM x"
CHAR_FILTER = "SELECT n FROM public.qsu_t WHERE c = 'x'"


class Checks:
    def __init__(self):
        self.count = 0
        self.failures = []

    def eq(self, got, want, what):
        self.count += 1
        if got == want:
            print(f"    ok   {what}")
        else:
            print(f"    FAIL {what}")
            if isinstance(got, list) and isinstance(want, list):
                only_got = [x for x in got if x not in want][:5]
                only_want = [x for x in want if x not in got][:5]
                print(f"         got {len(got)} rows, want {len(want)}; only got: {only_got!r}; only want: {only_want!r}")
            else:
                print(f"         got {got!r}, want {want!r}")
            self.failures.append(what)

    def ok(self, cond, what):
        self.eq(bool(cond), True, what)


def connect(args, dbname):
    return psycopg.connect(host=args.host, port=args.port, user=args.user, dbname=dbname, autocommit=True)


def scalar(conn, sql, params=None):
    return conn.execute(sql, params).fetchone()[0]


def rows(conn, sql, params=None):
    return conn.execute(sql, params).fetchall()


def drop_database(args, name):
    with connect(args, "postgres") as admin:
        admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')


def make_database(args, name):
    drop_database(args, name)
    with connect(args, "postgres") as admin:
        admin.execute(f'CREATE DATABASE "{name}"')
    return connect(args, name)


def catalog(conn):
    return {k: rows(conn, q) for k, q in CATALOG_QUERIES.items()}


def allowlist(conn):
    return rows(conn, ROWS)


def problems(conn):
    return [p for (p,) in rows(conn, "SELECT * FROM quicksilver.allowlist_problems()")]


def refused(conn, sql):
    """The constructs that keep the statement on the heap. A heap table is one too ('relation'),
    so only the others are looked at."""
    return rows(conn, "SELECT kind, ident FROM quicksilver.unsafe_constructs(%s) WHERE kind <> 'relation'", (sql,))


def strip_psql_meta(sql):
    """The upgrade script opens with a psql \\echo and \\quit, which only psql understands."""
    return "\n".join(line for line in sql.splitlines() if not line.startswith("\\"))


def create_with_shape(args, shape, dbname):
    """A database whose pg_quicksilver is the given 0.1 shape. The shape's script is the extension's
    0.1 install script only while CREATE EXTENSION reads it."""
    dst = os.path.join(args.sharedir, "pg_quicksilver--0.1.sql")
    shutil.copyfile(HISTORY[shape], dst)
    try:
        conn = make_database(args, dbname)
        conn.execute("CREATE EXTENSION pg_quicksilver VERSION '0.1'")
    finally:
        os.remove(dst)
    conn.execute("CREATE TABLE public.qsu_t (c char(3), n integer)")
    return conn


def check_before(c, conn, shape, label):
    expect = {
        "first": {"rows": 410, "sidecar": False, "tzdate": False, "cte_refused": True},
        "second": {"rows": 410, "sidecar": True, "tzdate": False, "cte_refused": True},
        "third": {"rows": 825, "sidecar": True, "tzdate": True, "cte_refused": False},
    }[shape]
    c.eq(scalar(conn, "SELECT extversion FROM pg_extension WHERE extname = 'pg_quicksilver'"), "0.1",
         f"{label}: installed as 0.1")
    c.eq(scalar(conn, "SELECT count(*) FROM quicksilver.allowlist"), expect["rows"],
         f"{label}: {expect['rows']} allowlist rows")
    c.eq(scalar(conn, "SELECT to_regclass('quicksilver.sidecar_claims') IS NOT NULL"), expect["sidecar"],
         f"{label}: sidecar_claims present is {expect['sidecar']}")
    c.eq(scalar(conn, """SELECT pg_get_constraintdef(oid) LIKE '%timezone_date%' FROM pg_constraint
                         WHERE conrelid = 'quicksilver.allowlist'::regclass AND conname = 'allowlist_kind_check'"""),
         expect["tzdate"], f"{label}: the kind constraint admits timezone_date is {expect['tzdate']}")
    c.ok(any("extension SQL is 0.1, this library is 0.2" in p for p in problems(conn)),
         f"{label}: allowlist_problems() names the version mismatch")
    c.eq(bool(refused(conn, CTE)), expect["cte_refused"], f"{label}: a CTE is refused is {expect['cte_refused']}")
    c.eq(bool(refused(conn, CHAR_FILTER)), shape != "third",
         f"{label}: a char(n) comparison is refused is {shape != 'third'}")


def run_upgrade(c, conn, label):
    conn.execute("ALTER EXTENSION pg_quicksilver UPDATE")
    c.eq(scalar(conn, "SELECT extversion FROM pg_extension WHERE extname = 'pg_quicksilver'"), "0.2",
         f"{label}: now 0.2")
    c.ok(scalar(conn, """SELECT to_regclass('quicksilver.sidecar_claims') IS NOT NULL
                         AND to_regprocedure('quicksilver.duck_recycles()') IS NOT NULL
                         AND to_regprocedure('quicksilver.decision_work()') IS NOT NULL"""),
         f"{label}: the 0.2 objects exist")
    # report_starting is created by the upgrade script only when missing: it must exist, belong to
    # the extension, and be closed to PUBLIC as in a fresh install
    c.ok(scalar(conn, """SELECT to_regprocedure('quicksilver.report_starting(regclass)') IS NOT NULL
                         AND EXISTS (SELECT 1 FROM pg_depend d JOIN pg_extension e ON e.oid = d.refobjid
                                     WHERE e.extname = 'pg_quicksilver' AND d.deptype = 'e' AND d.classid = 'pg_proc'::regclass
                                       AND d.objid = to_regprocedure('quicksilver.report_starting(regclass)')::oid)
                         AND NOT has_function_privilege('public', 'quicksilver.report_starting(regclass)', 'EXECUTE')"""),
         f"{label}: report_starting exists, is a member of the extension, PUBLIC has no EXECUTE")
    c.eq(problems(conn), [], f"{label}: no allowlist problems after the upgrade")
    # the shipped keys, and the dump condition that leaves them out of a pg_dump (skew_test.py case 3)
    c.eq(scalar(conn, "SELECT count(*) FROM quicksilver.allowlist_shipped"), SEED_0_2,
         f"{label}: allowlist_shipped lists the {SEED_0_2} shipped keys")
    c.ok(scalar(conn, """SELECT count(*) = 1 FROM pg_extension e, unnest(e.extconfig, e.extcondition) AS x(reloid, cond)
                         WHERE e.extname = 'pg_quicksilver' AND x.reloid = 'quicksilver.allowlist'::regclass
                           AND x.cond LIKE '%allowlist_shipped%'"""),
         f"{label}: the allowlist's dump condition leaves the shipped rows out")
    c.eq(scalar(conn, "SELECT count(*) FROM quicksilver.allowlist WHERE kind = 'timezone_date'"), TIMEZONE_DATE_ROWS,
         f"{label}: {TIMEZONE_DATE_ROWS} timezone_date rows")
    c.eq(refused(conn, CTE), [], f"{label}: a CTE is not refused after the upgrade")
    c.eq(refused(conn, CHAR_FILTER), [], f"{label}: a char(n) comparison is not refused after the upgrade")


def check_operator_rows(c, conn, label, before):
    after = allowlist(conn)
    kept = [r for r in after if r[5] == OPERATOR[2]]
    c.eq(len(kept), 1, f"{label}: the operator's row is kept")
    c.eq(scalar(conn, "SELECT count(*) FROM quicksilver.allowlist WHERE kind = %s AND ident = %s", DELETED), 0,
         f"{label}: the deleted seed row stays deleted")
    c.eq(len(after), SEED_0_2, f"{label}: {SEED_0_2} rows = the 0.2 seed - 1 deleted + 1 operator")
    gone = [r for r in before if r not in after]
    c.eq(gone, [], f"{label}: no row the operator had is gone")


def check_rerun(c, conn, label):
    """The upgrade script run again changes nothing: the idempotence of a shape that is already 0.2."""
    before_rows = allowlist(conn)
    before_cat = catalog(conn)
    # ALTER EXTENSION substitutes the library path (the module_pathname of the control file)
    script = strip_psql_meta(open(UPGRADE, encoding="utf-8").read()).replace("MODULE_PATHNAME", "$libdir/pg_quicksilver")
    conn.execute("BEGIN")
    conn.execute(script)
    conn.execute("COMMIT")
    c.eq(allowlist(conn), before_rows, f"{label}: the upgrade script again changes no allowlist row")
    c.eq(catalog(conn), before_cat, f"{label}: the upgrade script again changes no object")


def check_fresh(c, args, conn, label, operated):
    fresh = make_database(args, "qsu_fresh")
    fresh.execute("CREATE EXTENSION pg_quicksilver")
    fc, uc = catalog(fresh), catalog(conn)
    for k in CATALOG_QUERIES:
        c.eq(uc[k], fc[k], f"{label}: {k} equal to a fresh 0.2")
    c.eq(scalar(conn, "SELECT count(*) FROM quicksilver.allowlist_shipped"),
         scalar(fresh, "SELECT count(*) FROM quicksilver.allowlist_shipped"), f"{label}: allowlist_shipped equal in size to a fresh 0.2")
    c.eq(rows(conn, "SELECT kind, ident FROM quicksilver.allowlist_shipped ORDER BY 1, 2"),
         rows(fresh, "SELECT kind, ident FROM quicksilver.allowlist_shipped ORDER BY 1, 2"),
         f"{label}: allowlist_shipped equal to a fresh 0.2's")
    fdata = allowlist(fresh)
    udata = allowlist(conn)
    if operated:
        fdata = [r for r in fdata if (r[0], r[1]) != DELETED]
        udata = [r for r in udata if r[5] != OPERATOR[2]]
    c.eq(udata, fdata, f"{label}: allowlist equal to a fresh 0.2 (less the operator's and the deleted row)")
    fresh.close()


def run(args, c, shape, operated):
    label = f"{shape}/{'operated' if operated else 'clean'}"
    print(f"== {label}")
    dbname = f"qsu_{shape}_{'op' if operated else 'clean'}"
    conn = create_with_shape(args, shape, dbname)
    check_before(c, conn, shape, label)
    if operated:
        conn.execute("INSERT INTO quicksilver.allowlist (kind, ident, options, verified_by) VALUES (%s, %s, '{}', %s)",
                     OPERATOR)
        conn.execute("DELETE FROM quicksilver.allowlist WHERE kind = %s AND ident = %s", DELETED)
    before = allowlist(conn)
    run_upgrade(c, conn, label)
    if operated:
        check_operator_rows(c, conn, label, before)
    else:
        gone = [r for r in before if r not in allowlist(conn)]
        c.eq(gone, [], f"{label}: no row the 0.1 had is changed or removed by the upgrade")
    check_fresh(c, args, conn, label, operated)
    check_rerun(c, conn, label)
    conn.close()
    if args.drop:
        drop_database(args, dbname)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--host", default="/tmp")
    ap.add_argument("--port", type=int, default=5432)
    ap.add_argument("--user", default="postgres")
    ap.add_argument("--sharedir", required=True, help="the server's share/extension directory")
    ap.add_argument("--keep", dest="drop", action="store_false", help="keep the qsu_* databases")
    args = ap.parse_args()

    c = Checks()
    c.ok(os.path.exists(INSTALL), "the 0.2 install script is in the repository")
    c.ok(os.path.exists(UPGRADE), "the 0.1 to 0.2 upgrade script is in the repository")
    for shape in ("first", "second", "third"):
        for operated in (False, True):
            run(args, c, shape, operated)
    if args.drop:
        drop_database(args, "qsu_fresh")
    print(f"{c.count} checks, {len(c.failures)} failed")
    for f in c.failures:
        print(f"  failed: {f}")
    return 1 if c.failures else 0


if __name__ == "__main__":
    sys.exit(main())
