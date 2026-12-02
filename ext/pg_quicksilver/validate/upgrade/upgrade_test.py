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

With operator changes, it also changes a seed row (count()) before the upgrade, and checks what the
upgrade does with it: the change is kept, and a dump of the upgraded database carries the operator's row,
the changed seed row and the deleted seed row (allowlist_deleted), and no other seed row. An unchanged
upgraded database dumps no seed row. Each shape's upgraded dump condition and its allowlist_shipped
(with the md5 of each shipped row) equal a fresh 0.2's.

Last, check_restore_triggers: on a fresh 0.2 database, the allowlist's restore and maintenance triggers,
in one session (a deletion is recorded; a re-added row forgets it; an insert under a shipped key the table
holds replaces that row; TRUNCATE records every shipped key; a duplicate of an operator's own key is still
refused).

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
#   A seed row of 0.1 that the operator changes: its change must survive the upgrade, and a dump must carry it.
MODIFIED = ("aggregate", "count()")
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
    # the dump conditions of the extension's configuration tables (pg_dump applies them)
    "config": """SELECT x.reloid::regclass || ' ' || x.cond FROM pg_catalog.pg_extension e,
                   unnest(e.extconfig, e.extcondition) AS x(reloid, cond)
                 WHERE e.extname = 'pg_quicksilver' ORDER BY 1""",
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
                           AND x.cond = 'WHERE false'"""),
         f"{label}: the allowlist's dump condition selects no row (its changes are in allowlist_override)")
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
    # the upgrade does not overwrite a seed row the operator changed (its ON CONFLICT DO NOTHING keeps it)
    c.eq(scalar(conn, "SELECT collation_rule FROM quicksilver.allowlist WHERE kind = %s AND ident = %s", MODIFIED),
         "any", f"{label}: the operator's change to a seed row is kept")
    gone = [r for r in before if r not in after]
    c.eq(gone, [], f"{label}: no row the operator had is gone")


def rows_or_none(conn, sql, params=None):
    """The rows of sql, or None when a table or a column it reads does not exist (a database of an older
    release): the check that reads it fails, and the others still run."""
    try:
        return rows(conn, sql, params)
    except (psycopg.errors.UndefinedTable, psycopg.errors.UndefinedColumn):
        return None


def dump_selection(conn, table):
    """The keys of table that a pg_dump carries: the extension's dump condition for it, applied the way
    pg_dump applies it (the condition is text after the table's name, as in the extension's scripts)."""
    cond = scalar(conn, """SELECT coalesce(max(x.cond), '') FROM pg_catalog.pg_extension e,
                           unnest(e.extconfig, e.extcondition) AS x(reloid, cond)
                           WHERE e.extname = 'pg_quicksilver' AND x.reloid = to_regclass(%s)""", (table,))
    return rows_or_none(conn, f"SELECT kind, ident FROM {table} {cond} ORDER BY 1, 2")


def check_dump(c, conn, label, operated):
    """What a dump of the upgraded database carries of the allowlist and of the deleted keys."""
    carried = dump_selection(conn, "quicksilver.allowlist_override")
    deleted = dump_selection(conn, "quicksilver.allowlist_deleted")
    c.eq(dump_selection(conn, "quicksilver.allowlist"), [], f"{label}: the allowlist itself dumps no row")
    if operated:
        c.eq(carried, sorted([OPERATOR[:2], MODIFIED]),
             f"{label}: a dump carries the operator's row and the changed seed row, and no other seed row")
        c.eq(deleted, [DELETED], f"{label}: a dump carries the seed row the operator deleted")
    else:
        c.eq(carried, [], f"{label}: a dump carries no seed row of an unchanged upgraded database")
        c.eq(deleted, [], f"{label}: a dump carries no deleted seed row of an unchanged upgraded database")


def check_rerun(c, conn, label):
    """The upgrade script run again changes nothing: the idempotence of a shape that is already 0.2."""
    before_rows = allowlist(conn)
    before_cat = catalog(conn)
    before_shipped = rows_or_none(conn, "SELECT kind, ident, shipped_md5 FROM quicksilver.allowlist_shipped ORDER BY 1, 2")
    before_deleted = rows_or_none(conn, "SELECT kind, ident FROM quicksilver.allowlist_deleted ORDER BY 1, 2")
    # ALTER EXTENSION substitutes the library path (the module_pathname of the control file)
    script = strip_psql_meta(open(UPGRADE, encoding="utf-8").read()).replace("MODULE_PATHNAME", "$libdir/pg_quicksilver")
    conn.execute("BEGIN")
    conn.execute(script)
    conn.execute("COMMIT")
    c.eq(allowlist(conn), before_rows, f"{label}: the upgrade script again changes no allowlist row")
    c.eq(catalog(conn), before_cat, f"{label}: the upgrade script again changes no object")
    c.ok(before_shipped is not None and before_shipped == rows_or_none(
            conn, "SELECT kind, ident, shipped_md5 FROM quicksilver.allowlist_shipped ORDER BY 1, 2"),
         f"{label}: the upgrade script again changes no shipped key or md5")
    c.ok(before_deleted is not None and before_deleted == rows_or_none(
            conn, "SELECT kind, ident FROM quicksilver.allowlist_deleted ORDER BY 1, 2"),
         f"{label}: the upgrade script again records no deletion, and forgets none")


def check_fresh(c, args, conn, label, operated):
    fresh = make_database(args, "qsu_fresh")
    fresh.execute("CREATE EXTENSION pg_quicksilver")
    fc, uc = catalog(fresh), catalog(conn)
    for k in CATALOG_QUERIES:
        c.eq(uc[k], fc[k], f"{label}: {k} equal to a fresh 0.2")
    c.eq(scalar(conn, "SELECT count(*) FROM quicksilver.allowlist_shipped"),
         scalar(fresh, "SELECT count(*) FROM quicksilver.allowlist_shipped"), f"{label}: allowlist_shipped equal in size to a fresh 0.2")
    shipped_sql = "SELECT kind, ident, shipped_md5 FROM quicksilver.allowlist_shipped ORDER BY 1, 2"
    c.ok(rows_or_none(conn, shipped_sql) == rows_or_none(fresh, shipped_sql) and rows_or_none(fresh, shipped_sql),
         f"{label}: allowlist_shipped equal to a fresh 0.2's, md5 included")
    fdata = allowlist(fresh)
    udata = allowlist(conn)
    if operated:
        fdata = [r for r in fdata if (r[0], r[1]) not in (DELETED, MODIFIED)]
        udata = [r for r in udata if r[5] != OPERATOR[2] and (r[0], r[1]) != MODIFIED]
    c.eq(udata, fdata, f"{label}: allowlist equal to a fresh 0.2 (less the operator's, the deleted and the changed row)")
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
        conn.execute("UPDATE quicksilver.allowlist SET collation_rule = 'any' WHERE kind = %s AND ident = %s", MODIFIED)
    before = allowlist(conn)
    run_upgrade(c, conn, label)
    if operated:
        check_operator_rows(c, conn, label, before)
    else:
        gone = [r for r in before if r not in allowlist(conn)]
        c.eq(gone, [], f"{label}: no row the 0.1 had is changed or removed by the upgrade")
    check_dump(c, conn, label, operated)
    check_fresh(c, args, conn, label, operated)
    check_rerun(c, conn, label)
    conn.close()
    if args.drop:
        drop_database(args, dbname)


INSERT_ROW = """INSERT INTO quicksilver.allowlist (kind, ident, collation_rule, volatility, options, verified_by, note)
                VALUES (%s, %s, %s, %s, %s, %s, %s)"""
DELETE_ROW = "DELETE FROM quicksilver.allowlist WHERE kind = %s AND ident = %s"
LIMIT_SQL = "SELECT 1 AS a ORDER BY 1 LIMIT 1"  # the construct 'limit' alone (LIMIT without ORDER BY is another key)


def count_or_none(conn, sql):
    """A count, or None when the table does not exist."""
    r = rows_or_none(conn, sql)
    return None if r is None else r[0][0]


def step(c, what, fn):
    """fn(), or a failed check when it raises (a database without the object, for one)."""
    try:
        return fn()
    except psycopg.Error as e:
        c.ok(False, f"{what} (raised {type(e).__name__}: {str(e).splitlines()[0]})")
        return None


def check_restore_triggers(c, args):
    """The allowlist's restore and maintenance triggers (pg_quicksilver--0.2.sql, allowlist_shipped),
    on a fresh 0.2 database, in one session. The triggers make changes to the allowlist themselves, and
    this session must read them at once (allowlist_changed fires for the statements the triggers run)."""
    label = "triggers"
    print(f"== {label}")
    conn = make_database(args, "qsu_trig")
    try:
        conn.execute("CREATE EXTENSION pg_quicksilver")
        seed = conn.execute("SELECT kind, ident, collation_rule, volatility, options, verified_by, note "
                            "FROM quicksilver.allowlist WHERE kind = %s AND ident = %s", DELETED).fetchone()
        c.eq(refused(conn, LIMIT_SQL), [], f"{label}: the seed covers LIMIT")
        # the operator deletes a shipped row: it is recorded, and this session stops routing it
        step(c, f"{label}: a deletion of a shipped row", lambda: conn.execute(DELETE_ROW, DELETED))
        c.eq(rows_or_none(conn, "SELECT kind, ident FROM quicksilver.allowlist_deleted"), [DELETED],
             f"{label}: the deletion is recorded in allowlist_deleted, and nothing else is")
        c.eq(refused(conn, LIMIT_SQL), [DELETED], f"{label}: the session reads the allowlist without the row")
        # an insert under the deleted key is an ordinary insert: the row returns and the deletion is forgotten
        step(c, f"{label}: re-adding the deleted row", lambda: conn.execute(INSERT_ROW, seed))
        c.eq(count_or_none(conn, "SELECT count(*) FROM quicksilver.allowlist_deleted"), 0,
             f"{label}: the re-added row is no longer recorded as deleted")
        c.eq(refused(conn, LIMIT_SQL), [], f"{label}: the session reads the re-added row")
        # an insert under a shipped key the table holds is refused, and ON CONFLICT DO NOTHING keeps the row:
        # the operator's meaning of INSERT is unchanged (a restore goes through allowlist_override instead)
        replaced = seed[:5] + ("operator: replaced", "n")
        try:
            conn.execute(INSERT_ROW, replaced)
            refused_insert = False
        except psycopg.errors.UniqueViolation:
            refused_insert = True
        c.ok(refused_insert, f"{label}: a plain insert under a shipped key the table holds is refused")
        conn.execute(INSERT_ROW + " ON CONFLICT (kind, ident) DO NOTHING", replaced)
        c.eq(rows_or_none(conn, "SELECT verified_by, note FROM quicksilver.allowlist WHERE kind = 'feature' AND ident = 'limit'"),
             [(seed[5], None)], f"{label}: ON CONFLICT DO NOTHING keeps the row it holds")
        # a restore writes an override: the seeded row takes its values, and it is recorded as a change
        step(c, f"{label}: an override of a shipped row", lambda: conn.execute(
            "INSERT INTO quicksilver.allowlist_override VALUES (%s, %s, %s, %s, %s, %s, %s)", replaced[:2] + replaced[2:]))
        c.eq(rows_or_none(conn, "SELECT verified_by, note FROM quicksilver.allowlist WHERE kind = 'feature' AND ident = 'limit'"),
             [("operator: replaced", "n")], f"{label}: the override replaces the row it holds")
        c.eq(rows_or_none(conn, "SELECT kind, ident FROM quicksilver.allowlist_override"), [DELETED],
             f"{label}: the row is recorded in allowlist_override")
        # an operator's own key is not shipped: a duplicate of it is still an error
        operator_row = ("aggregate", "sum(smallint)", "none", "immutable", [], "operator: mine", None)
        step(c, f"{label}: an operator's row", lambda: conn.execute(INSERT_ROW, operator_row))
        try:
            conn.execute(INSERT_ROW, operator_row)
            duplicate_refused = False
        except psycopg.errors.UniqueViolation:
            duplicate_refused = True
        c.ok(duplicate_refused, f"{label}: a duplicate of an operator's own key is still refused")
        # TRUNCATE deletes every shipped key: all 825 are recorded (the operator's row is not shipped)
        step(c, f"{label}: TRUNCATE", lambda: conn.execute("TRUNCATE quicksilver.allowlist"))
        c.eq(count_or_none(conn, "SELECT count(*) FROM quicksilver.allowlist_deleted"), SEED_0_2,
             f"{label}: TRUNCATE records every shipped key as deleted")
    finally:
        conn.close()
        drop_database(args, "qsu_trig")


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
    check_restore_triggers(c, args)
    if args.drop:
        drop_database(args, "qsu_fresh")
    print(f"{c.count} checks, {len(c.failures)} failed")
    for f in c.failures:
        print(f"  failed: {f}")
    return 1 if c.failures else 0


if __name__ == "__main__":
    sys.exit(main())
