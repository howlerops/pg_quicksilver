#!/usr/bin/env python3 -I
"""The mirror still prunes row groups when a time filter's value is a bound parameter.

A routed statement that filters on the clock (now() - interval ..., folded at plan time) reaches
DuckDB as a value bound at execution, not as a literal written into the statement. If DuckDB stopped
pruning on min/max statistics for such a value, a dashboard over "the last 7 days" of a large table
would read the whole table, and every answer would still be right, so nothing else would notice.

This script needs no cluster: it writes 40 Parquet files of 50,000 rows each, ordered by time
(one row group per file), and asks DuckDB 2.0.1 (the version the mirror runs) for EXPLAIN ANALYZE of
a selective filter in three forms:
  - a literal timestamp;
  - a bound parameter, executed three times with three different values;
  - a control that matches almost every row, which must scan every row group.
It asserts that the parameter form scans the same row groups as the literal, that both scan at most
MAX_SELECTIVE of the 40, and that the control scans all 40. The observable is DuckDB's own
"Row Groups Scanned: n / m" line; it is a count, not a time.

usage: prune_guard.py [--defeat]
  --defeat  wraps the bound-parameter predicate in one DuckDB cannot prune on (the literal is left alone);
            the script must then fail.
            It is how the guard was shown to fail when pruning is lost.
Exit status 1 on any failure. Needs the duckdb Python module at version 2.0.1 (the CI installs it).
"""
import datetime as dt
import os
import re
import shutil
import sys
import tempfile

import duckdb

FILES, ROWS_PER_FILE = 40, 50_000
MAX_SELECTIVE = 2             # row groups the ~1% window may scan, of FILES
CUTOFF = dt.datetime(2026, 11, 28, 15, 13, tzinfo=dt.timezone.utc)   # the last ~1% of the range
CONTROL = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)            # all of it
DEFEAT = "--defeat" in sys.argv[1:]
FAILS = []


def check(ok, msg):
    print(("ok   " if ok else "FAIL ") + msg)
    if not ok:
        FAILS.append(msg)


def write_files(con, d):
    for k in range(FILES):
        con.execute(
            """COPY (SELECT i AS id,
                           TIMESTAMPTZ '2026-01-01 00:00:00+00' + (i::DOUBLE / 2000000.0) * INTERVAL '333 days' AS ts,
                           (i * 7919) %% 10007 AS v
                    FROM range(%d, %d) t(i) ORDER BY i)
                TO '%s/f%02d.parquet' (FORMAT PARQUET, ROW_GROUP_SIZE 65536)"""
            % (k * ROWS_PER_FILE, (k + 1) * ROWS_PER_FILE, d, k))


def scanned(con, sql, params=()):
    """Row groups DuckDB scanned for the statement, from its EXPLAIN ANALYZE."""
    text = "\n".join(r[1] for r in con.execute("EXPLAIN ANALYZE " + sql, list(params)).fetchall())
    m = re.search(r"Row Groups Scanned: (\d+) / (\d+)", text)
    if m is None:
        raise SystemExit("no 'Row Groups Scanned' in the plan:\n" + text)
    return int(m.group(1)), int(m.group(2))


def main():
    d = tempfile.mkdtemp(prefix="prune_guard_")
    try:
        con = duckdb.connect()
        con.execute("SET threads = 2")
        write_files(con, d)
        src = "read_parquet('%s/f*.parquet')" % d
        # the defeat: the parameter form's predicate is wrapped so DuckDB cannot push it down; the literal is not
        wrap = (lambda p: "(%s OR random() < 0)" % p) if DEFEAT else (lambda p: p)
        sel = "SELECT count(*) FROM %s WHERE ts >= TIMESTAMPTZ '2026-11-28 15:13:00+00'" % src
        sel_p = "SELECT count(*) FROM %s WHERE %s" % (src, wrap("ts >= $1"))
        ctl_p = "SELECT count(*) FROM %s WHERE ts >= $1" % src

        lit_n, total = scanned(con, sel)
        check(total == FILES, "the table has %d row groups (%d)" % (FILES, total))
        check(lit_n <= MAX_SELECTIVE, "literal filter scans %d of %d row groups (at most %d)" % (lit_n, total, MAX_SELECTIVE))
        for k in range(3):
            v = CUTOFF - dt.timedelta(hours=k)
            p_n, _ = scanned(con, sel_p, [v])
            check(p_n <= MAX_SELECTIVE, "bound parameter %d scans %d of %d row groups (at most %d)" % (k, p_n, total, MAX_SELECTIVE))
            check(p_n == scanned(con, sel.replace("TIMESTAMPTZ '2026-11-28 15:13:00+00'", "TIMESTAMPTZ '%s'" % v.isoformat()))[0],
                  "bound parameter %d scans as many row groups as the literal with the same value" % k)
        c_n, _ = scanned(con, ctl_p, [CONTROL])
        check(c_n == total, "control (all rows) scans %d of %d row groups: the measurement sees a full scan" % (c_n, total))
    finally:
        shutil.rmtree(d, ignore_errors=True)
    if FAILS:
        print("%d check(s) failed" % len(FAILS))
        sys.exit(1)
    print("pruning with a bound time parameter: intact")


if __name__ == "__main__":
    main()
