#!/usr/bin/env python3
"""Per-zone proof that timestamptz(date) agrees in PostgreSQL and DuckDB.

A date becomes a timestamptz at its local midnight in the session TimeZone (PostgreSQL's
date-to-timestamptz cast, and the implicit cast under date_trunc('month', a date) or a comparison
of a date with a timestamptz). The router admits that cast only in a zone this proof admits.

For every zone in pg_timezone_names, on a live primary with pg_duckdb:

  1. SET TimeZone in PostgreSQL; pg_duckdb's GUC hook sets DuckDB's TimeZone to the same name,
     which is read back from DuckDB. A zone either side refuses is denied, with the message.
  2. Every calendar day from 1850-01-01 to 2200-12-31 (the grid tz_check.py samples instants
     from), converted to a timestamptz in PostgreSQL and in DuckDB (CAST(date AS TIMESTAMPTZ)),
     compared as integer microseconds since the epoch.

A zone is admitted only if every day agrees and DuckDB's TimeZone reads back as PostgreSQL's.
The conversion of a date depends on the offsets in force at its local midnight, and those change
only at transitions, so a daily grid over the range covers every transition in it with the days
either side. Days outside the range are NOT proven: the router admits the cast for the zone and
does not look at the data. That is the same bound tz_check.py states for instants.

Writes validate/results/tz_date.tsv (one row per zone, with the reason for a denial) and, with
--extension FILE, rewrites the generated block of the extension script between the BEGIN and END
markers below.

    python3 validate/tz_date.py --port 8410 --extension pg_quicksilver--0.1.sql
"""
import argparse
import os
import sys

import psycopg

HERE = os.path.dirname(os.path.abspath(__file__))
BEGIN = '-- BEGIN time zones, dates (validate/tz_date.py)'
END = '-- END time zones, dates'
FIRST = '1850-01-01'
LAST = '2200-12-31'


def day_count():
    import datetime as dt
    a = dt.date.fromisoformat(FIRST)
    b = dt.date.fromisoformat(LAST)
    return (b - a).days  # the last offset: generate_series(0, n) covers FIRST..LAST inclusive


def prove(cur, zone):
    """Returns (days, differing, first differing day or None, duckdb_zone)."""
    n = day_count()
    cur.execute("SELECT set_config('TimeZone', %s, false)", (zone,))
    cur.execute("SELECT current_setting('TimeZone')")
    pg_zone = cur.fetchone()[0]
    cur.execute("DROP TABLE IF EXISTS tzd_pg")
    cur.execute(
        "CREATE TEMP TABLE tzd_pg AS "
        "SELECT x.d::text AS dd, (extract(epoch FROM (x.d::date)::timestamptz) * 1000000)::bigint AS us "
        "FROM (SELECT (%s::date + g) AS d FROM generate_series(0, %s) g) x",
        (FIRST, n))
    cur.execute(
        "SELECT r['tz'] FROM duckdb.query($$ SELECT current_setting('TimeZone') AS tz $$) r")
    duck_zone = cur.fetchone()[0]
    if duck_zone != pg_zone:
        return None, None, None, duck_zone
    cur.execute("DROP TABLE IF EXISTS tzd_duck")
    cur.execute(
        "CREATE TEMP TABLE tzd_duck AS "
        "SELECT r['dd'] AS dd, r['us']::bigint AS us FROM duckdb.query($$ "
        "SELECT strftime(d, '%%Y-%%m-%%d') AS dd, epoch_us(CAST(d AS TIMESTAMPTZ))::BIGINT AS us "
        "FROM range(DATE '%s', DATE '%s' + INTERVAL 1 DAY, INTERVAL 1 DAY) t(d) $$) r" % (FIRST, LAST))
    cur.execute(
        "SELECT count(*), count(*) FILTER (WHERE p.us IS DISTINCT FROM q.us), "
        "  min(p.dd) FILTER (WHERE p.us IS DISTINCT FROM q.us) "
        "FROM tzd_pg p LEFT JOIN tzd_duck q ON q.dd = p.dd")
    days, differ, first = cur.fetchone()
    cur.execute("SELECT count(*) FROM tzd_duck")
    duck_rows = cur.fetchone()[0]
    if duck_rows != days:
        differ = max(differ, 1)
    return days, differ, first, duck_zone


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--port', type=int, default=8410)
    ap.add_argument('--host', default='/tmp')
    ap.add_argument('--user', default='postgres')
    ap.add_argument('--db', default='app')
    ap.add_argument('--extension', help='rewrite the generated block of this extension script')
    ap.add_argument('--zones', help='comma-separated zones (default: every zone in pg_timezone_names)')
    ap.add_argument('--from-results', action='store_true',
                    help='do not prove: read validate/results/tz_date.tsv (the last full run) and write the block')
    args = ap.parse_args()

    if args.from_results:
        # the recorded run: its rows are the proof's output; only the extension block is written from them
        rows = []
        with open(os.path.join(HERE, 'results', 'tz_date.tsv')) as f:
            next(f)
            for line in f:
                zone, ok, days, differ, why = (line.rstrip('\n').split('\t') + [''])[:5]
                rows.append((zone, ok == 'yes', days or None, differ or None, why))
        return emit(rows, args)

    conn = psycopg.connect(host=args.host, port=args.port, user=args.user, dbname=args.db, autocommit=True)
    cur = conn.cursor()
    if args.zones:
        zones = args.zones.split(',')
    else:
        cur.execute("SELECT name FROM pg_timezone_names ORDER BY name")
        zones = [r[0] for r in cur.fetchall()]

    rows = []
    for zone in zones:
        try:
            days, differ, first, duck_zone = prove(cur, zone)
        except psycopg.Error as e:
            rows.append((zone, False, None, None, 'PostgreSQL or pg_duckdb rejects the zone: %s'
                         % str(e).splitlines()[0]))
            cur.execute("SET TimeZone = 'UTC'")
            continue
        if days is None:
            rows.append((zone, False, None, None, "DuckDB's TimeZone reads back as '%s'" % duck_zone))
        elif differ:
            rows.append((zone, False, days, differ, 'differs from %s on %d days; first %s'
                         % (FIRST, differ, first)))
        else:
            rows.append((zone, True, days, 0, 'every day %s..%s agrees' % (FIRST, LAST)))
    cur.execute("SET TimeZone = 'UTC'")
    out = os.path.join(HERE, 'results', 'tz_date.tsv')
    os.makedirs(os.path.dirname(out), exist_ok=True)
    with open(out, 'w') as f:
        f.write('zone\tadmitted\tdays\tdiffer\treason\n')
        for zone, ok, days, differ, why in rows:
            f.write('%s\t%s\t%s\t%s\t%s\n' % (zone, 'yes' if ok else 'no', days if days is not None else '',
                                            differ if differ is not None else '', why))
    return emit(rows, args)


def emit(rows, args):
    admitted = [r[0] for r in rows if r[1]]
    print('zones %d admitted %d denied %d' % (len(rows), len(admitted), len(rows) - len(admitted)))
    if args.extension:
        lines = [BEGIN,
                 '-- Generated by validate/tz_date.py: do not edit by hand. Each zone was compared with the',
                 '-- date-to-timestamptz cast in PostgreSQL and DuckDB on every day %s..%s; see' % (FIRST, LAST),
                 '-- validate/results/tz_date.tsv for the zones denied, and why.',
                 'INSERT INTO quicksilver.allowlist (kind, ident, collation_rule, options, verified_by) VALUES']
        body = []
        for zone in admitted:
            body.append("  ('timezone_date', '%s', 'none', '{}', "
                        "'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)')"
                        % zone.replace("'", "''"))
        if body:
            lines.append(',\n'.join(body) + ';')
        else:
            lines[-1] = lines[-1].replace(' VALUES', '')
            lines.append("SELECT 1 WHERE false;")
        lines.append(END)
        block = '\n'.join(lines) + '\n'
        text = open(args.extension).read()
        if BEGIN in text:
            head, rest = text.split(BEGIN, 1)
            _, tail = rest.split(END, 1)
            text = head + block + tail.lstrip('\n')
        elif '-- END time zones\n' in text:
            head, tail = text.split('-- END time zones\n', 1)
            text = head + '-- END time zones\n\n' + block + tail.lstrip('\n')
        else:
            text = text.rstrip('\n') + '\n\n' + block
        open(args.extension, 'w').write(text)
        print('rewrote the generated block of %s (%d zones)' % (args.extension, len(admitted)))
    return 0


if __name__ == '__main__':
    sys.exit(main())
