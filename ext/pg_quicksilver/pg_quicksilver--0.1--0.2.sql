-- pg_quicksilver 0.1 -> 0.2: ALTER EXTENSION pg_quicksilver UPDATE
\echo Use "ALTER EXTENSION pg_quicksilver UPDATE" to load this file. \quit

-- What this script does, and what it does not (docs/16, "Upgrading the allowlist").
--
-- A database can hold any of three shapes of "0.1", because the version string
-- did not change between the releases:
--   A  the first release (commit cc6a744): 410 allowlist rows, no sidecar_claims table
--   B  the second release (commit 1f20391): the same 410 rows, plus sidecar_claims,
--      quicksilver.duck_recycles(), quicksilver.decision_work() and quicksilver.report_starting()
--   C  the last release, and any database created from the current 0.1 script: B's
--      objects, and 825 rows: the 410 of A and the 415 that 0.2 adds, whose kind list
--      also admits 'timezone_date'
-- This script takes any of them to 0.2 and is idempotent on each. It never changes an
-- operator's rows, privileges or settings, and it never re-adds a seed row that is
-- not new in 0.2: a row the operator deleted stays deleted.
--
-- The rule for seed rows, and for the next release, is this:
--   * a release's install script seeds the whole seed; its upgrade script inserts only
--     the rows that release ADDS (the VALUES list below), with ON CONFLICT DO NOTHING,
--     so an operator's row with the same key is kept as it is;
--   * a row the release CHANGES is updated only where it still holds the previous
--     release's value (a compare-and-set), so an operator's change is kept;
--   * a row the release REMOVES is deleted only if it still holds the previous value.
-- Nothing in 0.2 changes or removes a seed row, so there is no such statement here.
-- The upgrade adds no table column and no privilege: the grants and revokes an operator
-- made are not touched.
--
-- Locks: the kind constraint is replaced, which takes ACCESS EXCLUSIVE on
-- quicksilver.allowlist until this script's transaction ends (about 150 ms here, measured by
-- validate/upgrade/lock_probe.py). Nothing waits for it: a backend that has to load the registry
-- takes its lock without waiting and answers from the heap meanwhile, and a backend that already has
-- the registry keeps it until the commit. ALTER EXTENSION itself does wait for an open transaction that
-- has read the allowlist (a routed read holds that lock until its transaction ends; PostgreSQL's lock
-- queue, not measured here): set lock_timeout before it and retry.

-- ---------------------------------------------------------------- the mirror role
-- As in the install script: created only if absent, cluster-wide.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'quicksilver_mirror_reader') THEN
        CREATE ROLE quicksilver_mirror_reader NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION;
    END IF;
END
$$;

-- ---------------------------------------------------------------- the kind list, and the rows 0.2 adds
-- Shape C already has the new kind list and the new rows: there is nothing to do.
-- Shapes A and B get both. The kind list is replaced first, so that the rows that use
-- 'timezone_date' satisfy it when they are inserted.
DO $upgrade$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint c
                   WHERE c.conrelid = 'quicksilver.allowlist'::regclass
                     AND c.conname = 'allowlist_kind_check'
                     AND pg_catalog.pg_get_constraintdef(c.oid) LIKE '%timezone_date%') THEN
        ALTER TABLE quicksilver.allowlist DROP CONSTRAINT allowlist_kind_check;
        ALTER TABLE quicksilver.allowlist ADD CONSTRAINT allowlist_kind_check CHECK (kind IN
            ('type','operator','function','aggregate','window','cast','node','feature','timezone','timezone_date'));

        INSERT INTO quicksilver.allowlist (kind, ident, collation_rule, volatility, options, verified_by) VALUES
  ('cast', 'character varying->text', 'none', 'immutable', '{}', 'sql/charcast.sql: routed and identical on the heap'),
  ('feature', 'agg_distinct', 'none', 'immutable', '{}', 'validate/covstruct: sql/aggdistinct.sql; DISTINCT aggregates heap = mirror'),
  ('feature', 'cte', 'none', 'immutable', '{}', 'validate/covstruct: sql/cte.sql; CTE shapes heap = mirror'),
  ('function', '"numeric"(bigint)', 'none', 'immutable', '{cmp_only}', 'docs/40 equality harness, pg_duckdb 1.2.0'),
  ('function', '"substring"(text,integer)', 'any', 'immutable', '{constpos}', 'sql/charcast.sql: routed and identical on the heap'),
  ('function', '"substring"(text,integer,integer)', 'any', 'immutable', '{constpos}', 'sql/charcast.sql: routed and identical on the heap'),
  ('function', 'float8(integer)', 'none', 'immutable', '{}', 'validate/covstruct: sql/widthbucket.sql; int4 to double is exact'),
  ('function', 'text(character)', 'any', 'immutable', '{}', 'sql/charcast.sql: routed and identical on the heap'),
  ('function', 'timestamp(date)', 'none', 'immutable', '{}', 'validate/corpus_tz.sql (tz-030..tz-034), sql/timefold.sql: equal to the heap'),
  ('function', 'timestamptz(date)', 'none', 'stable', '{zonecast}', 'validate/tz_date.py over every zone; validate/equality.py'),
  ('function', 'width_bucket(double precision,double precision,double precision,integer)', 'none', 'immutable', '{bucket}', 'validate/covstruct: sql/widthbucket.sql; rewritten as the PostgreSQL expression'),
  ('operator', '!~~(text,text)', 'deterministic', 'immutable', '{}', 'sql/charcast.sql: routed and identical on the heap'),
  ('operator', '<(character,character)', 'c', 'immutable', '{cmp}', 'sql/charcast.sql: routed and identical on the heap'),
  ('operator', '<(date,timestamp with time zone)', 'none', 'stable', '{cmp,zonecast}', 'validate/tz_date.py: the zone admits the date cast; validate/corpus_tz.sql (tz-030..tz-034), sql/timefold.sql'),
  ('operator', '<(date,timestamp without time zone)', 'none', 'immutable', '{cmp}', 'validate/corpus_tz.sql (tz-030..tz-034), sql/timefold.sql: equal to the heap'),
  ('operator', '<(timestamp with time zone,date)', 'none', 'stable', '{cmp,zonecast}', 'validate/tz_date.py: the zone admits the date cast; validate/corpus_tz.sql (tz-030..tz-034), sql/timefold.sql'),
  ('operator', '<(timestamp without time zone,date)', 'none', 'immutable', '{cmp}', 'validate/corpus_tz.sql (tz-030..tz-034), sql/timefold.sql: equal to the heap'),
  ('operator', '<(uuid,uuid)', 'none', 'immutable', '{cmp}', 'validate/covstruct: sql/uuidcmp.sql; uuid_order.py'),
  ('operator', '<=(character,character)', 'c', 'immutable', '{cmp}', 'sql/charcast.sql: routed and identical on the heap'),
  ('operator', '<=(date,timestamp with time zone)', 'none', 'stable', '{cmp,zonecast}', 'validate/tz_date.py: the zone admits the date cast; validate/corpus_tz.sql (tz-030..tz-034), sql/timefold.sql'),
  ('operator', '<=(date,timestamp without time zone)', 'none', 'immutable', '{cmp}', 'validate/corpus_tz.sql (tz-030..tz-034), sql/timefold.sql: equal to the heap'),
  ('operator', '<=(timestamp with time zone,date)', 'none', 'stable', '{cmp,zonecast}', 'validate/tz_date.py: the zone admits the date cast; validate/corpus_tz.sql (tz-030..tz-034), sql/timefold.sql'),
  ('operator', '<=(timestamp without time zone,date)', 'none', 'immutable', '{cmp}', 'validate/corpus_tz.sql (tz-030..tz-034), sql/timefold.sql: equal to the heap'),
  ('operator', '<=(uuid,uuid)', 'none', 'immutable', '{cmp}', 'validate/covstruct: sql/uuidcmp.sql; uuid_order.py'),
  ('operator', '<>(character,character)', 'deterministic', 'immutable', '{cmp}', 'sql/charcast.sql: routed and identical on the heap'),
  ('operator', '<>(date,timestamp with time zone)', 'none', 'stable', '{cmp,zonecast}', 'validate/tz_date.py: the zone admits the date cast; validate/corpus_tz.sql (tz-030..tz-034), sql/timefold.sql'),
  ('operator', '<>(date,timestamp without time zone)', 'none', 'immutable', '{cmp}', 'validate/corpus_tz.sql (tz-030..tz-034), sql/timefold.sql: equal to the heap'),
  ('operator', '<>(timestamp with time zone,date)', 'none', 'stable', '{cmp,zonecast}', 'validate/tz_date.py: the zone admits the date cast; validate/corpus_tz.sql (tz-030..tz-034), sql/timefold.sql'),
  ('operator', '<>(timestamp without time zone,date)', 'none', 'immutable', '{cmp}', 'validate/corpus_tz.sql (tz-030..tz-034), sql/timefold.sql: equal to the heap'),
  ('operator', '=(character,character)', 'deterministic', 'immutable', '{cmp}', 'sql/charcast.sql: routed and identical on the heap'),
  ('operator', '=(date,timestamp with time zone)', 'none', 'stable', '{cmp,zonecast}', 'validate/tz_date.py: the zone admits the date cast; validate/corpus_tz.sql (tz-030..tz-034), sql/timefold.sql'),
  ('operator', '=(date,timestamp without time zone)', 'none', 'immutable', '{cmp}', 'validate/corpus_tz.sql (tz-030..tz-034), sql/timefold.sql: equal to the heap'),
  ('operator', '=(timestamp with time zone,date)', 'none', 'stable', '{cmp,zonecast}', 'validate/tz_date.py: the zone admits the date cast; validate/corpus_tz.sql (tz-030..tz-034), sql/timefold.sql'),
  ('operator', '=(timestamp without time zone,date)', 'none', 'immutable', '{cmp}', 'validate/corpus_tz.sql (tz-030..tz-034), sql/timefold.sql: equal to the heap'),
  ('operator', '>(character,character)', 'c', 'immutable', '{cmp}', 'sql/charcast.sql: routed and identical on the heap'),
  ('operator', '>(date,timestamp with time zone)', 'none', 'stable', '{cmp,zonecast}', 'validate/tz_date.py: the zone admits the date cast; validate/corpus_tz.sql (tz-030..tz-034), sql/timefold.sql'),
  ('operator', '>(date,timestamp without time zone)', 'none', 'immutable', '{cmp}', 'validate/corpus_tz.sql (tz-030..tz-034), sql/timefold.sql: equal to the heap'),
  ('operator', '>(timestamp with time zone,date)', 'none', 'stable', '{cmp,zonecast}', 'validate/tz_date.py: the zone admits the date cast; validate/corpus_tz.sql (tz-030..tz-034), sql/timefold.sql'),
  ('operator', '>(timestamp without time zone,date)', 'none', 'immutable', '{cmp}', 'validate/corpus_tz.sql (tz-030..tz-034), sql/timefold.sql: equal to the heap'),
  ('operator', '>(uuid,uuid)', 'none', 'immutable', '{cmp}', 'validate/covstruct: sql/uuidcmp.sql; uuid_order.py'),
  ('operator', '>=(character,character)', 'c', 'immutable', '{cmp}', 'sql/charcast.sql: routed and identical on the heap'),
  ('operator', '>=(date,timestamp with time zone)', 'none', 'stable', '{cmp,zonecast}', 'validate/tz_date.py: the zone admits the date cast; validate/corpus_tz.sql (tz-030..tz-034), sql/timefold.sql'),
  ('operator', '>=(date,timestamp without time zone)', 'none', 'immutable', '{cmp}', 'validate/corpus_tz.sql (tz-030..tz-034), sql/timefold.sql: equal to the heap'),
  ('operator', '>=(timestamp with time zone,date)', 'none', 'stable', '{cmp,zonecast}', 'validate/tz_date.py: the zone admits the date cast; validate/corpus_tz.sql (tz-030..tz-034), sql/timefold.sql'),
  ('operator', '>=(timestamp without time zone,date)', 'none', 'immutable', '{cmp}', 'validate/corpus_tz.sql (tz-030..tz-034), sql/timefold.sql: equal to the heap'),
  ('operator', '>=(uuid,uuid)', 'none', 'immutable', '{cmp}', 'validate/covstruct: sql/uuidcmp.sql; uuid_order.py'),
  ('timezone_date', 'Africa/Abidjan', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Algiers', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Bissau', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Cairo', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Casablanca', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Ceuta', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/El_Aaiun', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Johannesburg', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Juba', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Khartoum', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Lagos', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Maputo', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Monrovia', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Nairobi', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Ndjamena', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Sao_Tome', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Tripoli', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Tunis', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Windhoek', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Adak', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Anchorage', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Argentina/Buenos_Aires', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Argentina/Catamarca', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Argentina/Cordoba', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Argentina/Jujuy', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Argentina/La_Rioja', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Argentina/Mendoza', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Argentina/Rio_Gallegos', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Argentina/Salta', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Argentina/San_Juan', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Argentina/San_Luis', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Argentina/Tucuman', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Argentina/Ushuaia', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Asuncion', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Atka', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Bahia_Banderas', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Barbados', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Belize', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Bogota', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Boise', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Cambridge_Bay', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Cancun', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Caracas', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Cayenne', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Chicago', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Chihuahua', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Ciudad_Juarez', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Costa_Rica', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Coyhaique', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Danmarkshavn', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Dawson', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Dawson_Creek', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Denver', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Detroit', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Edmonton', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/El_Salvador', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Ensenada', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Fort_Nelson', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Glace_Bay', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Goose_Bay', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Grand_Turk', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Guatemala', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Guayaquil', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Guyana', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Halifax', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Hermosillo', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Indiana/Indianapolis', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Indiana/Knox', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Indiana/Marengo', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Indiana/Petersburg', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Indiana/Tell_City', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Indiana/Vevay', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Indiana/Vincennes', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Indiana/Winamac', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Inuvik', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Iqaluit', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Jamaica', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Juneau', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Kentucky/Louisville', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Kentucky/Monticello', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/La_Paz', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Lima', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Los_Angeles', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Managua', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Martinique', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Matamoros', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Mazatlan', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Menominee', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Merida', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Metlakatla', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Mexico_City', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Miquelon', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Moncton', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Monterrey', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Montevideo', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Montreal', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/New_York', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Nipigon', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Nome', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/North_Dakota/Beulah', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/North_Dakota/Center', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/North_Dakota/New_Salem', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Nuuk', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Ojinaga', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Panama', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Pangnirtung', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Paramaribo', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Phoenix', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Port-au-Prince', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Puerto_Rico', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Punta_Arenas', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Rainy_River', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Rankin_Inlet', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Regina', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Resolute', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Santa_Isabel', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Santiago', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Santo_Domingo', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Scoresbysund', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Shiprock', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Sitka', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/St_Johns', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Swift_Current', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Tegucigalpa', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Thule', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Thunder_Bay', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Tijuana', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Toronto', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Vancouver', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Whitehorse', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Winnipeg', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Yakutat', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Yellowknife', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Antarctica/Casey', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Antarctica/Davis', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Antarctica/Macquarie', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Antarctica/Mawson', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Antarctica/Palmer', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Antarctica/Rothera', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Antarctica/Troll', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Antarctica/Vostok', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Almaty', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Amman', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Anadyr', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Aqtau', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Aqtobe', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Ashgabat', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Atyrau', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Baghdad', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Baku', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Bangkok', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Barnaul', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Beirut', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Bishkek', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Chita', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Choibalsan', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Chongqing', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Colombo', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Damascus', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Dhaka', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Dili', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Dubai', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Dushanbe', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Famagusta', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Gaza', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Harbin', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Hebron', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Ho_Chi_Minh', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Hong_Kong', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Hovd', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Irkutsk', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Istanbul', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Jakarta', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Jayapura', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Jerusalem', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Kabul', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Kamchatka', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Karachi', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Kashgar', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Kathmandu', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Khandyga', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Kolkata', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Krasnoyarsk', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Kuching', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Macau', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Magadan', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Makassar', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Manila', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Nicosia', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Novokuznetsk', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Novosibirsk', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Omsk', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Oral', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Pontianak', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Pyongyang', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Qatar', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Qostanay', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Qyzylorda', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Riyadh', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Sakhalin', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Samarkand', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Seoul', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Shanghai', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Singapore', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Srednekolymsk', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Taipei', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Tashkent', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Tbilisi', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Tehran', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Tel_Aviv', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Thimphu', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Tokyo', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Tomsk', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Ulaanbaatar', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Urumqi', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Ust-Nera', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Vladivostok', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Yakutsk', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Yangon', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Yekaterinburg', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Yerevan', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Atlantic/Azores', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Atlantic/Bermuda', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Atlantic/Canary', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Atlantic/Cape_Verde', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Atlantic/Faroe', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Atlantic/Madeira', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Atlantic/South_Georgia', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Atlantic/Stanley', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Australia/Adelaide', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Australia/Brisbane', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Australia/Broken_Hill', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Australia/Canberra', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Australia/Currie', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Australia/Darwin', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Australia/Eucla', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Australia/Hobart', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Australia/Lindeman', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Australia/Lord_Howe', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Australia/Melbourne', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Australia/Perth', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Australia/Sydney', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Australia/Yancowinna', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'CST6CDT', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'EST5EDT', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT+0', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT+1', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT+10', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT+11', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT+12', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT+2', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT+3', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT+4', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT+5', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT+6', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT+7', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT+8', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT+9', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT-0', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT-1', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT-10', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT-11', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT-12', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT-13', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT-14', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT-2', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT-3', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT-4', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT-5', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT-6', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT-7', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT-8', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT-9', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT0', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/Greenwich', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/UCT', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/UTC', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/Universal', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/Zulu', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Andorra', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Astrakhan', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Athens', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Belfast', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Belgrade', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Berlin', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Bratislava', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Brussels', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Bucharest', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Budapest', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Busingen', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Chisinau', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Dublin', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Gibraltar', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Helsinki', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Istanbul', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Kaliningrad', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Kirov', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Kyiv', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Lisbon', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/London', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Madrid', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Malta', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Mariehamn', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Minsk', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Moscow', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Nicosia', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Paris', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Podgorica', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Prague', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Riga', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Rome', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Samara', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/San_Marino', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Saratov', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Simferopol', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Sofia', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Tallinn', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Tirane', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Tiraspol', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Ulyanovsk', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Vatican', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Vienna', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Vilnius', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Volgograd', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Warsaw', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Zurich', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Factory', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'GMT', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Indian/Chagos', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Indian/Maldives', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Indian/Mauritius', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'MST7MDT', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'PST8PDT', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Apia', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Auckland', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Bougainville', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Chatham', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Easter', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Efate', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Fakaofo', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Fiji', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Galapagos', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Gambier', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Guadalcanal', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Guam', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Honolulu', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Johnston', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Kanton', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Kiritimati', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Kosrae', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Kwajalein', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Marquesas', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Nauru', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Niue', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Norfolk', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Noumea', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Pago_Pago', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Palau', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Pitcairn', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Port_Moresby', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Rarotonga', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Samoa', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Tahiti', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Tarawa', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Tongatapu', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'UTC', 'none', 'immutable', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('type', 'character', 'none', 'immutable', '{}', 'sql/charcast.sql: routed and identical on the heap'),
  ('type', 'character varying', 'none', 'immutable', '{}', 'sql/charcast.sql: routed and identical on the heap')
        ON CONFLICT (kind, ident) DO NOTHING;
    END IF;
END
$upgrade$;

-- ---------------------------------------------------------------- sidecar_claims (new in 0.2 for shape A)
-- Shape B and C have it. It is created here only where it is missing, and a table of the
-- same name that this extension does not own is an error, not something to adopt.
DO $upgrade$
BEGIN
    IF to_regclass('quicksilver.sidecar_claims') IS NULL THEN
        CREATE TABLE quicksilver.sidecar_claims (
            node    text PRIMARY KEY,
            tables  text[] NOT NULL,
            seen    timestamptz NOT NULL
        );
        REVOKE ALL ON quicksilver.sidecar_claims FROM PUBLIC;
    ELSIF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d
                      JOIN pg_catalog.pg_extension e ON e.oid = d.refobjid
                      WHERE d.classid = 'pg_catalog.pg_class'::regclass
                        AND d.objid = 'quicksilver.sidecar_claims'::regclass
                        AND d.deptype = 'e' AND e.extname = 'pg_quicksilver') THEN
        RAISE EXCEPTION 'quicksilver.sidecar_claims exists but is not part of pg_quicksilver; rename or drop it and run the upgrade again';
    END IF;
END
$upgrade$;

-- ---------------------------------------------------------------- functions new in 0.2
-- Every other function of 0.2 is unchanged from shapes A, B and C (diffed in the script
-- history); a function that exists is therefore not replaced here.
CREATE OR REPLACE FUNCTION quicksilver.duck_recycles() RETURNS bigint
    AS 'MODULE_PATHNAME', 'qs_duck_recycles' LANGUAGE C;

CREATE OR REPLACE FUNCTION quicksilver.decision_work() RETURNS jsonb
    AS 'MODULE_PATHNAME', 'qs_decision_work' LANGUAGE C;

-- report_starting is new in 0.2. It is closed to PUBLIC like report_applied_lsn, and only when this
-- script creates it: a later run leaves whatever an operator has granted since.
DO $upgrade$
BEGIN
    IF to_regprocedure('quicksilver.report_starting(regclass)') IS NULL THEN
        CREATE FUNCTION quicksilver.report_starting(heap regclass) RETURNS void
            AS 'MODULE_PATHNAME', 'qs_report_starting' LANGUAGE C STRICT;
        REVOKE ALL ON FUNCTION quicksilver.report_starting(regclass) FROM PUBLIC;
    END IF;
END
$upgrade$;
