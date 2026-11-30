-- DISTINCT aggregates (feature agg_distinct): count(DISTINCT x) and sum(DISTINCT x) are routed for the
-- types whose equality is the same in both engines: integer, bigint, numeric with a scale, uuid, date,
-- timestamptz, boolean, and text under a deterministic collation (byte equality in both). The mirror is a
-- stand-in built from VALUES that holds exactly the heap's rows, with NULLs, duplicates, extreme integers,
-- uuids over the whole range, and text that is canonically equal but not byte-equal. Each statement is run
-- on the heap and then on the mirror; the answers must be identical. The decision is printed after each run.
\set last 'SELECT side, reason, detail FROM quicksilver.last_decision();'
SET client_min_messages = warning;
SET search_path = public;
CREATE SCHEMA ad;
CREATE SCHEMA adm;
CREATE TABLE ad.h (id int PRIMARY KEY, n int, v numeric(10,2), u uuid, d date, ts timestamptz, b text,
                   bc text COLLATE "C", flag boolean, big bigint);
INSERT INTO ad.h VALUES
  (1, 2147483647, 1.50, 'ffffffff-ffff-ffff-ffff-ffffffffffff', '2024-02-29', '2024-01-01 00:00:00+00', 'x', 'x', true, 9223372036854775807),
  (2, -2147483648, 1.50, '00000000-0000-0000-0000-000000000000', '2024-02-29', '2024-01-01 00:00:00+00', NULL, 'X', false, -9223372036854775808),
  (3, NULL, 0.00, '80000000-0000-0000-0000-000000000000', NULL, NULL, 'x', NULL, NULL, NULL),
  (4, 0, NULL, NULL, '0001-01-01', '2024-01-01 00:00:00+00', E'é', 'e', true, 0),
  (5, 0, 99999999.99, '7fffffff-ffff-ffff-ffff-ffffffffffff', '9999-12-31', '2024-01-01 00:00:00+00', E'é', 'é', false, 0),
  (6, 7, 99999999.99, '1234abcd-0000-4000-8000-000000000001', '2024-02-29', '2024-01-01 00:00:01+00', 'x', 'x', true, 7),
  (7, 7, 0.00, '1234abcd-0000-4000-8000-000000000001', 'infinity', 'infinity', '', '', NULL, 7),
  (8, NULL, 2.50, NULL, '-infinity', '-infinity', '', NULL, false, NULL);
CREATE VIEW adm.h AS
  SELECT r['id']::int AS id, r['n']::int AS n, r['v']::numeric(10,2) AS v, r['u']::uuid AS u, r['d']::date AS d,
         r['ts']::timestamptz AS ts, r['b']::text AS b, r['bc']::text COLLATE "C" AS bc, r['flag']::boolean AS flag,
         r['big']::bigint AS big
  FROM duckdb.query($$ SELECT * FROM (VALUES
    (1, CAST(2147483647 AS INTEGER), CAST(1.50 AS DECIMAL(10,2)), CAST('ffffffff-ffff-ffff-ffff-ffffffffffff' AS UUID),
       CAST('2024-02-29' AS DATE), CAST('2024-01-01 00:00:00+00' AS TIMESTAMPTZ), 'x', 'x', true, CAST(9223372036854775807 AS BIGINT)),
    (2, CAST(-2147483648 AS INTEGER), CAST(1.50 AS DECIMAL(10,2)), CAST('00000000-0000-0000-0000-000000000000' AS UUID),
       CAST('2024-02-29' AS DATE), CAST('2024-01-01 00:00:00+00' AS TIMESTAMPTZ), CAST(NULL AS VARCHAR), 'X', false, CAST(-9223372036854775808 AS BIGINT)),
    (3, CAST(NULL AS INTEGER), CAST(0.00 AS DECIMAL(10,2)), CAST('80000000-0000-0000-0000-000000000000' AS UUID),
       CAST(NULL AS DATE), CAST(NULL AS TIMESTAMPTZ), 'x', CAST(NULL AS VARCHAR), CAST(NULL AS BOOLEAN), CAST(NULL AS BIGINT)),
    (4, 0, CAST(NULL AS DECIMAL(10,2)), CAST(NULL AS UUID), CAST('0001-01-01' AS DATE), CAST('2024-01-01 00:00:00+00' AS TIMESTAMPTZ),
       CAST(chr(233) AS VARCHAR), 'e', true, CAST(0 AS BIGINT)),
    (5, 0, CAST(99999999.99 AS DECIMAL(10,2)), CAST('7fffffff-ffff-ffff-ffff-ffffffffffff' AS UUID), CAST('9999-12-31' AS DATE),
       CAST('2024-01-01 00:00:00+00' AS TIMESTAMPTZ), CAST('e' || chr(769) AS VARCHAR), CAST(chr(233) AS VARCHAR), false, CAST(0 AS BIGINT)),
    (6, 7, CAST(99999999.99 AS DECIMAL(10,2)), CAST('1234abcd-0000-4000-8000-000000000001' AS UUID), CAST('2024-02-29' AS DATE),
       CAST('2024-01-01 00:00:01+00' AS TIMESTAMPTZ), 'x', 'x', true, CAST(7 AS BIGINT)),
    (7, 7, CAST(0.00 AS DECIMAL(10,2)), CAST('1234abcd-0000-4000-8000-000000000001' AS UUID), CAST('infinity' AS DATE),
       CAST('infinity' AS TIMESTAMPTZ), '', '', CAST(NULL AS BOOLEAN), CAST(7 AS BIGINT)),
    (8, CAST(NULL AS INTEGER), CAST(2.50 AS DECIMAL(10,2)), CAST(NULL AS UUID), CAST('-infinity' AS DATE),
       CAST('-infinity' AS TIMESTAMPTZ), '', CAST(NULL AS VARCHAR), false, CAST(NULL AS BIGINT))) t(id, n, v, u, d, ts, b, bc, flag, big) $$) r;
SELECT quicksilver.register_mirror('ad.h', 'adm.h', 1000000000000);
SELECT quicksilver.report_applied_lsn('ad.h', pg_current_wal_lsn());
SET quicksilver.route = mirror;

-- ---------------------------------------------------------------- routed: heap, then mirror
SET quicksilver.route = heap;
SELECT count(DISTINCT n), sum(DISTINCT n), count(DISTINCT big), sum(DISTINCT big) FROM ad.h;
SET quicksilver.route = mirror;
SELECT count(DISTINCT n), sum(DISTINCT n), count(DISTINCT big), sum(DISTINCT big) FROM ad.h;
:last

SET quicksilver.route = heap;
SELECT count(DISTINCT v), sum(DISTINCT v), count(DISTINCT v) FILTER (WHERE v > 1) FROM ad.h;
SET quicksilver.route = mirror;
SELECT count(DISTINCT v), sum(DISTINCT v), count(DISTINCT v) FILTER (WHERE v > 1) FROM ad.h;
:last

SET quicksilver.route = heap;
SELECT count(DISTINCT u), count(DISTINCT d), count(DISTINCT ts), count(DISTINCT flag) FROM ad.h;
SET quicksilver.route = mirror;
SELECT count(DISTINCT u), count(DISTINCT d), count(DISTINCT ts), count(DISTINCT flag) FROM ad.h;
:last

-- text: byte equality. 'é' (one code point) and 'e' + combining accent are not equal in either engine
SET quicksilver.route = heap;
SELECT count(DISTINCT b), count(DISTINCT bc), count(DISTINCT id) FROM ad.h;
SET quicksilver.route = mirror;
SELECT count(DISTINCT b), count(DISTINCT bc), count(DISTINCT id) FROM ad.h;
:last

-- grouped, with the group key in the DISTINCT argument's own table
SET quicksilver.route = heap;
SELECT big, count(DISTINCT n), count(DISTINCT u) FROM ad.h GROUP BY big ORDER BY big NULLS LAST;
SET quicksilver.route = mirror;
SELECT big, count(DISTINCT n), count(DISTINCT u) FROM ad.h GROUP BY big ORDER BY big NULLS LAST;
:last

-- a DISTINCT aggregate over an expression, and a DISTINCT aggregate in a subquery
SET quicksilver.route = heap;
SELECT count(DISTINCT (n > 0)) FROM ad.h;
SELECT count(*) FROM (SELECT count(DISTINCT b) AS k FROM ad.h) q WHERE k > 0;
SET quicksilver.route = mirror;
SELECT count(DISTINCT (n > 0)) FROM ad.h;
SELECT count(*) FROM (SELECT count(DISTINCT b) AS k FROM ad.h) q WHERE k > 0;
:last

-- ---------------------------------------------------------------- must stay on the heap
-- a deterministic collation is required: under a nondeterministic one, 'a' and 'A' are equal
CREATE COLLATION ad.ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false);
CREATE TABLE ad.nd (id int PRIMARY KEY, s text COLLATE ad.ci);
INSERT INTO ad.nd VALUES (1, 'a'), (2, 'A'), (3, NULL);
CREATE VIEW adm.nd AS SELECT r['id']::int AS id, r['s']::text AS s
  FROM duckdb.query($$ SELECT * FROM (VALUES (1, 'a'), (2, 'A'), (3, NULL)) t(id, s) $$) r;
SELECT quicksilver.register_mirror('ad.nd', 'adm.nd', 1000000000000);
SELECT quicksilver.report_applied_lsn('ad.nd', pg_current_wal_lsn());
SELECT count(DISTINCT s) FROM ad.nd;
:last
-- a float: its equality is not on the list
SELECT count(DISTINCT (n::double precision)) FROM ad.h;
:last
-- a numeric with no precision: the mirror cannot hold its scale, so the column is refused
CREATE TABLE ad.nu (id int PRIMARY KEY, x numeric);
INSERT INTO ad.nu VALUES (1, 1.0), (2, 1.00), (3, NULL);
CREATE VIEW adm.nu AS SELECT r['id']::int AS id, r['x']::numeric AS x
  FROM duckdb.query($$ SELECT * FROM (VALUES (1, CAST(1.0 AS DECIMAL(18,1))), (2, CAST(1.0 AS DECIMAL(18,1))), (3, CAST(NULL AS DECIMAL(18,1)))) t(id, x) $$) r;
SELECT quicksilver.register_mirror('ad.nu', 'adm.nu', 1000000000000);
SELECT quicksilver.report_applied_lsn('ad.nu', pg_current_wal_lsn());
SELECT count(DISTINCT x) FROM ad.nu;
:last

-- ---------------------------------------------------------------- the list itself
SELECT * FROM quicksilver.unsafe_constructs('SELECT count(DISTINCT n), sum(DISTINCT v) FROM ad.h');

RESET quicksilver.route;
DROP SCHEMA ad CASCADE;
DROP SCHEMA adm CASCADE;
