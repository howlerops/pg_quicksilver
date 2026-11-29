-- Interaction of the merged changes: char(n) and varchar(n), CTEs, DISTINCT aggregates, uuid ordering,
-- width_bucket, exact numeric arithmetic, folded time expressions and the statement-end rewrite, in one
-- table and in one statement at a time. Every statement runs on the heap and then through the mirror, and
-- the two answers are printed one after the other: they must be identical. The decision after each routed
-- run says whether the mirror answered and why not when it did not. Each block runs under two session
-- zones (UTC and America/New_York). Runs on the primary (docs/40, "Lock order"); the tables are the test's own.
-- The time windows are chosen so that no row sits near a boundary of now(): the answers do not change
-- with the day this runs.
\set last 'SELECT side, reason, left(detail, 120) AS detail FROM quicksilver.last_decision();'
SET client_min_messages = warning;
SET search_path = public;
CREATE SCHEMA cb;
CREATE SCHEMA cbm;
-- cb.t: char(8), varchar(20), numeric(12,2), integer, uuid, date and timestamptz, with edge rows: trailing
-- blanks (char keeps none, varchar keeps them), NULLs, a multi-byte character, the numeric limits, the
-- uuid order edges, and dates and timestamps far from now().
CREATE TABLE cb.t (id int PRIMARY KEY, c char(8), k char(8) COLLATE "C", v varchar(20), a numeric(12,2), i int, u uuid, d date, ts timestamptz);
INSERT INTO cb.t VALUES
  (1, 'ab', 'ab', 'ab', 0.00, 0, '00000000-0000-0000-0000-000000000000', '1900-01-01', '2000-01-01 00:00:00+00'),
  (2, 'ab', 'ab', 'ab   ', -0.01, -1, 'ffffffff-ffff-ffff-ffff-ffffffffffff', '2999-12-31', '2099-06-01 12:00:00+00'),
  (3, NULL, NULL, NULL, 9999999999.99, 2147483647, NULL, NULL, NULL),
  (4, 'zz', 'zz', '', 10000000.00, 7, '7fffffff-ffff-ffff-ffff-ffffffffffff', '2000-02-29', '2099-03-10 06:30:00+00'),
  (5, 'ABCDEF', 'ABCDEF', 'x y', 0.05, -2147483648, '80000000-0000-0000-0000-000000000001', '2000-11-01', '2000-11-01 01:30:00-04'),
  (6, 'é', 'é', 'é', 123.45, 3, 'a0000000-0000-0000-0000-000000000000', '2100-01-01', '2099-12-31 23:00:00+00'),
  (7, 'ab', 'ab', NULL, NULL, 3, 'a0000000-0000-0000-0000-000000000000', '1999-12-31', '2000-03-12 06:59:59+00');
-- the mirror view: the same rows as the sidecar writes them (char padded to 8, the rest typed as in the lake)
CREATE VIEW cbm.t AS
  SELECT r['id']::int AS id, r['c']::character(8) AS c, r['k']::character(8) AS k, r['v']::character varying(20) AS v,
         r['a']::numeric(12,2) AS a, r['i']::int AS i, r['u']::uuid AS u, r['d']::date AS d,
         r['ts']::timestamptz AS ts
  FROM duckdb.query($$ SELECT * FROM (VALUES
    (1, 'ab      ', 'ab      ', 'ab', CAST(0.00 AS DECIMAL(12,2)), 0, CAST('00000000-0000-0000-0000-000000000000' AS UUID), CAST('1900-01-01' AS DATE), CAST('2000-01-01 00:00:00+00' AS TIMESTAMPTZ)),
    (2, 'ab      ', 'ab      ', 'ab   ', CAST(-0.01 AS DECIMAL(12,2)), -1, CAST('ffffffff-ffff-ffff-ffff-ffffffffffff' AS UUID), CAST('2999-12-31' AS DATE), CAST('2099-06-01 12:00:00+00' AS TIMESTAMPTZ)),
    (3, NULL, NULL, NULL, CAST(9999999999.99 AS DECIMAL(12,2)), 2147483647, NULL, NULL, NULL),
    (4, 'zz      ', 'zz      ', '', CAST(10000000.00 AS DECIMAL(12,2)), 7, CAST('7fffffff-ffff-ffff-ffff-ffffffffffff' AS UUID), CAST('2000-02-29' AS DATE), CAST('2099-03-10 06:30:00+00' AS TIMESTAMPTZ)),
    (5, 'ABCDEF  ', 'ABCDEF  ', 'x y', CAST(0.05 AS DECIMAL(12,2)), -2147483648, CAST('80000000-0000-0000-0000-000000000001' AS UUID), CAST('2000-11-01' AS DATE), CAST('2000-11-01 01:30:00-04' AS TIMESTAMPTZ)),
    (6, 'é       ', 'é       ', 'é', CAST(123.45 AS DECIMAL(12,2)), 3, CAST('a0000000-0000-0000-0000-000000000000' AS UUID), CAST('2100-01-01' AS DATE), CAST('2099-12-31 23:00:00+00' AS TIMESTAMPTZ)),
    (7, 'ab      ', 'ab      ', NULL, NULL, 3, CAST('a0000000-0000-0000-0000-000000000000' AS UUID), CAST('1999-12-31' AS DATE), CAST('2000-03-12 06:59:59+00' AS TIMESTAMPTZ))
  ) t(id, c, k, v, a, i, u, d, ts) $$) r;
SELECT quicksilver.register_mirror('cb.t', 'cbm.t', 1000000000000);
SELECT quicksilver.report_applied_lsn('cb.t', pg_current_wal_lsn());
SET quicksilver.min_cost = 0;
SET quicksilver.min_rows = 0;
SET quicksilver.freshness_wait = 0;
SET quicksilver.route = auto;

-- ---------------------------------------------------------------- TimeZone UTC
SET TimeZone = 'UTC';
-- cte: char filter by constant, numeric * integer
SET quicksilver.route = heap;
WITH f AS (SELECT id, a, i FROM cb.t WHERE c = 'ab') SELECT id, a * i AS p FROM f ORDER BY id;
SET quicksilver.route = auto;
WITH f AS (SELECT id, a, i FROM cb.t WHERE c = 'ab') SELECT id, a * i AS p FROM f ORDER BY id;
:last
-- cte: sum of numeric * integer
SET quicksilver.route = heap;
WITH f AS (SELECT a, i FROM cb.t WHERE c = 'ab') SELECT sum(a * i) AS s FROM f;
SET quicksilver.route = auto;
WITH f AS (SELECT a, i FROM cb.t WHERE c = 'ab') SELECT sum(a * i) AS s FROM f;
:last
-- count(DISTINCT uuid) by char, ORDER BY char under COLLATE C
SET quicksilver.route = heap;
SELECT c, count(DISTINCT u) AS n FROM cb.t GROUP BY c ORDER BY c COLLATE "C";
SET quicksilver.route = auto;
SELECT c, count(DISTINCT u) AS n FROM cb.t GROUP BY c ORDER BY c COLLATE "C";
:last
-- count(DISTINCT uuid) by a char(8) column declared COLLATE C, ORDER BY that column
SET quicksilver.route = heap;
SELECT k, count(DISTINCT u) AS n FROM cb.t GROUP BY k ORDER BY k;
SET quicksilver.route = auto;
SELECT k, count(DISTINCT u) AS n FROM cb.t GROUP BY k ORDER BY k;
:last
-- width_bucket on integer inside a CTE, joined to the base table
SET quicksilver.route = heap;
WITH w AS (SELECT id, width_bucket(i, -10, 10, 4) AS b FROM cb.t) SELECT t.id, w.b, t.c FROM cb.t t JOIN w ON w.id = t.id ORDER BY t.id;
SET quicksilver.route = auto;
WITH w AS (SELECT id, width_bucket(i, -10, 10, 4) AS b FROM cb.t) SELECT t.id, w.b, t.c FROM cb.t t JOIN w ON w.id = t.id ORDER BY t.id;
:last
-- timestamptz >= now() - 90 days with numeric arithmetic and a char filter
SET quicksilver.route = heap;
SELECT id, a * 2 AS a2, a + 1 AS a1 FROM cb.t WHERE ts >= now() - interval '90 days' AND c = 'ab' ORDER BY id;
SET quicksilver.route = auto;
SELECT id, a * 2 AS a2, a + 1 AS a1 FROM cb.t WHERE ts >= now() - interval '90 days' AND c = 'ab' ORDER BY id;
:last
-- date vs folded (now() - 1 year)::date
SET quicksilver.route = heap;
SELECT id, d FROM cb.t WHERE d >= (now() - interval '1 year')::date ORDER BY id;
SET quicksilver.route = auto;
SELECT id, d FROM cb.t WHERE d >= (now() - interval '1 year')::date ORDER BY id;
:last
-- mixed: numeric division (refused) with new allowed constructs
SET quicksilver.route = heap;
WITH f AS (SELECT id, a, i, c FROM cb.t WHERE c = 'ab') SELECT id, a / 3 AS q, a * i AS p FROM f ORDER BY id;
SET quicksilver.route = auto;
WITH f AS (SELECT id, a, i, c FROM cb.t WHERE c = 'ab') SELECT id, a / 3 AS q, a * i AS p FROM f ORDER BY id;
:last
-- prepared: folded now() and a char filter. The generic plan is built in one transaction, with the clock
-- value folded in; the second EXECUTE reuses it in a later transaction and must not be routed on that value.
SET plan_cache_mode = force_generic_plan;
SET quicksilver.route = auto;
PREPARE pc_utc AS SELECT id, c FROM cb.t WHERE ts >= now() - interval '90 days' AND c = 'ab' ORDER BY id;
EXECUTE pc_utc;
:last
EXECUTE pc_utc;
:last
SET quicksilver.route = heap;
EXECUTE pc_utc;
SET quicksilver.route = auto;
RESET plan_cache_mode;
DEALLOCATE pc_utc;
-- ---------------------------------------------------------------- TimeZone America/New_York
SET TimeZone = 'America/New_York';
-- cte: char filter by constant, numeric * integer
SET quicksilver.route = heap;
WITH f AS (SELECT id, a, i FROM cb.t WHERE c = 'ab') SELECT id, a * i AS p FROM f ORDER BY id;
SET quicksilver.route = auto;
WITH f AS (SELECT id, a, i FROM cb.t WHERE c = 'ab') SELECT id, a * i AS p FROM f ORDER BY id;
:last
-- cte: sum of numeric * integer
SET quicksilver.route = heap;
WITH f AS (SELECT a, i FROM cb.t WHERE c = 'ab') SELECT sum(a * i) AS s FROM f;
SET quicksilver.route = auto;
WITH f AS (SELECT a, i FROM cb.t WHERE c = 'ab') SELECT sum(a * i) AS s FROM f;
:last
-- count(DISTINCT uuid) by char, ORDER BY char under COLLATE C
SET quicksilver.route = heap;
SELECT c, count(DISTINCT u) AS n FROM cb.t GROUP BY c ORDER BY c COLLATE "C";
SET quicksilver.route = auto;
SELECT c, count(DISTINCT u) AS n FROM cb.t GROUP BY c ORDER BY c COLLATE "C";
:last
-- count(DISTINCT uuid) by a char(8) column declared COLLATE C, ORDER BY that column
SET quicksilver.route = heap;
SELECT k, count(DISTINCT u) AS n FROM cb.t GROUP BY k ORDER BY k;
SET quicksilver.route = auto;
SELECT k, count(DISTINCT u) AS n FROM cb.t GROUP BY k ORDER BY k;
:last
-- width_bucket on integer inside a CTE, joined to the base table
SET quicksilver.route = heap;
WITH w AS (SELECT id, width_bucket(i, -10, 10, 4) AS b FROM cb.t) SELECT t.id, w.b, t.c FROM cb.t t JOIN w ON w.id = t.id ORDER BY t.id;
SET quicksilver.route = auto;
WITH w AS (SELECT id, width_bucket(i, -10, 10, 4) AS b FROM cb.t) SELECT t.id, w.b, t.c FROM cb.t t JOIN w ON w.id = t.id ORDER BY t.id;
:last
-- timestamptz >= now() - 90 days with numeric arithmetic and a char filter
SET quicksilver.route = heap;
SELECT id, a * 2 AS a2, a + 1 AS a1 FROM cb.t WHERE ts >= now() - interval '90 days' AND c = 'ab' ORDER BY id;
SET quicksilver.route = auto;
SELECT id, a * 2 AS a2, a + 1 AS a1 FROM cb.t WHERE ts >= now() - interval '90 days' AND c = 'ab' ORDER BY id;
:last
-- date vs folded (now() - 1 year)::date
SET quicksilver.route = heap;
SELECT id, d FROM cb.t WHERE d >= (now() - interval '1 year')::date ORDER BY id;
SET quicksilver.route = auto;
SELECT id, d FROM cb.t WHERE d >= (now() - interval '1 year')::date ORDER BY id;
:last
-- mixed: numeric division (refused) with new allowed constructs
SET quicksilver.route = heap;
WITH f AS (SELECT id, a, i, c FROM cb.t WHERE c = 'ab') SELECT id, a / 3 AS q, a * i AS p FROM f ORDER BY id;
SET quicksilver.route = auto;
WITH f AS (SELECT id, a, i, c FROM cb.t WHERE c = 'ab') SELECT id, a / 3 AS q, a * i AS p FROM f ORDER BY id;
:last
-- prepared: folded now() and a char filter. The generic plan is built in one transaction, with the clock
-- value folded in; the second EXECUTE reuses it in a later transaction and must not be routed on that value.
SET plan_cache_mode = force_generic_plan;
SET quicksilver.route = auto;
PREPARE pc_ny AS SELECT id, c FROM cb.t WHERE ts >= now() - interval '90 days' AND c = 'ab' ORDER BY id;
EXECUTE pc_ny;
:last
EXECUTE pc_ny;
:last
SET quicksilver.route = heap;
EXECUTE pc_ny;
SET quicksilver.route = auto;
RESET plan_cache_mode;
DEALLOCATE pc_ny;
-- the fabricated mirror goes: its registry row would wait for a sidecar that is not there
DROP SCHEMA cb CASCADE;
DROP SCHEMA cbm CASCADE;
SELECT quicksilver.prune() \g /dev/null
RESET quicksilver.min_cost;
RESET quicksilver.min_rows;
RESET quicksilver.freshness_wait;
RESET TimeZone;
SET quicksilver.route = auto;

