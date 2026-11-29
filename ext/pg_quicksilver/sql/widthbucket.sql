-- width_bucket on double precision (feature: function width_bucket, option bucket) is routed when the
-- call is exact and PostgreSQL raises no error: the operand is an integer converted to double precision,
-- the bounds are integral constants below 2^31 in magnitude and differ, the count is an integer constant from
-- 1 to 2^20. DuckDB has no width_bucket, so the router writes the PostgreSQL expression out (qs_bucket_case).
-- The mirror is a stand-in built from VALUES that holds exactly the heap's rows: operands on both sides of
-- every bound, the bounds themselves, NULLs, and the extremes of integer. Each statement runs on the heap and
-- then on the mirror; the answers must be identical. The decision is printed after each run.
\set last 'SELECT side, reason, detail FROM quicksilver.last_decision();'
SET client_min_messages = warning;
SET search_path = public;
CREATE SCHEMA wb;
CREATE SCHEMA wbm;
CREATE TABLE wb.h (id int PRIMARY KEY, x int, y bigint, f float8);
INSERT INTO wb.h SELECT g, g - 12, g * 3 - 50, (g - 12) / 4.0 FROM generate_series(1, 150) g;
INSERT INTO wb.h VALUES (200, NULL, NULL, NULL), (201, 2147483647, 2147483647, 2147483647.0),
  (202, -2147483647, -2147483647, -2147483647.0), (203, 0, 0, 0.0), (204, 100, 100, 'NaN'::float8);
CREATE VIEW wbm.h AS
  SELECT r['id']::int AS id, r['x']::int AS x, r['y']::bigint AS y, r['f']::float8 AS f
  FROM duckdb.query($$ SELECT * FROM (
    SELECT g AS id, CAST(g - 12 AS INTEGER) AS x, CAST(g * 3 - 50 AS BIGINT) AS y, (g - 12) / 4.0 AS f FROM range(1, 151) t(g)
    UNION ALL SELECT 200, CAST(NULL AS INTEGER), CAST(NULL AS BIGINT), CAST(NULL AS DOUBLE)
    UNION ALL SELECT 201, CAST(2147483647 AS INTEGER), CAST(2147483647 AS BIGINT), CAST(2147483647.0 AS DOUBLE)
    UNION ALL SELECT 202, CAST(-2147483647 AS INTEGER), CAST(-2147483647 AS BIGINT), CAST(-2147483647.0 AS DOUBLE)
    UNION ALL SELECT 203, CAST(0 AS INTEGER), CAST(0 AS BIGINT), CAST(0.0 AS DOUBLE)
    UNION ALL SELECT 204, CAST(100 AS INTEGER), CAST(100 AS BIGINT), CAST('NaN' AS DOUBLE)
  ) q $$) r;
SELECT quicksilver.register_mirror('wb.h', 'wbm.h', 1000000000000);
SELECT quicksilver.report_applied_lsn('wb.h', pg_current_wal_lsn());
SET quicksilver.route = mirror;

-- ---------------------------------------------------------------- routed: heap, then mirror
-- The buckets are compared as histograms: count and sum(id) per bucket, so a row in the wrong bucket shows.
-- the bounds ascending: the bucket of the operand, the bound itself, and NULL (the NULL group sorts last)
SET quicksilver.route = heap;
SELECT width_bucket(x, 0, 101, 10) AS b, count(*), sum(id) FROM wb.h WHERE id < 210 GROUP BY 1 ORDER BY 1 NULLS LAST;
SET quicksilver.route = mirror;
SELECT width_bucket(x, 0, 101, 10) AS b, count(*), sum(id) FROM wb.h WHERE id < 210 GROUP BY 1 ORDER BY 1 NULLS LAST;
:last

-- a bucket count of 1 and a bound pair one apart: the operand is below, in, or above the range
SET quicksilver.route = heap;
SELECT width_bucket(x, -12, 1, 1) AS b, width_bucket(x, 0, 2, 2) AS c, count(*), sum(id) FROM wb.h WHERE id < 210 GROUP BY 1, 2 ORDER BY 1, 2;
SET quicksilver.route = mirror;
SELECT width_bucket(x, -12, 1, 1) AS b, width_bucket(x, 0, 2, 2) AS c, count(*), sum(id) FROM wb.h WHERE id < 210 GROUP BY 1, 2 ORDER BY 1, 2;
:last

-- the bounds descending (reversed): an operand above the first bound is bucket 0, one at or below the second
-- bound is count + 1, and the bound itself is in bucket 1
SET quicksilver.route = heap;
SELECT width_bucket(x, 100, 0, 4) AS b, count(*), sum(id) FROM wb.h WHERE id < 210 GROUP BY 1 ORDER BY 1 NULLS LAST;
SELECT width_bucket(x, 50, -50, 3) AS b, width_bucket(x, 0, -1, 5) AS c, count(*), sum(id) FROM wb.h WHERE id < 210 GROUP BY 1, 2 ORDER BY 1, 2;
SET quicksilver.route = mirror;
SELECT width_bucket(x, 100, 0, 4) AS b, count(*), sum(id) FROM wb.h WHERE id < 210 GROUP BY 1 ORDER BY 1 NULLS LAST;
SELECT width_bucket(x, 50, -50, 3) AS b, width_bucket(x, 0, -1, 5) AS c, count(*), sum(id) FROM wb.h WHERE id < 210 GROUP BY 1, 2 ORDER BY 1, 2;
:last

-- the extremes of integer: the largest count, the largest bounds, and the operand at each of them
SET quicksilver.route = heap;
SELECT id, width_bucket(x, -2147483647, 2147483647, 1048576), width_bucket(x, 2147483647, -2147483647, 1048576),
       width_bucket(x, -2147483647, 2147483647, 1) FROM wb.h WHERE id >= 200 ORDER BY id;
SET quicksilver.route = mirror;
SELECT id, width_bucket(x, -2147483647, 2147483647, 1048576), width_bucket(x, 2147483647, -2147483647, 1048576),
       width_bucket(x, -2147483647, 2147483647, 1) FROM wb.h WHERE id >= 200 ORDER BY id;
:last

-- ---------------------------------------------------------------- must stay on the heap
-- an operand that is not an integer: a float column can be NaN, which PostgreSQL refuses
SELECT id, width_bucket(f, 0, 10, 4) FROM wb.h WHERE id = 204;
:last
-- a bigint operand: its conversion to double precision is not on the list
SELECT id, width_bucket(y, 0, 101, 10) FROM wb.h WHERE id = 1;
:last
-- a bound that is not integral: its arithmetic is not exact
SELECT id, width_bucket(x, 0.5, 101, 10) FROM wb.h WHERE id = 1;
:last
-- equal bounds: PostgreSQL raises an error, which the mirror would not
SELECT id, width_bucket(x, 3, 3, 10) FROM wb.h WHERE id = 1;
:last
-- a count of zero: PostgreSQL raises an error
SELECT id, width_bucket(x, 0, 101, 0) FROM wb.h WHERE id = 1;
:last
-- bounds from a column: not constants
SELECT id, width_bucket(x, id, 101, 10) FROM wb.h WHERE id = 1;
:last

-- ---------------------------------------------------------------- the list itself
SELECT * FROM quicksilver.unsafe_constructs('SELECT width_bucket(x, 0, 101, 10) FROM wb.h');
SELECT * FROM quicksilver.unsafe_constructs('SELECT width_bucket(f, 0, 101, 10) FROM wb.h');

RESET quicksilver.route;
DROP SCHEMA wb CASCADE;
DROP SCHEMA wbm CASCADE;
