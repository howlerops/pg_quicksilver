-- Exact numeric arithmetic on the mirror (docs/40, "Exact numeric"): what is routed
-- answers exactly what the heap answers, scale included, on the edge values; what
-- is not exact stays on the heap, with the same error where there is one.
-- Each statement runs on the heap and on the routed side; :last says which side
-- answered and why. A routed answer that differs from the heap's shows as a diff.
\set last 'SELECT side, reason, left(detail, 60) AS detail FROM quicksilver.last_decision();'
SET client_min_messages = warning;
SET search_path = public;
CREATE SCHEMA qn;
CREATE SCHEMA qnm;
CREATE TABLE qn.h (id int PRIMARY KEY, a numeric(12,2), b numeric(15,2), c numeric(38,4), i int, g bigint);
INSERT INTO qn.h VALUES
  (1, 0, 0, 0, 0, 0),
  (2, -0.01, 0.10, -0.0001, -1, -1),
  (3, 9999999999.99, 9999999999999.99, 9999999999999999999999999999999999.9999, 2147483647, 9223372036854775807),
  (4, 10000000.00, 10000000.00, 10000000.0000, 7, 1000000000000),
  (5, 0.05, 0.07, 0.0500, -2147483648, -9223372036854775808),
  (6, NULL, NULL, NULL, NULL, NULL),
  (7, 1234567.89, 0.33, 2.5000, 3, 4);
-- the mirror: the same rows, as DuckDB's DECIMAL of each column's declared type
CREATE VIEW qnm.h AS
  SELECT r['id']::int AS id, r['a']::numeric(12,2) AS a, r['b']::numeric(15,2) AS b, r['c']::numeric(38,4) AS c,
         r['i']::int AS i, r['g']::bigint AS g
  FROM duckdb.query($$ SELECT * FROM (VALUES
      (1, CAST(0 AS DECIMAL(12,2)), CAST(0 AS DECIMAL(15,2)), CAST(0 AS DECIMAL(38,4)), 0, CAST(0 AS BIGINT)),
      (2, CAST(-0.01 AS DECIMAL(12,2)), CAST(0.10 AS DECIMAL(15,2)), CAST(-0.0001 AS DECIMAL(38,4)), -1, CAST(-1 AS BIGINT)),
      (3, CAST(9999999999.99 AS DECIMAL(12,2)), CAST(9999999999999.99 AS DECIMAL(15,2)),
          CAST(9999999999999999999999999999999999.9999 AS DECIMAL(38,4)), 2147483647, CAST(9223372036854775807 AS BIGINT)),
      (4, CAST(10000000.00 AS DECIMAL(12,2)), CAST(10000000.00 AS DECIMAL(15,2)), CAST(10000000.0000 AS DECIMAL(38,4)),
          7, CAST(1000000000000 AS BIGINT)),
      (5, CAST(0.05 AS DECIMAL(12,2)), CAST(0.07 AS DECIMAL(15,2)), CAST(0.0500 AS DECIMAL(38,4)), -2147483648,
          CAST(-9223372036854775808 AS BIGINT)),
      (6, NULL::DECIMAL(12,2), NULL::DECIMAL(15,2), NULL::DECIMAL(38,4), NULL::INTEGER, NULL::BIGINT),
      (7, CAST(1234567.89 AS DECIMAL(12,2)), CAST(0.33 AS DECIMAL(15,2)), CAST(2.5000 AS DECIMAL(38,4)), 3, CAST(4 AS BIGINT))
    ) t(id, a, b, c, i, g) $$) r;
SELECT quicksilver.register_mirror('qn.h', 'qnm.h', 1000000000000);
SELECT quicksilver.report_applied_lsn('qn.h', pg_current_wal_lsn());
SET quicksilver.min_cost = 0;
SET quicksilver.min_rows = 0;
SET quicksilver.freshness_wait = 0;

-- ---------------------------------------------------------------- routed, and exact
-- an integer operand: PostgreSQL's numeric(integer) has scale 0 (a bare DuckDB integer would get three)
SET quicksilver.route = heap;
SELECT id, a * 2, a + 1, a - 1, 1 - a, 2 * a, i * 2.5 FROM qn.h ORDER BY id;
SET quicksilver.route = auto;
SELECT id, a * 2, a + 1, a - 1, 1 - a, 2 * a, i * 2.5 FROM qn.h ORDER BY id;
:last

-- products up to 24 digits: the 128-bit cast (a*a of 9999999999.99 is 24 digits)
SET quicksilver.route = heap;
SELECT id, a * a, b * b, a * b FROM qn.h ORDER BY id;
SET quicksilver.route = auto;
SELECT id, a * a, b * b, a * b FROM qn.h ORDER BY id;
:last

-- scales add in a product, and a literal's scale is its own
SET quicksilver.route = heap;
SELECT id, b * (1 - 0.05), a * 0.333, a * 0.0000, 0 * a FROM qn.h ORDER BY id;
SET quicksilver.route = auto;
SELECT id, b * (1 - 0.05), a * 0.333, a * 0.0000, 0 * a FROM qn.h ORDER BY id;
:last

-- the integer literal of a product beyond int4, and a negative one
SET quicksilver.route = heap;
SELECT id, a * 1000000000000.00, g * 1, a * -1 FROM qn.h ORDER BY id;
SET quicksilver.route = auto;
SELECT id, a * 1000000000000.00, a * -1 FROM qn.h ORDER BY id;
:last

-- aggregates of expressions, grouped and not, with the NULL row
SET quicksilver.route = heap;
SELECT sum(a * b), sum(a + b), sum(a - b), sum(1 - b), sum(a * (2 - a)), count(*) FROM qn.h;
SET quicksilver.route = auto;
SELECT sum(a * b), sum(a + b), sum(a - b), sum(1 - b), sum(a * (2 - a)), count(*) FROM qn.h;
:last
SET quicksilver.route = heap;
SELECT max(a * 10), min(1 - b), sum(i * a) FROM qn.h;
SET quicksilver.route = auto;
SELECT max(a * 10), min(1 - b), sum(i * a) FROM qn.h;
:last

-- a comparison of an expression
SET quicksilver.route = heap;
SELECT id FROM qn.h WHERE a * 2 > 1 ORDER BY id;
SET quicksilver.route = auto;
SELECT id FROM qn.h WHERE a * 2 > 1 ORDER BY id;
:last

-- a product of more than 38 digits is refused by its digits, not left to DuckDB's error
-- (an error after rows have streamed would reach the client)
SET quicksilver.route = auto;
SELECT id, c * c FROM qn.h ORDER BY id;
:last
-- sum(): DuckDB sums into a DECIMAL(38); exact below 10^12 rows for at most 26 digits
SET quicksilver.route = heap;
SELECT sum(a * a), sum(a * b), sum(c) FROM qn.h;
SET quicksilver.route = auto;
SELECT sum(a * a) FROM qn.h;
:last
SELECT sum(a * b) FROM qn.h;
:last
SELECT sum(c) FROM qn.h;
:last

-- ---------------------------------------------------------------- stays on the heap
-- division: DuckDB's DECIMAL / is a DOUBLE; PostgreSQL's scale depends on the digits
SET quicksilver.route = auto;
SELECT id, a / 2 FROM qn.h ORDER BY id;
:last
-- the same error on either side
SELECT id, a / 0 FROM qn.h ORDER BY id;
:last
SELECT sum(a) / count(*) FROM qn.h;
:last
-- avg of numeric: sum over count, with PostgreSQL's division scale
SELECT avg(a) FROM qn.h;
:last
-- unary minus, rounding, casts to integer: not on the allowlist
SELECT id, -a FROM qn.h ORDER BY id;
:last
SELECT id, round(a, 1) FROM qn.h ORDER BY id;
:last
SELECT id, a::int FROM qn.h ORDER BY id;
:last
-- CASE merging a numeric(12,2) with a literal 0: PostgreSQL keeps each value's scale
SELECT id, CASE WHEN a > 0 THEN a ELSE 0 END FROM qn.h ORDER BY id;
:last

-- ---------------------------------------------------------------- the same values, heap and mirror
SET quicksilver.route = heap;
SELECT count(*), sum(a), sum(c), min(b), max(g) FROM qn.h;
SET quicksilver.route = auto;
SELECT count(*), sum(a), sum(c), min(b), max(g) FROM qn.h;
:last

-- ---------------------------------------------------------------- lineitem-shaped (TPC-H Q6 and Q1 shapes)
CREATE TABLE qn.li (id int PRIMARY KEY, price numeric(15,2), disc numeric(15,2), tax numeric(15,2),
                    qty numeric(15,2), sd date);
INSERT INTO qn.li VALUES
  (1, 901.00, 0.04, 0.02, 17.00, '1994-03-13'),
  (2, 38432.19, 0.05, 0.00, 36.00, '1994-12-31'),
  (3, 1278.25, 0.07, 0.08, 24.00, '1995-06-01'),
  (4, 99999999999.99, 0.10, 0.08, 1.00, '1992-01-02'),
  (5, 0.01, 0.00, 0.00, 50.00, '1998-08-01'),
  (6, 55555.55, 0.06, 0.04, 23.00, '1994-07-04');
CREATE VIEW qnm.li AS
  SELECT r['id']::int AS id, r['price']::numeric(15,2) AS price, r['disc']::numeric(15,2) AS disc,
         r['tax']::numeric(15,2) AS tax, r['qty']::numeric(15,2) AS qty, r['sd']::date AS sd
  FROM duckdb.query($$ SELECT * FROM (VALUES
      (1, CAST(901.00 AS DECIMAL(15,2)), CAST(0.04 AS DECIMAL(15,2)), CAST(0.02 AS DECIMAL(15,2)), CAST(17.00 AS DECIMAL(15,2)), DATE '1994-03-13'),
      (2, CAST(38432.19 AS DECIMAL(15,2)), CAST(0.05 AS DECIMAL(15,2)), CAST(0.00 AS DECIMAL(15,2)), CAST(36.00 AS DECIMAL(15,2)), DATE '1994-12-31'),
      (3, CAST(1278.25 AS DECIMAL(15,2)), CAST(0.07 AS DECIMAL(15,2)), CAST(0.08 AS DECIMAL(15,2)), CAST(24.00 AS DECIMAL(15,2)), DATE '1995-06-01'),
      (4, CAST(99999999999.99 AS DECIMAL(15,2)), CAST(0.10 AS DECIMAL(15,2)), CAST(0.08 AS DECIMAL(15,2)), CAST(1.00 AS DECIMAL(15,2)), DATE '1992-01-02'),
      (5, CAST(0.01 AS DECIMAL(15,2)), CAST(0.00 AS DECIMAL(15,2)), CAST(0.00 AS DECIMAL(15,2)), CAST(50.00 AS DECIMAL(15,2)), DATE '1998-08-01'),
      (6, CAST(55555.55 AS DECIMAL(15,2)), CAST(0.06 AS DECIMAL(15,2)), CAST(0.04 AS DECIMAL(15,2)), CAST(23.00 AS DECIMAL(15,2)), DATE '1994-07-04')
    ) t(id, price, disc, tax, qty, sd) $$) r;
SELECT quicksilver.register_mirror('qn.li', 'qnm.li', 1000000000000);
SELECT quicksilver.report_applied_lsn('qn.li', pg_current_wal_lsn());
-- TPC-H Q6, as written in the benchmark: the product is summed; the sum is a single row
SET quicksilver.route = heap;
SELECT sum(price * disc) AS revenue FROM qn.li WHERE sd >= CAST('1994-01-01' AS date)
  AND sd < CAST('1995-01-01' AS date) AND disc BETWEEN 0.05 AND 0.07 AND qty < 24;
SET quicksilver.route = auto;
SELECT sum(price * disc) AS revenue FROM qn.li WHERE sd >= CAST('1994-01-01' AS date)
  AND sd < CAST('1995-01-01' AS date) AND disc BETWEEN 0.05 AND 0.07 AND qty < 24;
:last
-- TPC-H Q1's sum shape: the product of three numerics, in an aggregate's argument
SET quicksilver.route = heap;
SELECT sum(price * (1 - disc) * (1 + tax)) AS charge, sum(price * (1 - disc)) AS disc_price
  FROM qn.li WHERE sd <= CAST('1998-09-02' AS date);
SET quicksilver.route = auto;
SELECT sum(price * (1 - disc) * (1 + tax)) AS charge, sum(price * (1 - disc)) AS disc_price
  FROM qn.li WHERE sd <= CAST('1998-09-02' AS date);
:last

-- ---------------------------------------------------------------- overflow of DECIMAL(38)
-- c * c of the last row is 10^70: DuckDB raises an error. Inside an aggregate the error comes before any
-- row is sent, so the heap answers, with no error at the client.
CREATE TABLE qn.big (id int PRIMARY KEY, c numeric(38,4));
INSERT INTO qn.big VALUES (1, 2.5), (2, -3.25), (3, 1000.0001),
  (4, 9999999999999999999999999999999999.9999);
CREATE VIEW qnm.big AS
  SELECT r['id']::int AS id, r['c']::numeric(38,4) AS c
  FROM duckdb.query($$ SELECT * FROM (VALUES
      (1, CAST(2.5 AS DECIMAL(38,4))), (2, CAST(-3.25 AS DECIMAL(38,4))), (3, CAST(1000.0001 AS DECIMAL(38,4))),
      (4, CAST(9999999999999999999999999999999999.9999 AS DECIMAL(38,4)))) t(id, c) $$) r;
SELECT quicksilver.register_mirror('qn.big', 'qnm.big', 1000000000000);
SELECT quicksilver.report_applied_lsn('qn.big', pg_current_wal_lsn());
SET quicksilver.route = heap;
SELECT sum(c * c) FROM qn.big;
SET quicksilver.route = auto;
SELECT sum(c * c) FROM qn.big;
:last
-- ORDER BY: the sort consumes every row before the first one is sent, so the same holds
SELECT id, c * c FROM qn.big ORDER BY id;
:last
-- no ORDER BY, no aggregate: rows stream. The overflow is in the last row, after rows that would
-- have been sent, so the statement stays on the heap
SELECT id, c * c FROM qn.big;
:last
SELECT id FROM qn.big WHERE c * c > 1;
:last
-- an aggregate over the same filter: the filter runs before any row is sent
SELECT count(*) FROM qn.big WHERE c * c > 1;
:last

-- the fabricated mirrors go: their registry rows would wait for a sidecar that is not there
DROP SCHEMA qn CASCADE;
DROP SCHEMA qnm CASCADE;
SELECT quicksilver.prune() \g /dev/null
-- the session's setting is the test's own: back to the defaults
RESET quicksilver.min_cost;
RESET quicksilver.min_rows;
RESET quicksilver.freshness_wait;
SET quicksilver.route = auto;
