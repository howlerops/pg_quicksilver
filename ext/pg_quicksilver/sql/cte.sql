-- Non-recursive common table expressions (feature cte) are routed, and the mirror answers as the heap
-- does. A recursive CTE and a data-modifying one stay on the heap, and so does a CTE that reads a
-- relation with no mirror. The mirror is a stand-in built from VALUES that holds exactly the heap's rows
-- (with NULLs, duplicates, ties, and uuids over the whole range), so each statement is run on the heap
-- and then on the mirror, and the two answers must be identical. The decision is printed after each run.
\set last 'SELECT side, reason, detail FROM quicksilver.last_decision();'
SET client_min_messages = warning;
SET search_path = public;
CREATE SCHEMA cte;
CREATE SCHEMA ctem;
CREATE TABLE cte.h (id int PRIMARY KEY, g int, v numeric(10,2), k uuid, b text);
INSERT INTO cte.h VALUES
  (1, 1, 1.50, 'ffffffff-ffff-ffff-ffff-ffffffffffff', 'x'),
  (2, 1, 2.50, '00000000-0000-0000-0000-000000000000', NULL),
  (3, NULL, 0.00, '80000000-0000-0000-0000-000000000000', 'x'),
  (4, 2, NULL, NULL, 'y'),
  (5, 2, 2.50, '7fffffff-ffff-ffff-ffff-ffffffffffff', 'x'),
  (6, 3, 9999999.99, '1234abcd-0000-4000-8000-000000000001', 'z'),
  (7, 3, 2.50, '1234abcd-0000-4000-8000-000000000001', 'z');
CREATE VIEW ctem.h AS
  SELECT r['id']::int AS id, r['g']::int AS g, r['v']::numeric(10,2) AS v, r['k']::uuid AS k, r['b']::text AS b
  FROM duckdb.query($$ SELECT * FROM (VALUES
    (1, CAST(1 AS INTEGER), CAST(1.50 AS DECIMAL(10,2)), CAST('ffffffff-ffff-ffff-ffff-ffffffffffff' AS UUID), 'x'),
    (2, 1, 2.50, CAST('00000000-0000-0000-0000-000000000000' AS UUID), CAST(NULL AS VARCHAR)),
    (3, CAST(NULL AS INTEGER), 0.00, CAST('80000000-0000-0000-0000-000000000000' AS UUID), 'x'),
    (4, 2, CAST(NULL AS DECIMAL(10,2)), CAST(NULL AS UUID), 'y'),
    (5, 2, 2.50, CAST('7fffffff-ffff-ffff-ffff-ffffffffffff' AS UUID), 'x'),
    (6, 3, 9999999.99, CAST('1234abcd-0000-4000-8000-000000000001' AS UUID), 'z'),
    (7, 3, 2.50, CAST('1234abcd-0000-4000-8000-000000000001' AS UUID), 'z')) t(id, g, v, k, b) $$) r;
SELECT quicksilver.register_mirror('cte.h', 'ctem.h', 1000000000000);
SELECT quicksilver.report_applied_lsn('cte.h', pg_current_wal_lsn());
SET quicksilver.route = mirror;

-- ---------------------------------------------------------------- routed: heap, then mirror
-- one CTE, read once, in the outer statement's FROM
SET quicksilver.route = heap;
WITH c AS (SELECT g, count(*) AS n FROM cte.h GROUP BY g) SELECT g, n FROM c ORDER BY g NULLS FIRST, n;
SET quicksilver.route = mirror;
WITH c AS (SELECT g, count(*) AS n FROM cte.h GROUP BY g) SELECT g, n FROM c ORDER BY g NULLS FIRST, n;
:last

-- a CTE read twice (a self join of the CTE), and the CTE's own column list
SET quicksilver.route = heap;
WITH c(a, t) AS (SELECT id, v FROM cte.h WHERE v IS NOT NULL) SELECT count(*), sum(x.t) FROM c x JOIN c y ON x.t = y.t;
SET quicksilver.route = mirror;
WITH c(a, t) AS (SELECT id, v FROM cte.h WHERE v IS NOT NULL) SELECT count(*), sum(x.t) FROM c x JOIN c y ON x.t = y.t;
:last

-- chained CTEs, one of them over the other, with an aggregate of an aggregate
SET quicksilver.route = heap;
WITH a1 AS (SELECT id, g FROM cte.h), b1 AS (SELECT g, count(*) AS n FROM a1 GROUP BY g) SELECT g IS NULL, n FROM b1 ORDER BY 1, 2;
SET quicksilver.route = mirror;
WITH a1 AS (SELECT id, g FROM cte.h), b1 AS (SELECT g, count(*) AS n FROM a1 GROUP BY g) SELECT g IS NULL, n FROM b1 ORDER BY 1, 2;
:last

-- MATERIALIZED and NOT MATERIALIZED: the rows do not depend on which
SET quicksilver.route = heap;
WITH c AS MATERIALIZED (SELECT id, k FROM cte.h WHERE g IS NOT NULL) SELECT count(*), count(k) FROM c;
WITH c AS NOT MATERIALIZED (SELECT id, k FROM cte.h WHERE g IS NOT NULL) SELECT count(*), count(k) FROM c;
SET quicksilver.route = mirror;
WITH c AS MATERIALIZED (SELECT id, k FROM cte.h WHERE g IS NOT NULL) SELECT count(*), count(k) FROM c;
WITH c AS NOT MATERIALIZED (SELECT id, k FROM cte.h WHERE g IS NOT NULL) SELECT count(*), count(k) FROM c;
:last

-- a CTE inside a subquery, and in EXISTS
SET quicksilver.route = heap;
SELECT count(*) FROM cte.h o WHERE o.g IN (WITH x AS (SELECT g FROM cte.h WHERE v > 2) SELECT g FROM x);
SELECT count(*) FROM cte.h o WHERE EXISTS (WITH x AS (SELECT id FROM cte.h WHERE k IS NULL) SELECT 1 FROM x WHERE x.id = o.id);
SET quicksilver.route = mirror;
SELECT count(*) FROM cte.h o WHERE o.g IN (WITH x AS (SELECT g FROM cte.h WHERE v > 2) SELECT g FROM x);
SELECT count(*) FROM cte.h o WHERE EXISTS (WITH x AS (SELECT id FROM cte.h WHERE k IS NULL) SELECT 1 FROM x WHERE x.id = o.id);
:last

-- a window function inside the CTE
SET quicksilver.route = heap;
WITH w AS (SELECT id, g, row_number() OVER (PARTITION BY g ORDER BY v DESC NULLS LAST, id) AS rn FROM cte.h)
  SELECT count(*), sum(rn) FROM w WHERE rn = 1;
SET quicksilver.route = mirror;
WITH w AS (SELECT id, g, row_number() OVER (PARTITION BY g ORDER BY v DESC NULLS LAST, id) AS rn FROM cte.h)
  SELECT count(*), sum(rn) FROM w WHERE rn = 1;
:last

-- a CTE whose name is a mirrored table's name: the CTE is the one the statement reads
SET quicksilver.route = heap;
WITH h AS (SELECT id FROM cte.h WHERE id < 3) SELECT count(*) FROM h;
SET quicksilver.route = mirror;
WITH h AS (SELECT id FROM cte.h WHERE id < 3) SELECT count(*) FROM h;
:last

-- a CTE that is not used: no answer depends on it
SET quicksilver.route = heap;
WITH unused AS (SELECT g FROM cte.h) SELECT count(*) FROM cte.h;
SET quicksilver.route = mirror;
WITH unused AS (SELECT g FROM cte.h) SELECT count(*) FROM cte.h;
:last

-- ---------------------------------------------------------------- must stay on the heap
-- a recursive CTE: not on the list
WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 5) SELECT count(*), sum(n) FROM r, cte.h WHERE cte.h.id = 1;
:last
-- a data-modifying CTE: not a plain SELECT
WITH d AS (UPDATE cte.h SET g = g WHERE id = 1 RETURNING id) SELECT count(*) FROM d;
:last
-- a CTE with a limit and no order: not on the list either
WITH t AS (SELECT id FROM cte.h LIMIT 2) SELECT count(*) FROM t;
:last
-- a CTE that reads a relation with no mirror: the heap, with the reason
CREATE TABLE cte.nomirror (id int PRIMARY KEY);
WITH t AS (SELECT id FROM cte.nomirror) SELECT count(*) FROM t JOIN cte.h ON cte.h.id = t.id;
:last

-- ---------------------------------------------------------------- the list itself
-- the reason on the heap names the construct; no rows means the allowlist covers it
SELECT * FROM quicksilver.unsafe_constructs('WITH c AS (SELECT g FROM cte.h) SELECT g FROM c');
SELECT * FROM quicksilver.unsafe_constructs('WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 5) SELECT n FROM r');

RESET quicksilver.route;
DROP SCHEMA cte CASCADE;
DROP SCHEMA ctem CASCADE;
