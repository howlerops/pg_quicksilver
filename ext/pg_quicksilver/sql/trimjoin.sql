-- Column trimming with joins and with join-domain companions (qs_mirror_subquery, docs/40 "What a wide
-- table costs"). A JOIN names its inputs' columns by number (joinleftcols, joinrightcols, joinaliasvars),
-- and a table with join-domain companions has them after the heap's columns; the subquery of each is
-- now trimmed to the columns the statement reads, and the numbers are renumbered with them. Each shape
-- is run on the heap and then through the mirror; the two answers are printed one after the other and
-- must be identical. The mirrors are stand-ins built from range() with the same formulas as the heap
-- rows, so the output does not depend on which side answered.
-- Runs on the primary; the tables are the test's own.
\set last 'SELECT side, reason FROM quicksilver.last_decision();'
SET client_min_messages = warning;
SET search_path = public;
SET quicksilver.route = mirror;
SET quicksilver.negative_cache_ttl = 0;

CREATE SCHEMA tj;
CREATE SCHEMA tjm;

-- plain tables, int keys: five, four and four columns, with unmatched keys on both sides
CREATE TABLE tj.a (id int PRIMARY KEY, x int NOT NULL, y int NOT NULL, z int NOT NULL, w text NOT NULL);
CREATE TABLE tj.b (id int PRIMARY KEY, a_id int NOT NULL, v int NOT NULL, u int NOT NULL);
CREATE TABLE tj.c (id int PRIMARY KEY, b_id int NOT NULL, t int NOT NULL, s int NOT NULL);
INSERT INTO tj.a SELECT i, i % 7, i % 5, i % 3, 'r' || i FROM generate_series(1, 20) i;
INSERT INTO tj.b SELECT i, (i * 3) % 25, i % 4, i % 6 FROM generate_series(1, 18) i;
INSERT INTO tj.c SELECT i, (i * 5) % 22, i % 9, i % 2 FROM generate_series(1, 15) i;

CREATE VIEW tjm.a AS SELECT r['id']::int AS id, r['x']::int AS x, r['y']::int AS y, r['z']::int AS z, r['w']::text AS w
  FROM duckdb.query($$ SELECT i AS id, i % 7 AS x, i % 5 AS y, i % 3 AS z, 'r' || i AS w FROM range(1, 21) t(i) $$) r;
CREATE VIEW tjm.b AS SELECT r['id']::int AS id, r['a_id']::int AS a_id, r['v']::int AS v, r['u']::int AS u
  FROM duckdb.query($$ SELECT i AS id, (i * 3) % 25 AS a_id, i % 4 AS v, i % 6 AS u FROM range(1, 19) t(i) $$) r;
CREATE VIEW tjm.c AS SELECT r['id']::int AS id, r['b_id']::int AS b_id, r['t']::int AS t, r['s']::int AS s
  FROM duckdb.query($$ SELECT i AS id, (i * 5) % 22 AS b_id, i % 9 AS t, i % 2 AS s FROM range(1, 16) t(i) $$) r;
SELECT quicksilver.register_mirror('tj.a', 'tjm.a', 1000000000000);
SELECT quicksilver.register_mirror('tj.b', 'tjm.b', 1000000000000);
SELECT quicksilver.register_mirror('tj.c', 'tjm.c', 1000000000000);
SELECT quicksilver.report_applied_lsn('tj.a', pg_current_wal_lsn());
SELECT quicksilver.report_applied_lsn('tj.b', pg_current_wal_lsn());
SELECT quicksilver.report_applied_lsn('tj.c', pg_current_wal_lsn());

-- ---------------------------------------------------------------- joins: renumbered
-- inner join, columns of both sides
SELECT a.id, a.w, b.v FROM tj.a a JOIN tj.b b ON b.a_id = a.id ORDER BY 1, 2, 3;
:last
SET quicksilver.route = heap;
SELECT a.id, a.w, b.v FROM tj.a a JOIN tj.b b ON b.a_id = a.id ORDER BY 1, 2, 3;
SET quicksilver.route = mirror;

-- LEFT, RIGHT and FULL: the nulling side's columns, and the join's output above it
SELECT a.id, b.u FROM tj.a a LEFT JOIN tj.b b ON b.a_id = a.id ORDER BY 1, 2;
:last
SET quicksilver.route = heap;
SELECT a.id, b.u FROM tj.a a LEFT JOIN tj.b b ON b.a_id = a.id ORDER BY 1, 2;
SET quicksilver.route = mirror;
SELECT a.z, count(b.id) FROM tj.a a RIGHT JOIN tj.b b ON b.a_id = a.id GROUP BY a.z ORDER BY 1 NULLS FIRST;
:last
SET quicksilver.route = heap;
SELECT a.z, count(b.id) FROM tj.a a RIGHT JOIN tj.b b ON b.a_id = a.id GROUP BY a.z ORDER BY 1 NULLS FIRST;
SET quicksilver.route = mirror;
SELECT a.id, a.y, b.v FROM tj.a a FULL JOIN tj.b b ON b.a_id = a.id WHERE a.id IS NULL OR b.id IS NULL ORDER BY 1, 3;
:last
SET quicksilver.route = heap;
SELECT a.id, a.y, b.v FROM tj.a a FULL JOIN tj.b b ON b.a_id = a.id WHERE a.id IS NULL OR b.id IS NULL ORDER BY 1, 3;
SET quicksilver.route = mirror;

-- USING: a merged column, and the other side's columns of the same name
SELECT id, a.x, b.v FROM tj.a a JOIN tj.b b USING (id) ORDER BY 1;
:last
SET quicksilver.route = heap;
SELECT id, a.x, b.v FROM tj.a a JOIN tj.b b USING (id) ORDER BY 1;
SET quicksilver.route = mirror;
SELECT a.w FROM tj.a a FULL JOIN tj.a b USING (id) WHERE b.z = 2 ORDER BY 1;
:last
SET quicksilver.route = heap;
SELECT a.w FROM tj.a a FULL JOIN tj.a b USING (id) WHERE b.z = 2 ORDER BY 1;
SET quicksilver.route = mirror;

-- NATURAL: the common columns are x, y, z, w (every one of them) for a self join
SELECT count(*), sum(a.x) FROM tj.a a NATURAL JOIN tj.a b;
:last
SET quicksilver.route = heap;
SELECT count(*), sum(a.x) FROM tj.a a NATURAL JOIN tj.a b;
SET quicksilver.route = mirror;

-- aliases: the table alias and the column names of the join's output
SELECT p.id AS pid, q.v AS qv FROM tj.a AS p JOIN tj.b AS q ON q.a_id = p.id WHERE p.x = 3 ORDER BY 1, 2;
:last
SET quicksilver.route = heap;
SELECT p.id AS pid, q.v AS qv FROM tj.a AS p JOIN tj.b AS q ON q.a_id = p.id WHERE p.x = 3 ORDER BY 1, 2;
SET quicksilver.route = mirror;

-- three tables, the middle one joined twice
SELECT a.w, c.s, b.u FROM tj.a a JOIN tj.b b ON b.a_id = a.id JOIN tj.c c ON c.b_id = b.id WHERE a.z = 1 ORDER BY 1, 2, 3;
:last
SET quicksilver.route = heap;
SELECT a.w, c.s, b.u FROM tj.a a JOIN tj.b b ON b.a_id = a.id JOIN tj.c c ON c.b_id = b.id WHERE a.z = 1 ORDER BY 1, 2, 3;
SET quicksilver.route = mirror;
SELECT a.id, b.id, c.id FROM tj.a a LEFT JOIN tj.b b ON b.a_id = a.id LEFT JOIN tj.c c ON c.b_id = b.id ORDER BY 1, 2, 3 NULLS FIRST LIMIT 12;
:last
SET quicksilver.route = heap;
SELECT a.id, b.id, c.id FROM tj.a a LEFT JOIN tj.b b ON b.a_id = a.id LEFT JOIN tj.c c ON c.b_id = b.id ORDER BY 1, 2, 3 NULLS FIRST LIMIT 12;
SET quicksilver.route = mirror;

-- a whole-row reference to one side: the whole subquery, as before
SELECT a, b.v FROM tj.a a JOIN tj.b b ON b.a_id = a.id ORDER BY 1, 2 LIMIT 4;
:last
SET quicksilver.route = heap;
SELECT a, b.v FROM tj.a a JOIN tj.b b ON b.a_id = a.id ORDER BY 1, 2 LIMIT 4;
SET quicksilver.route = mirror;

-- an outer column read below the join, in a subquery and in a CTE
SELECT a.id, (SELECT max(c.t) FROM tj.c c WHERE c.b_id = a.id) AS m FROM tj.a a JOIN tj.b b ON b.a_id = a.id ORDER BY 1, 2;
:last
SET quicksilver.route = heap;
SELECT a.id, (SELECT max(c.t) FROM tj.c c WHERE c.b_id = a.id) AS m FROM tj.a a JOIN tj.b b ON b.a_id = a.id ORDER BY 1, 2;
SET quicksilver.route = mirror;
WITH j AS (SELECT a.z, b.u FROM tj.a a JOIN tj.b b ON b.a_id = a.id) SELECT z, sum(u) FROM j GROUP BY z ORDER BY 1;
:last
SET quicksilver.route = heap;
WITH j AS (SELECT a.z, b.u FROM tj.a a JOIN tj.b b ON b.a_id = a.id) SELECT z, sum(u) FROM j GROUP BY z ORDER BY 1;
SET quicksilver.route = mirror;

-- ---------------------------------------------------------------- join-domain companions
-- customers and orders: the uuid key is in the domain "cust", and the companions are the integers
-- the sidecar would write (the customer's index; the orders carry their customer's). Built from range().
CREATE TABLE tj.cust (id uuid PRIMARY KEY, region text COLLATE "C" NOT NULL, rank int NOT NULL);
CREATE TABLE tj.ord (id int PRIMARY KEY, cust uuid, amount int NOT NULL);
INSERT INTO tj.cust SELECT ('00000000-0000-0000-0000-' || lpad(i::text, 12, '0'))::uuid, CASE WHEN i % 2 = 0 THEN 'east' ELSE 'west' END, i * 10
  FROM generate_series(1, 6) i;
INSERT INTO tj.ord SELECT i, CASE WHEN i % 9 = 0 THEN NULL
  ELSE ('00000000-0000-0000-0000-' || lpad(((i * 7) % 8 + 1)::text, 12, '0'))::uuid END, i * 3
  FROM generate_series(1, 30) i;
CREATE VIEW tjm.cust AS
  SELECT r['id']::uuid AS id, (r['region'])::text COLLATE "C" AS region, r['rank']::int AS rank, r['__qs_d_id']::bigint AS "__qs_d_id"
  FROM duckdb.query($$ SELECT ('00000000-0000-0000-0000-' || lpad(i::text, 12, '0'))::uuid AS id,
      CASE WHEN i % 2 = 0 THEN 'east' ELSE 'west' END AS region, i * 10 AS rank, i::bigint AS __qs_d_id
    FROM range(1, 7) t(i) $$) r;
CREATE VIEW tjm.ord AS
  SELECT r['id']::int AS id, r['cust']::uuid AS cust, r['amount']::int AS amount, r['__qs_d_cust']::bigint AS "__qs_d_cust"
  FROM duckdb.query($$ SELECT i AS id,
      CASE WHEN i % 9 = 0 THEN NULL ELSE ('00000000-0000-0000-0000-' || lpad(((i * 7) % 8 + 1)::text, 12, '0'))::uuid END AS cust,
      i * 3 AS amount,
      CASE WHEN i % 9 = 0 THEN NULL ELSE (((i * 7) % 8 + 1))::bigint END AS __qs_d_cust
    FROM range(1, 31) t(i) $$) r;
SELECT quicksilver.register_mirror('tj.cust', 'tjm.cust', 1000000000000);
SELECT quicksilver.register_mirror('tj.ord', 'tjm.ord', 1000000000000);
INSERT INTO quicksilver.join_domains VALUES
  ('tj.cust'::regclass, 'id', 'cust', '__qs_d_id'),
  ('tj.ord'::regclass, 'cust', 'cust', '__qs_d_cust');
SELECT quicksilver.report_applied_lsn('tj.cust', pg_current_wal_lsn());
SELECT quicksilver.report_applied_lsn('tj.ord', pg_current_wal_lsn());
SELECT quicksilver.report_join_complete('tj.cust', 'id', true);
SELECT quicksilver.report_join_complete('tj.ord', 'cust', true);

-- no join on the domain: the orders' companion is not referenced, so the subquery is trimmed to the
-- heap's columns (before this change: the whole subquery, companions included)
SELECT count(*), sum(amount) FROM tj.ord WHERE id > 5;
:last
SELECT quicksilver.decision_work() AS work_count_star_ord;
SET quicksilver.route = heap;
SELECT count(*), sum(amount) FROM tj.ord WHERE id > 5;
SET quicksilver.route = mirror;
SELECT id, amount FROM tj.ord WHERE id < 4 ORDER BY id;
:last
SELECT quicksilver.decision_work() AS work_ord_ids;
SET quicksilver.route = heap;
SELECT id, amount FROM tj.ord WHERE id < 4 ORDER BY id;
SET quicksilver.route = mirror;

-- the rewrite active: the uuid equality is compared as the companions, and the subquery keeps them
SELECT c.region, sum(o.amount) FROM tj.cust c JOIN tj.ord o ON o.cust = c.id GROUP BY c.region ORDER BY 1;
:last
SET quicksilver.route = heap;
SELECT c.region, sum(o.amount) FROM tj.cust c JOIN tj.ord o ON o.cust = c.id GROUP BY c.region ORDER BY 1;
SET quicksilver.route = mirror;
SELECT c.region, o.id FROM tj.cust c, tj.ord o WHERE c.id = o.cust AND o.amount > 40 ORDER BY 2;
:last
SET quicksilver.route = heap;
SELECT c.region, o.id FROM tj.cust c, tj.ord o WHERE c.id = o.cust AND o.amount > 40 ORDER BY 2;
SET quicksilver.route = mirror;
-- the rewrite and an explicit join on the same domain columns, with a LEFT join
SELECT c.rank, count(o.id) FROM tj.cust c LEFT JOIN tj.ord o ON o.cust = c.id GROUP BY c.rank ORDER BY 1;
:last
SET quicksilver.route = heap;
SELECT c.rank, count(o.id) FROM tj.cust c LEFT JOIN tj.ord o ON o.cust = c.id GROUP BY c.rank ORDER BY 1;
SET quicksilver.route = mirror;

RESET quicksilver.route;
DELETE FROM quicksilver.join_domains WHERE heap IN ('tj.cust'::regclass, 'tj.ord'::regclass);
DELETE FROM quicksilver.mirrors WHERE heap IN ('tj.a'::regclass, 'tj.b'::regclass, 'tj.c'::regclass,
                                               'tj.cust'::regclass, 'tj.ord'::regclass);
DROP SCHEMA tj CASCADE;
DROP SCHEMA tjm CASCADE;
