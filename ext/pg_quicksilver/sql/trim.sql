-- The routed subquery carries only the columns the statement reads (qs_mirror_subquery), and the
-- work a decision does on a mirror entry does not grow with the table's width (quicksilver.decision_work).
-- Each shape is run on the heap and then through the mirror, and the two answers are printed one after
-- the other: they must be identical, and the expected output is the heap's. The mirror views hold exactly
-- the heap's values, so the output does not depend on which side answered. The decision is read after
-- the mirror run; the statement is not wrapped (a wrapper is part of the decision), so the answers are
-- printed rather than compared inside the statement.
-- Runs on the primary (docs/40, "Lock order"); the tables are the test's own.
SET client_min_messages = warning;
CREATE SCHEMA tr;
CREATE SCHEMA trm;

-- tr.w10 and tr.w500: an id and n - 1 integer columns, c_k = (g * k + k) % 1000 for g = 1..10
DO $outer$
DECLARE
	n int;
	nm text;
	defs text;
	vals text;
	mcols text;
	mvals text;
BEGIN
	FOREACH n IN ARRAY ARRAY[10, 500] LOOP
		nm := 'w' || n;
		SELECT string_agg(format('c%s int NOT NULL', k), ', ' ORDER BY k) INTO defs FROM generate_series(1, n - 1) k;
		EXECUTE format('CREATE TABLE tr.%I (id int PRIMARY KEY, %s)', nm, defs);
		SELECT string_agg(format('(g * %s + %s) %% 1000', k, k), ', ' ORDER BY k) INTO vals FROM generate_series(1, n - 1) k;
		EXECUTE format('INSERT INTO tr.%I SELECT g, %s FROM generate_series(1, 10) g', nm, vals);
		SELECT string_agg(format('r[%L]::int AS c%s', 'c' || k, k), ', ' ORDER BY k) INTO mcols FROM generate_series(1, n - 1) k;
		SELECT string_agg(format('(i * %s + %s) %% 1000 AS c%s', k, k, k), ', ' ORDER BY k) INTO mvals FROM generate_series(1, n - 1) k;
		EXECUTE format($v$CREATE VIEW trm.%I AS SELECT r['id']::int AS id, %s FROM duckdb.query($$ SELECT i AS id, %s FROM range(1, 11) t(i) $$) r$v$,
			nm, mcols, mvals);
		PERFORM quicksilver.register_mirror('tr.' || nm, 'trm.' || nm, 1000000000000);
		PERFORM quicksilver.report_applied_lsn('tr.' || nm, pg_current_wal_lsn());
	END LOOP;
END
$outer$;

-- the shapes: columns first, middle and last (w500 has c1..c499)
\set s1 'SELECT count(*) FROM tr.w500'
\set s2 'SELECT sum(c1) FROM tr.w500'
\set s3 'SELECT sum(c250), count(*) FROM tr.w500'
\set s4 'SELECT max(c499) FROM tr.w500 WHERE c498 > 3'
\set s5 'SELECT id, c250 FROM tr.w500 ORDER BY c250, id LIMIT 3'
\set s6 'SELECT c10, count(*), sum(c400) FROM tr.w500 GROUP BY c10 ORDER BY c10'
\set s7 'SELECT c2, count(*) FROM tr.w500 GROUP BY c2 HAVING sum(c300) > 0 ORDER BY c2'
\set s8 'SELECT count(*) FROM tr.w500 WHERE c7 IN (SELECT c8 FROM tr.w500 w2 WHERE w2.id < 5)'
\set s9 'SELECT count(*) FROM tr.w500 a WHERE EXISTS (SELECT 1 FROM tr.w500 b WHERE b.c7 = a.c8 AND b.id < 6)'
\set s10 'SELECT count(*) FROM tr.w500 a JOIN tr.w500 b ON a.c3 = b.c4 WHERE b.c499 > 0'
\set s11 'SELECT count(*), sum(b.c9) FROM tr.w500 a JOIN tr.w500 b ON a.id = b.id WHERE a.c498 > 500'
\set s12 'SELECT * FROM tr.w500 WHERE id < 3 ORDER BY id'
\set s13 'SELECT w500 FROM tr.w500 WHERE id < 3 ORDER BY id'
\set s14 'SELECT count(*) FROM tr.w500 WHERE id > 5'
\set s15 'SELECT s.m FROM (SELECT max(c321) AS m FROM tr.w500) s'
\set s16 'SELECT DISTINCT c3 FROM tr.w500 WHERE id < 6 ORDER BY 1'
\set s17 'WITH x AS (SELECT c3 AS v FROM tr.w500 WHERE c3 < 100) SELECT sum(v) FROM x'
\set s18 'SELECT sum(x) FROM tr.w500 AS t(id, x) WHERE id < 5'
\set s19 'SELECT count(*) FROM tr.w500 WHERE c1 BETWEEN 10 AND 900 AND c499 >= c498'
\set s20 'SELECT sum(c1), count(c2), max(c3) FROM tr.w10 WHERE c4 > 1'
\set s21 'SELECT id, sum(c4) OVER (PARTITION BY c5 ORDER BY id) FROM tr.w500 ORDER BY id'
\set s22 'SELECT c1, c499 FROM tr.w500 WHERE id = 7'

-- shape 1
SET quicksilver.route = heap;
:s1;
SET quicksilver.route = mirror;
:s1;
SELECT 'count(*) w500' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 2
SET quicksilver.route = heap;
:s2;
SET quicksilver.route = mirror;
:s2;
SELECT 'sum(c1) w500' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 3
SET quicksilver.route = heap;
:s3;
SET quicksilver.route = mirror;
:s3;
SELECT 'sum(c250), count(*) w500' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 4
SET quicksilver.route = heap;
:s4;
SET quicksilver.route = mirror;
:s4;
SELECT 'max(c499) where c498 w500' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 5
SET quicksilver.route = heap;
:s5;
SET quicksilver.route = mirror;
:s5;
SELECT 'order by c250 limit w500' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 6
SET quicksilver.route = heap;
:s6;
SET quicksilver.route = mirror;
:s6;
SELECT 'group by c10 w500' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 7
SET quicksilver.route = heap;
:s7;
SET quicksilver.route = mirror;
:s7;
SELECT 'having w500' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 8
SET quicksilver.route = heap;
:s8;
SET quicksilver.route = mirror;
:s8;
SELECT 'in sublink w500' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 9
SET quicksilver.route = heap;
:s9;
SET quicksilver.route = mirror;
:s9;
SELECT 'exists self w500' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 10
SET quicksilver.route = heap;
:s10;
SET quicksilver.route = mirror;
:s10;
SELECT 'self join c3 = c4 w500' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 11
SET quicksilver.route = heap;
:s11;
SET quicksilver.route = mirror;
:s11;
SELECT 'self join by id w500' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 12
SET quicksilver.route = heap;
:s12;
SET quicksilver.route = mirror;
:s12;
SELECT 'select * w500' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 13
SET quicksilver.route = heap;
:s13;
SET quicksilver.route = mirror;
:s13;
SELECT 'whole row w500' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 14
SET quicksilver.route = heap;
:s14;
SET quicksilver.route = mirror;
:s14;
SELECT 'no column w500' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 15
SET quicksilver.route = heap;
:s15;
SET quicksilver.route = mirror;
:s15;
SELECT 'subquery in from w500' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 16
SET quicksilver.route = heap;
:s16;
SET quicksilver.route = mirror;
:s16;
SELECT 'distinct w500' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 17
SET quicksilver.route = heap;
:s17;
SET quicksilver.route = mirror;
:s17;
SELECT 'cte w500' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 18
SET quicksilver.route = heap;
:s18;
SET quicksilver.route = mirror;
:s18;
SELECT 'column alias list w500' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 19
SET quicksilver.route = heap;
:s19;
SET quicksilver.route = mirror;
:s19;
SELECT 'two columns compared w500' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 20
SET quicksilver.route = heap;
:s20;
SET quicksilver.route = mirror;
:s20;
SELECT 'sum/count/max w10' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 21
SET quicksilver.route = heap;
:s21;
SET quicksilver.route = mirror;
:s21;
SELECT 'window w500' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 22
SET quicksilver.route = heap;
:s22;
SET quicksilver.route = mirror;
:s22;
SELECT 'two of 500 by id w500' AS shape, side, reason FROM quicksilver.last_decision();

-- A prepared statement with a parameter: six executions under the mirror (custom plans, then the generic
-- one), then the heap's answer for the same value
SET quicksilver.route = mirror;
PREPARE trp (int) AS SELECT sum(c1), count(*) FROM tr.w500 WHERE c2 > $1;
EXECUTE trp(1);
EXECUTE trp(1);
EXECUTE trp(1);
EXECUTE trp(1);
EXECUTE trp(1);
EXECUTE trp(1);
DEALLOCATE trp;
SET quicksilver.route = heap;
SELECT sum(c1), count(*) FROM tr.w500 WHERE c2 > 1;

-- The work of a decision, per table width. A statement that reads one column must do the same work at
-- 10 and at 500 columns once the table's entry has been fingerprinted: the second run of each is the one compared.
SET quicksilver.route = mirror;
SELECT sum(c1) FROM tr.w10 WHERE c1 > 1;
SELECT quicksilver.decision_work() AS first_w10;
SELECT sum(c1) FROM tr.w10 WHERE c1 > 1;
SELECT quicksilver.decision_work() AS work_w10 \gset
SELECT sum(c1) FROM tr.w500 WHERE c1 > 1;
SELECT quicksilver.decision_work() AS first_w500;
SELECT sum(c1) FROM tr.w500 WHERE c1 > 1;
SELECT quicksilver.decision_work() AS work_w500 \gset
SELECT :'work_w10'::jsonb = :'work_w500'::jsonb AS same_work_at_10_and_500, :'work_w500'::jsonb AS work_w500;

RESET quicksilver.route;
DELETE FROM quicksilver.mirrors WHERE heap IN ('tr.w10'::regclass, 'tr.w500'::regclass);
DROP SCHEMA tr CASCADE;
DROP SCHEMA trm CASCADE;
