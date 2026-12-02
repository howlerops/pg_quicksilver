-- A prepared statement that folds the clock, reused in later transactions (docs/40, "Time values").
-- Its time values are parameters of the mirror statement, evaluated when the plan starts, in the
-- transaction and the TimeZone that run it: a plan made in one transaction is answered by the mirror
-- in the next one, with that transaction's now(). EXPLAIN ANALYZE shows what each execution did:
-- "Quicksilver: mirror", or the heap and why. Each routed answer is compared with the heap's, in the
-- same transaction, so the expected output depends on no clock: it holds decisions and equalities.
--
-- The rows are placed relative to the clock: row 2 is one second in the future when the table is
-- made, and the statements compare with now() - 1 second. Row 2 counts while now() is before the
-- table's instant plus 1 second; a pause of 2.5 seconds puts the later transactions past it. A plan
-- that kept the first transaction's value would still count row 2 after the pause; the right answer
-- leaves it out.
SET client_min_messages = warning;
-- the instants below are written as text into the mirror's VALUES: in ISO form, which DuckDB reads
SET TimeZone = 'UTC';
SET DateStyle = 'ISO, YMD';
CREATE SCHEMA qtr;
CREATE SCHEMA qtrm;
SELECT now() - interval '1 day' AS t1, now() + interval '1 second' AS t2, now() + interval '1 hour' AS t3 \gset
CREATE TABLE qtr.h (id int PRIMARY KEY, ts timestamptz NOT NULL, d date NOT NULL);
INSERT INTO qtr.h VALUES (1, :'t1', date '2000-01-01'), (2, :'t2', date '2000-01-02'), (3, :'t3', date '2000-01-03');
-- the mirror's VALUES are the table's own instants, read inside the block: no clock in the echoed text
DO $d$
DECLARE
  v text;
BEGIN
  SELECT format($f$CREATE VIEW qtrm.h AS SELECT r['id']::int AS id, r['ts']::timestamptz AS ts, r['d']::date AS d
    FROM duckdb.query($q$ SELECT * FROM (VALUES (1, TIMESTAMPTZ %1$L, DATE '2000-01-01'), (2, TIMESTAMPTZ %2$L, DATE '2000-01-02'),
    (3, TIMESTAMPTZ %3$L, DATE '2000-01-03')) t(id, ts, d) $q$) r$f$,
    (SELECT ts FROM qtr.h WHERE id = 1), (SELECT ts FROM qtr.h WHERE id = 2), (SELECT ts FROM qtr.h WHERE id = 3))
    INTO v;
  EXECUTE v;
END
$d$;
SELECT quicksilver.register_mirror('qtr.h', 'qtrm.h', 100000000);
SELECT quicksilver.report_applied_lsn('qtr.h', pg_current_wal_lsn());
SELECT quicksilver.forget_last();
SET quicksilver.route = mirror;

-- 1. plan_cache_mode auto: planned here, and reused in a later transaction (the generic plan is kept)
PREPARE qa AS SELECT count(*) AS n FROM qtr.h WHERE ts > now() - interval '1 second';
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) EXECUTE qa;
SELECT pg_sleep(2.5);
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) EXECUTE qa;
SELECT generic_plans, custom_plans FROM pg_prepared_statements WHERE name = 'qa';
BEGIN;
EXECUTE qa \gset routed_
SET LOCAL quicksilver.route = heap;
EXECUTE qa \gset heap_
SELECT :'routed_n' = :'heap_n' AS same_as_heap;
COMMIT;
DEALLOCATE qa;

-- 2. force_generic_plan: the generic plan is kept from the first execution on
SET plan_cache_mode = force_generic_plan;
PREPARE qg AS SELECT count(*) AS n, coalesce(sum(id), 0) AS s FROM qtr.h WHERE ts > now() - interval '1 second';
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) EXECUTE qg;
SELECT pg_sleep(2.5);
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) EXECUTE qg;
BEGIN;
EXECUTE qg \gset routed_
SET LOCAL quicksilver.route = heap;
EXECUTE qg \gset heap_
SELECT :'routed_n' = :'heap_n' AND :'routed_s' = :'heap_s' AS same_as_heap, :'routed_n' AS n_routed;
COMMIT;
DEALLOCATE qg;
SET plan_cache_mode = auto;

-- 3. CURRENT_DATE in a prepared statement reused across a TimeZone change: the answer is the heap's in
--    the new zone, and the zone is the session's at the time of the execution
PREPARE qz AS SELECT count(*) AS n, coalesce(sum(id), 0) AS s FROM qtr.h
  WHERE d <= CURRENT_DATE AND ts > now() - interval '1 second';
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) EXECUTE qz;
SET TimeZone = 'America/New_York';
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) EXECUTE qz;
BEGIN;
EXECUTE qz \gset routed_
SET LOCAL quicksilver.route = heap;
EXECUTE qz \gset heap_
SELECT :'routed_n' = :'heap_n' AND :'routed_s' = :'heap_s' AS same_as_heap_new_york, :'routed_n' AS n_routed;
COMMIT;
SET TimeZone = 'UTC';
DEALLOCATE qz;

-- 4. a cursor over the statement, and EXPLAIN without ANALYZE of a prepared statement
PREPARE qc AS SELECT id FROM qtr.h WHERE ts > now() - interval '1 second' ORDER BY id;
EXPLAIN (COSTS OFF) EXECUTE qc;
BEGIN;
DECLARE cur CURSOR FOR SELECT id FROM qtr.h WHERE ts > now() - interval '1 second' ORDER BY id;
FETCH ALL FROM cur;
CLOSE cur;
COMMIT;
DEALLOCATE qc;

-- 5. a READ COMMITTED transaction block: routed, with the value of its own transaction
BEGIN ISOLATION LEVEL READ COMMITTED;
PREPARE qb AS SELECT count(*) AS n FROM qtr.h WHERE ts > now() - interval '1 second';
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) EXECUTE qb;
COMMIT;
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) EXECUTE qb;
DEALLOCATE qb;

-- 6. two executions in one transaction: both routed, the same transaction's value
BEGIN;
PREPARE qt AS SELECT count(*) AS n FROM qtr.h WHERE ts > now() - interval '1 second';
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) EXECUTE qt;
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) EXECUTE qt;
COMMIT;
DEALLOCATE qt;

-- the registry follows the schemas
DROP SCHEMA qtr CASCADE;
DROP SCHEMA qtrm CASCADE;
SELECT quicksilver.prune() \g /dev/null
