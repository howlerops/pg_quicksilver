-- A DuckDB out-of-memory on a routed statement is answered from the heap, as any
-- other mirror failure is, with one WARNING per backend naming the class. The
-- statement needs no more memory than the heap does, so its answer is the heap's.
-- Superuser only: the limits are pg_duckdb settings, read when DuckDB starts in
-- the backend, so they are set before this session's first routed statement.
\set VERBOSITY terse
SET quicksilver.route = auto;
SET duckdb.max_memory = '1MB';
SET duckdb.memory_limit = '1MB';

-- DuckDB cannot work within the limit: the heap answers, with the same rows, and
-- the one WARNING names the class
SELECT count(*), sum(amount) FROM orders;
SELECT side, reason FROM quicksilver.last_decision();

-- the same backend again: the heap answers, and the WARNING is not repeated
SELECT count(*), sum(amount) FROM orders;
SELECT side, reason FROM quicksilver.last_decision();

-- The limits are read when the instance starts, so this session's instance is
-- replaced, by the procedure itself (the router's recycles are counted below).
RESET duckdb.max_memory;
RESET duckdb.memory_limit;
CALL duckdb.recycle_ddb();

-- A routed read that an error cuts short leaves its DuckDB result behind: the
-- mirror node is live when the transaction aborts (here statement_timeout fires
-- while the mirror's rows are being taken), so the instance is dirty, and the
-- next top-level SELECT replaces it before it is planned.
SET quicksilver.route = mirror;
-- the first routed statement attaches the lake, which takes longer than the timeout
-- below: the instance is warmed up first, so that the timeout cuts a mirror read short
SELECT count(*) FROM orders;
SELECT quicksilver.duck_recycles() AS recycles_before;
SET statement_timeout = '30ms';
SELECT * FROM orders;
SET statement_timeout = 0;
SELECT count(*) FROM orders;
SELECT side, reason FROM quicksilver.last_decision();
SELECT quicksilver.duck_recycles() AS recycles_after_abort;

-- Inside a transaction block the same recycle waits: it is made by the first
-- top-level SELECT after the block, not by a statement in it.
SET statement_timeout = '30ms';
BEGIN;
SELECT * FROM orders;
ROLLBACK;
SET statement_timeout = 0;
BEGIN;
SELECT count(*) FROM orders;
SELECT quicksilver.duck_recycles() AS recycles_in_block;
COMMIT;
SELECT quicksilver.duck_recycles() AS recycles_after_commit;
