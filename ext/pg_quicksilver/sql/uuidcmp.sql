-- uuid ordering (operators <, <=, >, >= on uuid, and ORDER BY uuid) is routed. DuckDB orders UUIDs
-- byte by byte, as PostgreSQL does (validate/covstruct/uuid_order.py checks 85,542 values across the whole
-- range). The mirror is a stand-in built from VALUES that holds exactly the heap's rows: uuids starting with
-- 00 through ff, the edges, NULLs, and duplicates. Each statement runs on the heap and then on the mirror,
-- and the answers must be identical. The decision is printed after each run.
\set last 'SELECT side, reason, detail FROM quicksilver.last_decision();'
SET client_min_messages = warning;
SET search_path = public;
CREATE SCHEMA uc;
CREATE SCHEMA ucm;
CREATE TABLE uc.h (id uuid PRIMARY KEY, k uuid, n int);
INSERT INTO uc.h VALUES
  ('ffffffff-ffff-ffff-ffff-ffffffffffff', '00000000-0000-0000-0000-000000000000', 1),
  ('00000000-0000-0000-0000-000000000000', 'ffffffff-ffff-ffff-ffff-ffffffffffff', 2),
  ('80000000-0000-0000-0000-000000000000', '80000000-0000-0000-0000-000000000000', 3),
  ('7fffffff-ffff-ffff-ffff-ffffffffffff', NULL, 4),
  ('80000000-0000-0000-0000-000000000001', '7fffffff-ffff-ffff-ffff-fffffffffffe', 5),
  ('8fffffff-0000-0000-0000-000000000000', '8fffffff-0000-0000-0000-000000000000', NULL),
  ('a0000000-0000-0000-0000-000000000000', '3b000000-0000-0000-0000-000000000000', 6),
  ('0f000000-0000-0000-0000-000000000000', NULL, 7),
  ('1234abcd-0000-4000-8000-000000000001', '1234abcd-0000-4000-8000-000000000001', 8),
  ('1234abcd-0000-4000-8000-000000000002', '01000000-0000-0000-0000-000000000000', 9);
CREATE VIEW ucm.h AS
  SELECT r['id']::uuid AS id, r['k']::uuid AS k, r['n']::int AS n
  FROM duckdb.query($$ SELECT * FROM (VALUES
    (CAST('ffffffff-ffff-ffff-ffff-ffffffffffff' AS UUID), CAST('00000000-0000-0000-0000-000000000000' AS UUID), 1),
    (CAST('00000000-0000-0000-0000-000000000000' AS UUID), CAST('ffffffff-ffff-ffff-ffff-ffffffffffff' AS UUID), 2),
    (CAST('80000000-0000-0000-0000-000000000000' AS UUID), CAST('80000000-0000-0000-0000-000000000000' AS UUID), 3),
    (CAST('7fffffff-ffff-ffff-ffff-ffffffffffff' AS UUID), CAST(NULL AS UUID), 4),
    (CAST('80000000-0000-0000-0000-000000000001' AS UUID), CAST('7fffffff-ffff-ffff-ffff-fffffffffffe' AS UUID), 5),
    (CAST('8fffffff-0000-0000-0000-000000000000' AS UUID), CAST('8fffffff-0000-0000-0000-000000000000' AS UUID), CAST(NULL AS INTEGER)),
    (CAST('a0000000-0000-0000-0000-000000000000' AS UUID), CAST('3b000000-0000-0000-0000-000000000000' AS UUID), 6),
    (CAST('0f000000-0000-0000-0000-000000000000' AS UUID), CAST(NULL AS UUID), 7),
    (CAST('1234abcd-0000-4000-8000-000000000001' AS UUID), CAST('1234abcd-0000-4000-8000-000000000001' AS UUID), 8),
    (CAST('1234abcd-0000-4000-8000-000000000002' AS UUID), CAST('01000000-0000-0000-0000-000000000000' AS UUID), 9)
  ) t(id, k, n) $$) r;
SELECT quicksilver.register_mirror('uc.h', 'ucm.h', 1000000000000);
SELECT quicksilver.report_applied_lsn('uc.h', pg_current_wal_lsn());
SET quicksilver.route = mirror;

-- ---------------------------------------------------------------- routed: heap, then mirror
-- ORDER BY uuid, ascending and descending, with the whole range present
SET quicksilver.route = heap;
SELECT id, n FROM uc.h ORDER BY id;
SET quicksilver.route = mirror;
SELECT id, n FROM uc.h ORDER BY id;
:last

SET quicksilver.route = heap;
SELECT id FROM uc.h ORDER BY id DESC, n NULLS LAST LIMIT 4;
SET quicksilver.route = mirror;
SELECT id FROM uc.h ORDER BY id DESC, n NULLS LAST LIMIT 4;
:last

-- the four comparisons against literals on both sides of the sign bit
SET quicksilver.route = heap;
SELECT count(*) FILTER (WHERE id < '80000000-0000-0000-0000-000000000000'),
       count(*) FILTER (WHERE id <= '80000000-0000-0000-0000-000000000000'),
       count(*) FILTER (WHERE id > '7fffffff-ffff-ffff-ffff-ffffffffffff'),
       count(*) FILTER (WHERE id >= '7fffffff-ffff-ffff-ffff-ffffffffffff') FROM uc.h;
SET quicksilver.route = mirror;
SELECT count(*) FILTER (WHERE id < '80000000-0000-0000-0000-000000000000'),
       count(*) FILTER (WHERE id <= '80000000-0000-0000-0000-000000000000'),
       count(*) FILTER (WHERE id > '7fffffff-ffff-ffff-ffff-ffffffffffff'),
       count(*) FILTER (WHERE id >= '7fffffff-ffff-ffff-ffff-ffffffffffff') FROM uc.h;
:last

-- two columns of the same table, and a join on <
SET quicksilver.route = heap;
SELECT a.n, b.n FROM uc.h a JOIN uc.h b ON a.id < b.id WHERE a.n IS NOT NULL AND b.n IS NOT NULL ORDER BY a.n, b.n;
SET quicksilver.route = mirror;
SELECT a.n, b.n FROM uc.h a JOIN uc.h b ON a.id < b.id WHERE a.n IS NOT NULL AND b.n IS NOT NULL ORDER BY a.n, b.n;
:last

-- BETWEEN is two comparisons; the NULL key is excluded by both engines
SET quicksilver.route = heap;
SELECT n FROM uc.h WHERE k BETWEEN '3b000000-0000-0000-0000-000000000000' AND 'a0000000-0000-0000-0000-000000000000' ORDER BY n;
SET quicksilver.route = mirror;
SELECT n FROM uc.h WHERE k BETWEEN '3b000000-0000-0000-0000-000000000000' AND 'a0000000-0000-0000-0000-000000000000' ORDER BY n;
:last

-- ---------------------------------------------------------------- must stay on the heap
-- min and max of a uuid: no aggregate on the list for it
SELECT min(id), max(id) FROM uc.h;
:last
-- a uuid compared as text: the cast is not on the list
SELECT count(*) FROM uc.h WHERE id::text < 'x';
:last

-- ---------------------------------------------------------------- the list itself
SELECT * FROM quicksilver.unsafe_constructs('SELECT n FROM uc.h WHERE id < $1 ORDER BY id');

RESET quicksilver.route;
DROP SCHEMA uc CASCADE;
DROP SCHEMA ucm CASCADE;
