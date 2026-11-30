-- A backend that changes the registry many times inside one DO block keeps
-- one registry generation at a time: the generations it retires are freed
-- at the next statement of the block (qs_retire_sweep), not when the block
-- ends. Every change is an update of quicksilver.mirrors, so every iteration
-- loads the registry again, and each load retires the generation before it.
SET quicksilver.route = 'auto';
CREATE SCHEMA rt;
CREATE SCHEMA rtm;
CREATE TABLE rt.h (id int PRIMARY KEY);
INSERT INTO rt.h SELECT g FROM generate_series(1, 10) g;
CREATE VIEW rtm.h AS SELECT r['id']::int AS id FROM duckdb.query($q$ SELECT g AS id FROM range(1, 11) g $q$) r;
SELECT quicksilver.register_mirror('rt.h', 'rtm.h');
SELECT quicksilver.report_applied_lsn('rt.h', pg_current_wal_lsn());

DO $$
DECLARE
  n int;
BEGIN
  FOR i IN 1..300 LOOP
    UPDATE quicksilver.mirrors SET enabled = NOT enabled WHERE heap = 'rt.h'::regclass;
    PERFORM count(*) FROM rt.h WHERE id < 5;
  END LOOP;
  -- counted inside the block: the statement that counts is itself a statement of it
  SELECT count(*) INTO n FROM pg_backend_memory_contexts WHERE name = 'quicksilver cache';
  PERFORM set_config('qs_retire.contexts', n::text, false);
END $$;
-- one generation in force, and the ones the block retired are gone (300 changes were made)
SELECT current_setting('qs_retire.contexts')::int <= 2 AS registry_generations_bounded;
SELECT count(*) AS rows_still_answered FROM rt.h WHERE id < 5;

DROP SCHEMA rt, rtm CASCADE;
SELECT quicksilver.prune();
