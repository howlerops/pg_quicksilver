-- pg_quicksilver 0.2
-- A fresh install. An existing 0.1 (any of the three shapes described in
-- pg_quicksilver--0.1--0.2.sql) is taken here by ALTER EXTENSION ... UPDATE, which adds
-- what this file has and that database lacks, and nothing else. A row a later release
-- adds must go into that release's upgrade script as well as here.
\echo Use "CREATE EXTENSION pg_quicksilver" to load this file. \quit

-- ---------------------------------------------------------------- the mirror role
-- The mirror side runs as this role (docs/40, "Ordinary roles"); the C code
-- switches to it around each call into pg_duckdb (QS_MIRROR_ROLE). It is
-- NOLOGIN, owns the mirror relations (the sidecar makes them so: go/cmd/
-- qs-mirror, quicksilver_mirror), holds no privilege on a heap table, and is
-- the one role an operator makes a member of duckdb.postgres_role:
--
--   GRANT <duckdb.postgres_role> TO quicksilver_mirror_reader;
--
-- No application role may be a member of that role: a member runs DuckDB
-- statements itself, and DuckDB can read every mirrored table's files.
-- Created only if absent, so that another database of the cluster that has
-- the extension does not fail; a role is cluster-wide and is not dropped with
-- the extension.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'quicksilver_mirror_reader') THEN
        CREATE ROLE quicksilver_mirror_reader NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION;
    END IF;
END
$$;

-- ---------------------------------------------------------------- registry
-- One row per mirrored heap table. The sidecar (or whoever publishes the
-- mirror) owns these rows. applied_lsn here is the durable copy, written on
-- the primary and read when a backend (re)loads the registry;
-- quicksilver.report_applied_lsn() is the live one: shared memory, no WAL,
-- works on a standby. The newer of the two is believed, except that a report
-- of 0/0 means "do not read this table's mirror on this node" and wins. The
-- sidecar reports and leaves the column NULL: every node has its own mirror
-- and the column is the same on all of them.
CREATE TABLE quicksilver.mirrors (
    heap           regclass PRIMARY KEY,
    mirror         regclass NOT NULL,
    applied_lsn    pg_lsn,
    max_lag_bytes  bigint CHECK (max_lag_bytes >= 0),   -- NULL: quicksilver.max_lag
    enabled        boolean NOT NULL DEFAULT true,
    -- Retired. For a type whose allowlist row has the option 'finite', a column
    -- is routable only if it is listed here. No row of the shipped allowlist
    -- has it any more: the mirror keeps +-infinity (docs/40). The sidecar does
    -- not maintain this column.
    finite_columns name[] NOT NULL DEFAULT '{}',
    note           text
);

-- ---------------------------------------------------------------- lakes
-- The DuckLake catalogs the mirror relations read. pg_duckdb's DuckDB lives in
-- the backend, so a lake has to be attached in every session before a mirror
-- relation over it can be planned. The extension does that itself, before it
-- first asks the mirror, and only where the catalog file exists: on a node
-- with no mirror (the primary) nothing is attached and nothing fails. The path
-- is the same on every instance. Written by the sidecar, on the primary.
CREATE TABLE quicksilver.lakes (
    alias    name PRIMARY KEY,
    catalog  text NOT NULL CHECK (catalog LIKE '/%')
);

-- One row per sidecar (pod): the tables it is configured for, and when it last
-- said so (go/cmd/qs-mirror/claims.go). The sidecars write it and the janitor on
-- the primary reads it, both under the registry's advisory lock; a row whose
-- tables nobody claims any more is what lets the janitor remove a registry row.
-- No trigger: a claim changes no routing, so it must not invalidate the registry.
CREATE TABLE quicksilver.sidecar_claims (
    node    text PRIMARY KEY,
    tables  text[] NOT NULL,
    seen    timestamptz NOT NULL
);
REVOKE ALL ON quicksilver.sidecar_claims FROM PUBLIC;


-- ---------------------------------------------------------------- allowlist
-- What the mirror is known to answer exactly as PostgreSQL does. This is data:
-- a statement is routed only if every construct in its typed query tree has a
-- row here. Identity is the catalog object the ident resolves to with only
-- pg_catalog on the path, so it survives dump/restore and cannot be shadowed.
--
--   kind       ident (as regtype / regoperator / regprocedure print it)
--   type       integer
--   operator   =(integer,integer)
--   function   "numeric"(integer)          casts with a function are functions
--   aggregate  sum(integer)
--   window     row_number()
--   cast       integer->oid                binary (RelabelType) and, with option
--                                          'io', I/O conversions
--   node       BoolExpr                    an expression node type
--   feature    order_by                    a statement-level feature
--
-- collation_rule: what the entry requires of the collation its input is compared
-- under. none = the entry does not cover collatable input; any = insensitive;
-- deterministic = equality semantics; c = ordering, and the mirror only knows
-- byte order.
-- volatility: must be stated for anything that is not immutable; an entry that
-- says 'immutable' for a stable function is refused at load.
-- options:
--   typmod    type: its scale lives in the column, not the value. A column must
--             be declared with a precision; a literal must carry a decimal
--             point; CASE/COALESCE must not merge different scales.
--   finite    type: a column is routable only if quicksilver.mirrors lists it
--             in finite_columns. Not used by any shipped row (docs/40).
--   cmp       operator: a comparison. A bare literal or a cmp_only cast is
--             exact as its direct operand.
--   cmp_only  function: exact only as the direct operand of a cmp operator, or
--             of numeric + - * (the router casts it to DECIMAL(p,0): see
--             qs_widen_mutator, docs/40 "Exact numeric").
--   io        cast: also as an I/O conversion.
--   errors    PostgreSQL can raise an error from it (integer overflow) that the
--             mirror's optimizer may never evaluate. Routed only under
--             quicksilver.tolerate_lost_errors.
CREATE TABLE quicksilver.allowlist (
    kind         text NOT NULL CHECK (kind IN ('type','operator','function','aggregate','window','cast','node','feature','timezone','timezone_date')),
    ident        text NOT NULL,
    collation_rule text NOT NULL DEFAULT 'none' CHECK (collation_rule IN ('none','any','deterministic','c')),
    volatility   text NOT NULL DEFAULT 'immutable' CHECK (volatility IN ('immutable','stable','volatile')),
    options      text[] NOT NULL DEFAULT '{}',
    verified_by  text NOT NULL CHECK (verified_by <> ''),
    note         text,
    PRIMARY KEY (kind, ident)
);

REVOKE ALL ON quicksilver.mirrors, quicksilver.allowlist, quicksilver.lakes FROM PUBLIC;
SELECT pg_catalog.pg_extension_config_dump('quicksilver.lakes', '');
SELECT pg_catalog.pg_extension_config_dump('quicksilver.mirrors', '');
-- The allowlist is configuration, but a dump must not copy the seed: CREATE EXTENSION seeds the
-- shipped rows again when the dump is restored. So a dump carries what the operator changed, in two
-- tables, and nothing else (validate/upgrade/skew_test.py case 3):
--   allowlist_override  every row that differs from its shipped form: a shipped key whose row differs
--                       (by md5 in allowlist_shipped), and a key this release does not ship. The
--                       triggers below keep it.
--   allowlist_deleted   the shipped keys the operator deleted. The triggers below keep it.
-- The allowlist itself is dumped with a condition that selects no row. A restore applies
-- allowlist_override to the freshly seeded database through an UPDATE of the seeded row of its key
-- (allowlist_override_restore), and deletes the keys of allowlist_deleted again
-- (allowlist_deleted_restore). Nothing intercepts an INSERT on allowlist, so an operator's
-- ON CONFLICT on a shipped key means what it always did. The seed of the release being restored
-- into stays as it is: a shipped row the operator did not touch takes that release's shipped form.
CREATE TABLE quicksilver.allowlist_shipped (
    kind         text NOT NULL,
    ident        text NOT NULL,
    shipped_md5  text NOT NULL,   -- md5 of (collation_rule, volatility, options, verified_by, note) as seeded
    PRIMARY KEY (kind, ident)
);
REVOKE ALL ON quicksilver.allowlist_shipped FROM PUBLIC;
CREATE TABLE quicksilver.allowlist_override (
    kind            text NOT NULL,
    ident           text NOT NULL,
    collation_rule  text NOT NULL,
    volatility      text NOT NULL,
    options         text[] NOT NULL,
    verified_by     text NOT NULL,
    note            text,
    PRIMARY KEY (kind, ident)
);
REVOKE ALL ON quicksilver.allowlist_override FROM PUBLIC;
CREATE TABLE quicksilver.allowlist_deleted (
    kind   text NOT NULL,
    ident  text NOT NULL,
    PRIMARY KEY (kind, ident)
);
REVOKE ALL ON quicksilver.allowlist_deleted FROM PUBLIC;
SELECT pg_catalog.pg_extension_config_dump('quicksilver.allowlist', 'WHERE false');
SELECT pg_catalog.pg_extension_config_dump('quicksilver.allowlist_override', '');
SELECT pg_catalog.pg_extension_config_dump('quicksilver.allowlist_deleted', '');

CREATE FUNCTION quicksilver._changed() RETURNS trigger
    AS 'MODULE_PATHNAME', 'qs_changed' LANGUAGE C;
-- A change tells every backend (and every standby) to reread the table and to
-- discard the plans that were decided under it. An UPDATE of applied_lsn alone
-- does not: that column is only where a restarted server starts from, and the
-- sidecar may write it as often as it likes.
CREATE TRIGGER mirrors_changed AFTER INSERT OR DELETE OR TRUNCATE ON quicksilver.mirrors
    FOR EACH STATEMENT EXECUTE FUNCTION quicksilver._changed();
CREATE TRIGGER mirrors_updated AFTER UPDATE OF heap, mirror, max_lag_bytes, enabled, finite_columns ON quicksilver.mirrors
    FOR EACH STATEMENT EXECUTE FUNCTION quicksilver._changed();
-- A dump carries the registry's durable applied_lsn (the lines above), and a restore must not
-- bring one into another cluster: on a standby the router takes it as a floor (qs_load_mirrors,
-- and the Max with the report). A row that is inserted starts with none; the sidecar's
-- registration never sets it. validate/upgrade/skew_test.py case 3.
CREATE FUNCTION quicksilver.registry_row_fresh() RETURNS trigger
    LANGUAGE plpgsql AS $$ BEGIN NEW.applied_lsn := NULL; RETURN NEW; END $$;
CREATE TRIGGER mirrors_fresh BEFORE INSERT ON quicksilver.mirrors
    FOR EACH ROW EXECUTE FUNCTION quicksilver.registry_row_fresh();
CREATE TRIGGER lakes_changed AFTER INSERT OR UPDATE OR DELETE OR TRUNCATE ON quicksilver.lakes
    FOR EACH STATEMENT EXECUTE FUNCTION quicksilver._changed();
CREATE TRIGGER allowlist_changed AFTER INSERT OR UPDATE OR DELETE OR TRUNCATE ON quicksilver.allowlist
    FOR EACH STATEMENT EXECUTE FUNCTION quicksilver._changed();

-- ---------------------------------------------------------------- functions
CREATE FUNCTION quicksilver.register_mirror(heap regclass, mirror regclass, max_lag_bytes bigint DEFAULT NULL)
    RETURNS void LANGUAGE sql
    SET search_path = pg_catalog
    AS $$
    INSERT INTO quicksilver.mirrors AS m (heap, mirror, max_lag_bytes) VALUES ($1, $2, $3)
    ON CONFLICT (heap) DO UPDATE SET mirror = EXCLUDED.mirror, max_lag_bytes = EXCLUDED.max_lag_bytes, enabled = true;
$$;

CREATE FUNCTION quicksilver.report_applied_lsn(heap regclass, lsn pg_lsn) RETURNS void
    AS 'MODULE_PATHNAME', 'qs_report_applied_lsn' LANGUAGE C STRICT;

-- The same report with the last commit that changed the table at or before lsn
-- (docs/40, "Starting"): a statement past lsn may read the mirror when no change to
-- the table lies after the statement's position. Two-argument reports say nothing
-- about that, and are read as exact (lsn only).
CREATE FUNCTION quicksilver.report_applied_lsn(heap regclass, lsn pg_lsn, last_change pg_lsn) RETURNS void
    AS 'MODULE_PATHNAME', 'qs_report_applied_lsn_last' LANGUAGE C STRICT;

-- The join domain columns this node reads complete (docs/40, "Join keys"): shared memory,
-- like report_applied_lsn, and the same privilege. complete = false is always safe.
CREATE FUNCTION quicksilver.report_join_complete(heap regclass, column_name name, complete boolean) RETURNS void
    AS 'MODULE_PATHNAME', 'qs_report_join_complete' LANGUAGE C STRICT;

-- The sidecar has started, or started an attempt, and will report for this table
-- (docs/40, "Starting"): a statement may wait for that report, for a short window, and
-- is never routed on it. Same shared memory and privilege as report_applied_lsn.
CREATE FUNCTION quicksilver.report_starting(heap regclass) RETURNS void
    AS 'MODULE_PATHNAME', 'qs_report_starting' LANGUAGE C STRICT;

-- Attaches the lakes in this session, for somebody who wants to read a mirror
-- relation by name. A routed statement needs no such call. Returns how many
-- are attached, -1 if one could not be (no catalog on this node, for one).
CREATE FUNCTION quicksilver.attach_lakes() RETURNS integer
    AS 'MODULE_PATHNAME', 'qs_attach_lakes_sql' LANGUAGE C;

-- How many times this session's DuckDB instance has been recycled by the router
-- (quicksilver.recycle_after_statements, quicksilver.recycle_above_mb, or an
-- aborted mirror node). Counts this backend only.
CREATE FUNCTION quicksilver.duck_recycles() RETURNS bigint
    AS 'MODULE_PATHNAME', 'qs_duck_recycles' LANGUAGE C;

CREATE FUNCTION quicksilver.mirror_status(
    OUT heap regclass, OUT mirror regclass, OUT usable boolean, OUT reason text,
    OUT unusable_columns text, OUT applied_lsn pg_lsn, OUT current_lsn pg_lsn,
    OUT fresh boolean, OUT stale_because text)
    RETURNS SETOF record AS 'MODULE_PATHNAME', 'qs_mirror_status' LANGUAGE C;

-- The constructs that keep a statement on the heap, one per row; no rows means
-- the allowlist covers it. The statement is analysed, never planned or run.
CREATE FUNCTION quicksilver.unsafe_constructs(statement text, OUT kind text, OUT ident text, OUT detail text)
    RETURNS SETOF record AS 'MODULE_PATHNAME', 'qs_check' LANGUAGE C STRICT;

-- The decision for the last statement of this session that read a mirrored table.
CREATE FUNCTION quicksilver.last_decision(
    OUT side text, OUT reason text, OUT detail text, OUT constructs jsonb,
    OUT queryid bigint, OUT heap_cost float8, OUT mirrored_rows float8)
    RETURNS SETOF record AS 'MODULE_PATHNAME', 'qs_last_decision' LANGUAGE C;

-- The work the last routing decision of this session did on the mirror entries: target list entries
-- copied into the routed subquery, columns fingerprinted, subqueries serialized, Vars walked. It
-- depends on the columns the statement reads, not on the table's width (a regression guard).
CREATE FUNCTION quicksilver.decision_work() RETURNS jsonb
    AS 'MODULE_PATHNAME', 'qs_decision_work' LANGUAGE C;

-- So that a caller can tell "stayed on the heap" from "was never considered".
CREATE FUNCTION quicksilver.forget_last() RETURNS void
    AS 'MODULE_PATHNAME', 'qs_forget_last' LANGUAGE C;

CREATE FUNCTION quicksilver.decisions(
    OUT queryid bigint, OUT mirror bigint, OUT heap bigint, OUT fallbacks bigint,
    OUT last_side text, OUT last_reason text, OUT last_detail text)
    RETURNS SETOF record AS 'MODULE_PATHNAME', 'qs_decisions' LANGUAGE C;
CREATE VIEW quicksilver.decision_stats AS SELECT * FROM quicksilver.decisions();

CREATE FUNCTION quicksilver.reasons(OUT side text, OUT reason text, OUT statements bigint)
    RETURNS SETOF record AS 'MODULE_PATHNAME', 'qs_reasons' LANGUAGE C;
CREATE VIEW quicksilver.reason_stats AS SELECT * FROM quicksilver.reasons();

CREATE FUNCTION quicksilver.reset() RETURNS void
    AS 'MODULE_PATHNAME', 'qs_reset' LANGUAGE C;

-- Allowlist rows that were not loaded, and why.
CREATE FUNCTION quicksilver.allowlist_problems() RETURNS SETOF text
    AS 'MODULE_PATHNAME', 'qs_allowlist_problems' LANGUAGE C;

-- Rows whose heap or mirror relation has been dropped are ignored by the
-- extension; this removes them.
CREATE FUNCTION quicksilver.prune() RETURNS bigint LANGUAGE sql
    SET search_path = pg_catalog
    AS $$
    WITH gone AS (
        DELETE FROM quicksilver.mirrors m
        WHERE NOT EXISTS (SELECT 1 FROM pg_class c WHERE c.oid = m.heap)
           OR NOT EXISTS (SELECT 1 FROM pg_class c WHERE c.oid = m.mirror)
        RETURNING 1)
    SELECT count(*) FROM gone;
$$;

GRANT USAGE ON SCHEMA quicksilver TO PUBLIC;
REVOKE ALL ON FUNCTION quicksilver.prune() FROM PUBLIC;
REVOKE ALL ON FUNCTION quicksilver.register_mirror(regclass, regclass, bigint),
    quicksilver.report_applied_lsn(regclass, pg_lsn), quicksilver.report_applied_lsn(regclass, pg_lsn, pg_lsn),
    quicksilver.report_starting(regclass),
    quicksilver.report_join_complete(regclass, name, boolean), quicksilver.reset(),
    quicksilver.attach_lakes() FROM PUBLIC;

-- The metadata that describes other sessions and the cluster: the mirrors,
-- their names and LSNs, and the counters every session shares. A view runs its
-- function with the view owner's rights, so the views are closed the same way.
-- quicksilver.last_decision() stays public: it reads this session's own last
-- statement and nothing else.
REVOKE ALL ON FUNCTION quicksilver.mirror_status(), quicksilver.unsafe_constructs(text),
    quicksilver.decisions(), quicksilver.reasons(), quicksilver.allowlist_problems() FROM PUBLIC;
REVOKE ALL ON quicksilver.decision_stats, quicksilver.reason_stats FROM PUBLIC;
GRANT EXECUTE ON FUNCTION quicksilver.mirror_status(), quicksilver.unsafe_constructs(text),
    quicksilver.decisions(), quicksilver.reasons(), quicksilver.allowlist_problems() TO pg_monitor;
GRANT SELECT ON quicksilver.decision_stats, quicksilver.reason_stats TO pg_monitor;

-- ---------------------------------------------------------------- seed
-- Small on purpose. Every row was verified by ext/pg_quicksilver/validate/
-- equality.py: statements built from these constructs returned byte-identical
-- rows and an identical RowDescription from the heap and from the mirror
-- (docs/40). A larger list is to be generated by running bench/exactness
-- through quicksilver.unsafe_constructs() and quicksilver.route = mirror.
INSERT INTO quicksilver.allowlist (kind, ident, collation_rule, options, verified_by)
SELECT k, i, c, o, 'docs/40 equality harness, pg_duckdb 1.2.0'
FROM (VALUES
  -- types
  ('type', 'smallint', 'none', '{}'::text[]),
  ('type', 'integer', 'none', '{}'),
  ('type', 'bigint', 'none', '{}'),
  ('type', 'numeric', 'none', '{typmod}'),
  ('type', 'boolean', 'none', '{}'),
  ('type', 'text', 'none', '{}'),
  ('type', 'uuid', 'none', '{}'),
  -- no 'finite': the mirror keeps +-infinity as DuckDB's own infinity and it
  -- reads back identical through DuckLake and pg_duckdb (docs/40)
  ('type', 'date', 'none', '{}'),
  ('type', 'timestamp without time zone', 'none', '{}'),
  ('type', 'timestamp with time zone', 'none', '{}'),
  -- expression nodes
  ('node', 'BoolExpr', 'none', '{}'),
  ('node', 'NullTest', 'none', '{}'),
  ('node', 'BooleanTest', 'none', '{}'),
  ('node', 'CaseExpr', 'none', '{}'),
  ('node', 'CoalesceExpr', 'none', '{}'),
  -- statement features
  ('feature', 'join_inner', 'none', '{}'),
  ('feature', 'join_left', 'none', '{}'),
  ('feature', 'group_by', 'none', '{}'),
  ('feature', 'having', 'none', '{}'),
  ('feature', 'order_by', 'none', '{}'),
  ('feature', 'limit', 'none', '{}'),
  ('feature', 'subquery_in_from', 'none', '{}'),
  ('feature', 'in_list', 'none', '{}'),
  -- implicit integer widening; integer -> numeric only under a comparison (as an
  -- operand of + - * the mirror gives the integer three decimals: n * 2 came back
  -- as -9841.62000 where PostgreSQL says -9841.62)
  ('function', 'int4(smallint)', 'none', '{}'),
  ('function', 'int8(smallint)', 'none', '{}'),
  ('function', 'int8(integer)', 'none', '{}'),
  ('function', '"numeric"(smallint)', 'none', '{cmp_only}'),
  ('function', '"numeric"(integer)', 'none', '{cmp_only}'),
  ('function', '"numeric"(bigint)', 'none', '{cmp_only}'),
  -- aggregates
  ('aggregate', 'count()', 'none', '{}'),
  ('aggregate', 'count("any")', 'any', '{}'),
  ('aggregate', 'sum(integer)', 'none', '{}'),
  ('aggregate', 'sum(bigint)', 'none', '{}'),
  ('aggregate', 'sum(numeric)', 'none', '{}'),
  ('aggregate', 'min(text)', 'c', '{}'),
  ('aggregate', 'max(text)', 'c', '{}')
) v(k, i, c, o);

-- comparison within and across the integer widths
INSERT INTO quicksilver.allowlist (kind, ident, options, verified_by)
SELECT 'operator', format('%s(%s,%s)', op, a, b), '{cmp}', 'docs/40 equality harness, pg_duckdb 1.2.0'
FROM unnest(ARRAY['=','<>','<','<=','>','>=']) op,
     unnest(ARRAY['smallint','integer','bigint']) a,
     unnest(ARRAY['smallint','integer','bigint']) b;

-- + - * on integer and bigint (smallint arithmetic is not verified). The values
-- are exact; the overflow error is not always raised (docs/40), hence 'errors'.
INSERT INTO quicksilver.allowlist (kind, ident, options, verified_by)
SELECT 'operator', format('%s(%s,%s)', op, a, b), '{errors}', 'docs/40 equality harness, pg_duckdb 1.2.0'
FROM unnest(ARRAY['+','-','*']) op,
     unnest(ARRAY['integer','bigint']) a,
     unnest(ARRAY['integer','bigint']) b;

-- numeric, date, timestamp, timestamptz: comparison; numeric: + - *
INSERT INTO quicksilver.allowlist (kind, ident, options, verified_by)
SELECT 'operator', format('%s(%s,%s)', op, t, t), '{cmp}'::text[], 'docs/40 equality harness, pg_duckdb 1.2.0'
FROM unnest(ARRAY['=','<>','<','<=','>','>=']) op,
     unnest(ARRAY['numeric','date','timestamp without time zone','timestamp with time zone']) t
UNION ALL
SELECT 'operator', format('%s(numeric,numeric)', op), '{}', 'docs/40 equality harness, pg_duckdb 1.2.0'
FROM unnest(ARRAY['+','-','*']) op;

-- equality only, and only under a deterministic collation, on text; uuid; boolean
INSERT INTO quicksilver.allowlist (kind, ident, collation_rule, options, verified_by)
SELECT 'operator', format('%s(%s,%s)', op, t, t), CASE WHEN t = 'text' THEN 'deterministic' ELSE 'none' END,
       '{cmp}', 'docs/40 equality harness, pg_duckdb 1.2.0'
FROM unnest(ARRAY['=','<>']) op, unnest(ARRAY['text','uuid','boolean']) t;

-- ordering of text: byte order, so only under the C collation
INSERT INTO quicksilver.allowlist (kind, ident, collation_rule, options, verified_by)
SELECT 'operator', format('%s(text,text)', op), 'c', '{cmp}', 'docs/40 equality harness, pg_duckdb 1.2.0'
FROM unnest(ARRAY['<','<=','>','>=']) op;

-- character(n) (bpchar). The engine holds the trimmed value (qs_build_mirror_body): PostgreSQL's
-- bpchar comparison ignores trailing blanks, so comparing the trimmed values is the same comparison.
-- Equality under a deterministic collation, ordering only under C, as for text. The output is re-padded
-- by the router (qs_analyse); constants and parameters with trailing blanks are refused in the walker.
-- Not here, on purpose: LIKE, regular expressions and octet_length, which PostgreSQL applies to the
-- padded value ('ab' LIKE on a char(5) holding 'ab   ' is false), and min/max, whose result is padded.
INSERT INTO quicksilver.allowlist (kind, ident, collation_rule, options, verified_by)
SELECT 'operator', format('%s(character,character)', op), CASE WHEN op IN ('=', '<>') THEN 'deterministic' ELSE 'c' END,
       '{cmp}', 'sql/charcast.sql: routed and identical on the heap'
FROM unnest(ARRAY['=','<>','<','<=','>','>=']) op;
INSERT INTO quicksilver.allowlist (kind, ident, collation_rule, options, verified_by) VALUES
  ('type', 'character', 'none', '{}', 'sql/charcast.sql: routed and identical on the heap'),
  -- bpchar -> text: the function PostgreSQL applies (it strips the trailing blanks)
  ('function', 'text(character)', 'any', '{}', 'sql/charcast.sql: routed and identical on the heap'),
  -- varchar(n): the engine's text; the cast to text is binary (RelabelType)
  ('type', 'character varying', 'none', '{}', 'sql/charcast.sql: routed and identical on the heap'),
  ('cast', 'character varying->text', 'none', '{}', 'sql/charcast.sql: routed and identical on the heap');

-- substring(text, start[, length]) with constant positions (start at least 1, length at least 0)
INSERT INTO quicksilver.allowlist (kind, ident, collation_rule, options, verified_by) VALUES
  ('function', '"substring"(text,integer)', 'any', '{constpos}', 'sql/charcast.sql: routed and identical on the heap'),
  ('function', '"substring"(text,integer,integer)', 'any', '{constpos}', 'sql/charcast.sql: routed and identical on the heap');

-- NOT LIKE: the negation of the LIKE row above, under the same collation rule
INSERT INTO quicksilver.allowlist (kind, ident, collation_rule, options, verified_by) VALUES
  ('operator', '!~~(text,text)', 'deterministic', '{}', 'sql/charcast.sql: routed and identical on the heap');

-- min/max on the ordered types
INSERT INTO quicksilver.allowlist (kind, ident, verified_by)
SELECT 'aggregate', format('%s(%s)', f, t), 'docs/40 equality harness, pg_duckdb 1.2.0'
FROM unnest(ARRAY['min','max']) f,
     unnest(ARRAY['smallint','integer','bigint','numeric','date','timestamp without time zone','timestamp with time zone']) t;

-- BEGIN widened by validate/widen.py
-- Generated: do not edit by hand. Each row was proposed from quicksilver.unsafe_constructs(),
-- routed through the DuckLake mirror on a hot standby, and kept only because every routed
-- statement that exercises it returned the heap's bytes and RowDescription, in the ICU en-US
-- and in the C locale database. Which statements: validate/results/widen-*.json.
INSERT INTO quicksilver.allowlist (kind, ident, collation_rule, options, verified_by) VALUES
  ('aggregate', 'array_agg(anynonarray)', 'none', '{}', 'validate/widen.py: 3 statements routed and identical, both locales'),
  ('feature', 'agg_filter', 'none', '{}', 'validate/widen.py: 3 statements routed and identical, both locales'),
  ('feature', 'agg_order_by', 'none', '{}', 'validate/widen.py: 3 statements routed and identical, both locales'),
  ('feature', 'offset', 'none', '{}', 'validate/widen.py: 7 statements routed and identical, both locales'),
  ('feature', 'sublink_any', 'none', '{}', 'validate/widen.py: 7 statements routed and identical, both locales'),
  ('feature', 'sublink_exists', 'none', '{}', 'validate/widen.py: 3 statements routed and identical, both locales'),
  ('feature', 'sublink_expr', 'none', '{}', 'validate/widen.py: 3 statements routed and identical, both locales'),
  ('feature', 'union', 'none', '{}', 'validate/widen.py: 4 statements routed and identical, both locales'),
  ('feature', 'union_all', 'none', '{}', 'validate/widen.py: 6 statements routed and identical, both locales'),
  ('feature', 'window', 'none', '{}', 'validate/widen.py: 9 statements routed and identical, both locales'),
  ('operator', '<(boolean,boolean)', 'none', '{cmp}', 'validate/widen.py: 3 statements routed and identical, both locales'),
  ('operator', '~~(text,text)', 'deterministic', '{}', 'validate/widen.py: 11 statements routed and identical, both locales'),
  ('type', 'double precision', 'none', '{}', 'validate/widen.py: 7 statements routed and identical, both locales'),
  ('type', 'integer[]', 'none', '{}', 'validate/widen.py: 3 statements routed and identical, both locales'),
  ('type', 'real', 'none', '{}', 'validate/widen.py: 6 statements routed and identical, both locales'),
  ('window', 'rank()', 'none', '{}', 'validate/widen.py: 5 statements routed and identical, both locales'),
  ('window', 'row_number()', 'none', '{}', 'validate/widen.py: 4 statements routed and identical, both locales');
-- END widened by validate/widen.py

-- Non-recursive common table expressions. The walk (qs_walk_query) checks every
-- CTE body with the same allowlist as the rest of the statement, and the
-- substitution walk reaches CTE bodies too, so a CTE over a mirror is read from
-- the mirror. A recursive CTE stays refused ('recursive_cte' is not on the list),
-- and so does a data-modifying one (modifying_cte). Materialization is the same
-- for the same deterministic rows, whichever way either engine chooses.
-- sql/cte.sql, and validate/equality.py over the corpus.
INSERT INTO quicksilver.allowlist (kind, ident, collation_rule, options, verified_by) VALUES
  ('feature', 'cte', 'none', '{}', 'validate/covstruct: sql/cte.sql; CTE shapes heap = mirror');

-- DISTINCT aggregates: count(DISTINCT x), sum(DISTINCT x). The walk checks the equality operator of the
-- argument (qs_check_sortgroup), so an argument whose equality is not on the list is still refused, and
-- a nondeterministic collation is refused there too. The DuckDB and PostgreSQL equalities agree on every
-- type the list holds (byte equality for text under a deterministic collation). sql/aggdistinct.sql.
INSERT INTO quicksilver.allowlist (kind, ident, collation_rule, options, verified_by) VALUES
  ('feature', 'agg_distinct', 'none', '{}', 'validate/covstruct: sql/aggdistinct.sql; DISTINCT aggregates heap = mirror');

-- uuid ordering: DuckDB orders UUIDs as PostgreSQL does, byte by byte (the top bit is flipped in DuckDB's
-- representation, which makes the signed comparison the unsigned one). Checked over 85,542 values covering
-- every first two bytes: validate/covstruct/uuid_order.py (same full order, same comparisons). sql/uuidcmp.sql.
INSERT INTO quicksilver.allowlist (kind, ident, collation_rule, options, verified_by) VALUES
  ('operator', '<(uuid,uuid)', 'none', '{cmp}', 'validate/covstruct: sql/uuidcmp.sql; uuid_order.py'),
  ('operator', '<=(uuid,uuid)', 'none', '{cmp}', 'validate/covstruct: sql/uuidcmp.sql; uuid_order.py'),
  ('operator', '>(uuid,uuid)', 'none', '{cmp}', 'validate/covstruct: sql/uuidcmp.sql; uuid_order.py'),
  ('operator', '>=(uuid,uuid)', 'none', '{cmp}', 'validate/covstruct: sql/uuidcmp.sql; uuid_order.py');

-- width_bucket(double precision, ...): DuckDB has no such function, so the router writes it out as the
-- expression PostgreSQL computes (qs_bucket_case), and admits the call only where that expression is exact
-- and PostgreSQL raises no error (qs_check_bucket: an integer operand converted to double precision, integral
-- bounds below 2^31 that differ, a count from 1 to 2^20). float8(integer) is the implicit conversion of the
-- operand: exact for every integer. sql/widthbucket.sql.
INSERT INTO quicksilver.allowlist (kind, ident, collation_rule, options, verified_by) VALUES
  ('function', 'float8(integer)', 'none', '{}', 'validate/covstruct: sql/widthbucket.sql; int4 to double is exact'),
  ('function', 'width_bucket(double precision,double precision,double precision,integer)', 'none', '{bucket}',
   'validate/covstruct: sql/widthbucket.sql; rewritten as the PostgreSQL expression');

-- date_trunc(text, timestamptz) reads the session TimeZone (STABLE). Admitted
-- only with a unit proven in the function walk (qs_unit_proven), and only in a
-- zone the 'timezone' rows below admit (qs_zone_ok). validate/tz_check.py.
INSERT INTO quicksilver.allowlist (kind, ident, collation_rule, volatility, options, verified_by) VALUES
  ('function', 'date_trunc(text,timestamp with time zone)', 'any', 'stable', '{zone}',
   'validate/tz_check.py over every pg_timezone_names zone; validate/equality.py');

-- timestamptz(date): a date becomes local midnight in the session TimeZone, as PostgreSQL makes it
-- (the implicit cast under date_trunc('month', a date), and a date compared with a timestamptz).
-- Admitted only in a zone the 'timezone_date' rows below admit (qs_check_zone_cast, QS_ZONE_CAST).
INSERT INTO quicksilver.allowlist (kind, ident, collation_rule, volatility, options, verified_by) VALUES
  ('function', 'timestamptz(date)', 'none', 'stable', '{zonecast}',
   'validate/tz_date.py over every zone; validate/equality.py');

-- date against timestamp, and date against timestamptz, compared as PostgreSQL does: the date is
-- made a timestamp at midnight (no zone), or a timestamptz at local midnight in the session zone
-- (the second needs the zone's entry in "timezone_date"). An expression such as
-- date - interval '1 day' is a timestamp in PostgreSQL, and a date column is compared with it.
-- timestamp(date) is the cast those comparisons make; it is immutable.
INSERT INTO quicksilver.allowlist (kind, ident, options, verified_by) VALUES
  ('function', 'timestamp(date)', '{}', 'validate/corpus_tz.sql (tz-030..tz-034), sql/timefold.sql: equal to the heap');
INSERT INTO quicksilver.allowlist (kind, ident, options, verified_by)
SELECT 'operator', format('%s(%s,%s)', op, a, b), '{cmp}', 'validate/corpus_tz.sql (tz-030..tz-034), sql/timefold.sql: equal to the heap'
FROM unnest(ARRAY['=','<>','<','<=','>','>=']) op,
     (VALUES ('date', 'timestamp without time zone'), ('timestamp without time zone', 'date')) AS p(a, b);
INSERT INTO quicksilver.allowlist (kind, ident, volatility, options, verified_by)
SELECT 'operator', format('%s(%s,%s)', op, a, b), 'stable', '{cmp,zonecast}',
       'validate/tz_date.py: the zone admits the date cast; validate/corpus_tz.sql (tz-030..tz-034), sql/timefold.sql'
FROM unnest(ARRAY['=','<>','<','<=','>','>=']) op,
     (VALUES ('date', 'timestamp with time zone'), ('timestamp with time zone', 'date')) AS p(a, b);

-- BEGIN time zones (validate/tz_check.py): generated; do not edit by hand. Each zone was compared with
-- date_trunc in PostgreSQL and DuckDB over the instants described there; see
-- validate/results/tz_check.tsv for the zones denied, and why.
INSERT INTO quicksilver.allowlist (kind, ident, collation_rule, options, verified_by) VALUES
  ('timezone', 'Africa/Maputo', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Africa/Monrovia', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Africa/Ndjamena', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Africa/Sao_Tome', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Adak', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Anchorage', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Atka', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Bahia_Banderas', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Barbados', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Belize', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Bogota', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Boise', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Cambridge_Bay', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Cancun', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Cayenne', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Chicago', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Chihuahua', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Ciudad_Juarez', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Costa_Rica', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Dawson', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Dawson_Creek', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Denver', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Detroit', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Fort_Nelson', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Glace_Bay', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Goose_Bay', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Guatemala', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Hermosillo', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Indiana/Indianapolis', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Indiana/Knox', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Indiana/Marengo', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Indiana/Vevay', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Indiana/Winamac', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Inuvik', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Iqaluit', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Juneau', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Kentucky/Louisville', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Kentucky/Monticello', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/La_Paz', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Los_Angeles', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Matamoros', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Mazatlan', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Menominee', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Merida', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Metlakatla', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Mexico_City', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Moncton', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Monterrey', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Montreal', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/New_York', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Nipigon', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Nome', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/North_Dakota/Beulah', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/North_Dakota/Center', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/North_Dakota/New_Salem', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Nuuk', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Ojinaga', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Panama', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Pangnirtung', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Phoenix', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Port-au-Prince', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Puerto_Rico', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Rainy_River', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Rankin_Inlet', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Resolute', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Santo_Domingo', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Scoresbysund', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Shiprock', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Sitka', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/St_Johns', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Thule', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Thunder_Bay', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Toronto', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Vancouver', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Whitehorse', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Winnipeg', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'America/Yakutat', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Antarctica/Macquarie', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Antarctica/Mawson', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Antarctica/Palmer', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Antarctica/Rothera', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Antarctica/Troll', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Almaty', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Anadyr', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Aqtau', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Aqtobe', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Ashgabat', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Atyrau', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Bangkok', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Barnaul', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Bishkek', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Chita', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Damascus', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Dili', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Dubai', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Dushanbe', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Famagusta', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Ho_Chi_Minh', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Hong_Kong', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Irkutsk', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Jerusalem', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Kamchatka', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Krasnoyarsk', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Macau', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Magadan', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Nicosia', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Novosibirsk', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Omsk', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Oral', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Qatar', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Qostanay', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Qyzylorda', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Riyadh', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Sakhalin', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Samarkand', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Srednekolymsk', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Tashkent', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Tehran', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Tel_Aviv', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Thimphu', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Tokyo', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Tomsk', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Ust-Nera', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Vladivostok', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Yakutsk', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Asia/Yekaterinburg', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Atlantic/Bermuda', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Atlantic/Faroe', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Atlantic/South_Georgia', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Australia/Adelaide', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Australia/Brisbane', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Australia/Broken_Hill', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Australia/Canberra', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Australia/Currie', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Australia/Darwin', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Australia/Eucla', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Australia/Hobart', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Australia/Lindeman', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Australia/Melbourne', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Australia/Perth', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Australia/Sydney', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Australia/Yancowinna', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'CST6CDT', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'EST5EDT', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/GMT', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/GMT-0', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/GMT-1', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/GMT-10', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/GMT-11', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/GMT-12', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/GMT-13', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/GMT-14', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/GMT-2', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/GMT-3', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/GMT-4', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/GMT-5', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/GMT-6', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/GMT-7', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/GMT-8', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/GMT-9', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/GMT+0', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/GMT+1', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/GMT+10', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/GMT+11', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/GMT+12', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/GMT+2', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/GMT+3', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/GMT+4', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/GMT+5', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/GMT+6', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/GMT+7', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/GMT+8', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/GMT+9', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/GMT0', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/Greenwich', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/UCT', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/Universal', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/UTC', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Etc/Zulu', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Andorra', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Astrakhan', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Athens', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Belfast', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Belgrade', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Berlin', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Bratislava', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Bucharest', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Budapest', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Busingen', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Chisinau', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Dublin', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Gibraltar', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Isle_of_Man', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Kaliningrad', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Kirov', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Kyiv', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/London', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Madrid', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Minsk', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Moscow', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Nicosia', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Paris', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Podgorica', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Prague', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Riga', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Samara', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Saratov', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Sofia', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Tiraspol', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Ulyanovsk', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Vaduz', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Vienna', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Volgograd', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Warsaw', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Europe/Zurich', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Factory', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'GMT', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Indian/Maldives', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'MST7MDT', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Pacific/Apia', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Pacific/Auckland', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Pacific/Bougainville', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Pacific/Efate', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Pacific/Fiji', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Pacific/Gambier', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Pacific/Guadalcanal', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Pacific/Honolulu', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Pacific/Johnston', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Pacific/Kanton', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Pacific/Kiritimati', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Pacific/Kwajalein', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Pacific/Marquesas', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Pacific/Nauru', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Pacific/Niue', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Pacific/Noumea', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Pacific/Port_Moresby', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Pacific/Rarotonga', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'Pacific/Tahiti', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'PST8PDT', 'none', '{}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)'),
  ('timezone', 'UTC', 'none', '{hour}', 'validate/tz_check.py: the proven units agree in this zone (results/tz_check.tsv)');
-- END time zones

-- BEGIN time zones, dates (validate/tz_date.py)
-- Generated by validate/tz_date.py: do not edit by hand. Each zone was compared with the
-- date-to-timestamptz cast in PostgreSQL and DuckDB on every day 1850-01-01..2200-12-31; see
-- validate/results/tz_date.tsv for the zones denied, and why.
INSERT INTO quicksilver.allowlist (kind, ident, collation_rule, options, verified_by) VALUES
  ('timezone_date', 'Africa/Abidjan', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Algiers', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Bissau', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Cairo', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Casablanca', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Ceuta', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/El_Aaiun', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Johannesburg', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Juba', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Khartoum', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Lagos', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Maputo', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Monrovia', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Nairobi', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Ndjamena', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Sao_Tome', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Tripoli', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Tunis', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Africa/Windhoek', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Adak', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Anchorage', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Argentina/Buenos_Aires', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Argentina/Catamarca', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Argentina/Cordoba', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Argentina/Jujuy', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Argentina/La_Rioja', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Argentina/Mendoza', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Argentina/Rio_Gallegos', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Argentina/Salta', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Argentina/San_Juan', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Argentina/San_Luis', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Argentina/Tucuman', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Argentina/Ushuaia', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Asuncion', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Atka', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Bahia_Banderas', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Barbados', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Belize', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Bogota', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Boise', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Cambridge_Bay', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Cancun', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Caracas', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Cayenne', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Chicago', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Chihuahua', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Ciudad_Juarez', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Costa_Rica', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Coyhaique', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Danmarkshavn', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Dawson', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Dawson_Creek', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Denver', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Detroit', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Edmonton', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/El_Salvador', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Ensenada', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Fort_Nelson', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Glace_Bay', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Goose_Bay', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Grand_Turk', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Guatemala', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Guayaquil', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Guyana', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Halifax', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Hermosillo', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Indiana/Indianapolis', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Indiana/Knox', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Indiana/Marengo', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Indiana/Petersburg', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Indiana/Tell_City', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Indiana/Vevay', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Indiana/Vincennes', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Indiana/Winamac', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Inuvik', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Iqaluit', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Jamaica', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Juneau', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Kentucky/Louisville', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Kentucky/Monticello', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/La_Paz', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Lima', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Los_Angeles', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Managua', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Martinique', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Matamoros', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Mazatlan', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Menominee', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Merida', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Metlakatla', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Mexico_City', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Miquelon', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Moncton', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Monterrey', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Montevideo', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Montreal', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/New_York', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Nipigon', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Nome', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/North_Dakota/Beulah', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/North_Dakota/Center', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/North_Dakota/New_Salem', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Nuuk', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Ojinaga', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Panama', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Pangnirtung', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Paramaribo', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Phoenix', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Port-au-Prince', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Puerto_Rico', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Punta_Arenas', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Rainy_River', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Rankin_Inlet', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Regina', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Resolute', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Santa_Isabel', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Santiago', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Santo_Domingo', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Scoresbysund', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Shiprock', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Sitka', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/St_Johns', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Swift_Current', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Tegucigalpa', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Thule', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Thunder_Bay', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Tijuana', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Toronto', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Vancouver', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Whitehorse', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Winnipeg', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Yakutat', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'America/Yellowknife', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Antarctica/Casey', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Antarctica/Davis', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Antarctica/Macquarie', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Antarctica/Mawson', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Antarctica/Palmer', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Antarctica/Rothera', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Antarctica/Troll', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Antarctica/Vostok', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Almaty', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Amman', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Anadyr', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Aqtau', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Aqtobe', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Ashgabat', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Atyrau', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Baghdad', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Baku', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Bangkok', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Barnaul', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Beirut', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Bishkek', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Chita', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Choibalsan', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Chongqing', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Colombo', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Damascus', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Dhaka', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Dili', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Dubai', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Dushanbe', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Famagusta', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Gaza', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Harbin', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Hebron', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Ho_Chi_Minh', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Hong_Kong', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Hovd', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Irkutsk', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Istanbul', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Jakarta', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Jayapura', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Jerusalem', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Kabul', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Kamchatka', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Karachi', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Kashgar', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Kathmandu', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Khandyga', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Kolkata', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Krasnoyarsk', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Kuching', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Macau', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Magadan', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Makassar', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Manila', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Nicosia', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Novokuznetsk', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Novosibirsk', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Omsk', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Oral', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Pontianak', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Pyongyang', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Qatar', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Qostanay', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Qyzylorda', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Riyadh', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Sakhalin', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Samarkand', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Seoul', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Shanghai', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Singapore', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Srednekolymsk', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Taipei', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Tashkent', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Tbilisi', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Tehran', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Tel_Aviv', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Thimphu', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Tokyo', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Tomsk', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Ulaanbaatar', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Urumqi', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Ust-Nera', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Vladivostok', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Yakutsk', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Yangon', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Yekaterinburg', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Asia/Yerevan', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Atlantic/Azores', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Atlantic/Bermuda', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Atlantic/Canary', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Atlantic/Cape_Verde', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Atlantic/Faroe', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Atlantic/Madeira', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Atlantic/South_Georgia', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Atlantic/Stanley', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Australia/Adelaide', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Australia/Brisbane', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Australia/Broken_Hill', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Australia/Canberra', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Australia/Currie', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Australia/Darwin', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Australia/Eucla', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Australia/Hobart', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Australia/Lindeman', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Australia/Lord_Howe', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Australia/Melbourne', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Australia/Perth', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Australia/Sydney', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Australia/Yancowinna', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'CST6CDT', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'EST5EDT', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT-0', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT-1', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT-10', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT-11', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT-12', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT-13', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT-14', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT-2', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT-3', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT-4', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT-5', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT-6', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT-7', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT-8', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT-9', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT+0', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT+1', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT+10', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT+11', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT+12', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT+2', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT+3', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT+4', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT+5', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT+6', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT+7', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT+8', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT+9', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/GMT0', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/Greenwich', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/UCT', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/Universal', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/UTC', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Etc/Zulu', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Andorra', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Astrakhan', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Athens', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Belfast', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Belgrade', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Berlin', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Bratislava', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Brussels', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Bucharest', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Budapest', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Busingen', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Chisinau', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Dublin', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Gibraltar', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Helsinki', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Istanbul', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Kaliningrad', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Kirov', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Kyiv', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Lisbon', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/London', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Madrid', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Malta', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Mariehamn', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Minsk', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Moscow', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Nicosia', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Paris', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Podgorica', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Prague', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Riga', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Rome', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Samara', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/San_Marino', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Saratov', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Simferopol', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Sofia', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Tallinn', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Tirane', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Tiraspol', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Ulyanovsk', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Vatican', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Vienna', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Vilnius', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Volgograd', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Warsaw', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Europe/Zurich', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Factory', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'GMT', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Indian/Chagos', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Indian/Maldives', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Indian/Mauritius', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'MST7MDT', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Apia', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Auckland', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Bougainville', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Chatham', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Easter', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Efate', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Fakaofo', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Fiji', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Galapagos', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Gambier', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Guadalcanal', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Guam', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Honolulu', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Johnston', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Kanton', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Kiritimati', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Kosrae', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Kwajalein', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Marquesas', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Nauru', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Niue', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Norfolk', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Noumea', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Pago_Pago', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Palau', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Pitcairn', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Port_Moresby', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Rarotonga', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Samoa', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Tahiti', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Tarawa', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'Pacific/Tongatapu', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'PST8PDT', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)'),
  ('timezone_date', 'UTC', 'none', '{}', 'validate/tz_date.py: date to timestamptz agrees on every day (results/tz_date.tsv)');
-- END time zones, dates
-- The join domain objects are last in this script on purpose: CREATE EXTENSION
-- assigns object identifiers in order, so an object created after a new one gets
-- a different identifier, and a query identifier (which hashes some of them)
-- would change for installed statements that name one. Nothing above uses them.
-- ---------------------------------------------------------------- join domains
-- The uuid columns that are compared for equality across tables, and the
-- companion column the sidecar keeps for each (docs/16, "Join domains"). Written
-- by the sidecar on the primary, in step with the mirror relations: a row exists
-- for a column only while every file of its table carries the companion and the
-- mirror relation exposes it. A join is rewritten only where both sides are in
-- the same domain (docs/40, "Join keys"). Optional: without this table there are
-- no rewrites.
CREATE TABLE quicksilver.join_domains (
    heap         regclass NOT NULL,
    column_name  name NOT NULL,
    domain       name NOT NULL,
    companion    name NOT NULL,
    PRIMARY KEY (heap, column_name)
);
REVOKE ALL ON quicksilver.join_domains FROM PUBLIC;
SELECT pg_catalog.pg_extension_config_dump('quicksilver.join_domains', '');
CREATE TRIGGER join_domains_changed AFTER INSERT OR UPDATE OR DELETE OR TRUNCATE ON quicksilver.join_domains
    FOR EACH STATEMENT EXECUTE FUNCTION quicksilver._changed();

-- The keys and the shipped form of the rows this release seeds, as they are after the seed above
-- (see allowlist_shipped).
INSERT INTO quicksilver.allowlist_shipped (kind, ident, shipped_md5)
SELECT kind, ident, md5(row(collation_rule, volatility, options, verified_by, note)::text)
FROM quicksilver.allowlist;

-- allowlist_override and allowlist_deleted (see allowlist_shipped above) are kept by the triggers
-- below. They are created after the seed and its shipped keys, so the seed does not enter them.
CREATE FUNCTION quicksilver.allowlist_overrides() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'TRUNCATE' THEN
        DELETE FROM quicksilver.allowlist_override;
        RETURN NULL;
    END IF;
    IF TG_OP = 'DELETE' OR (TG_OP = 'UPDATE' AND (OLD.kind, OLD.ident) IS DISTINCT FROM (NEW.kind, NEW.ident)) THEN
        DELETE FROM quicksilver.allowlist_override o WHERE o.kind = OLD.kind AND o.ident = OLD.ident;
    END IF;
    IF TG_OP = 'INSERT' OR TG_OP = 'UPDATE' THEN
        IF EXISTS (SELECT 1 FROM quicksilver.allowlist_shipped s
                   WHERE s.kind = NEW.kind AND s.ident = NEW.ident
                     AND s.shipped_md5 = md5(row(NEW.collation_rule, NEW.volatility, NEW.options, NEW.verified_by, NEW.note)::text)) THEN
            DELETE FROM quicksilver.allowlist_override o WHERE o.kind = NEW.kind AND o.ident = NEW.ident;
        ELSE
            INSERT INTO quicksilver.allowlist_override (kind, ident, collation_rule, volatility, options, verified_by, note)
            VALUES (NEW.kind, NEW.ident, NEW.collation_rule, NEW.volatility, NEW.options, NEW.verified_by, NEW.note)
            ON CONFLICT (kind, ident) DO UPDATE SET collation_rule = EXCLUDED.collation_rule,
                volatility = EXCLUDED.volatility, options = EXCLUDED.options,
                verified_by = EXCLUDED.verified_by, note = EXCLUDED.note;
        END IF;
    END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER allowlist_overrides_row AFTER INSERT OR UPDATE OR DELETE ON quicksilver.allowlist
    FOR EACH ROW EXECUTE FUNCTION quicksilver.allowlist_overrides();
CREATE TRIGGER allowlist_overrides_truncate AFTER TRUNCATE ON quicksilver.allowlist
    FOR EACH STATEMENT EXECUTE FUNCTION quicksilver.allowlist_overrides();

-- A restored override is written to the allowlist: an UPDATE of the seeded row of its key, or an
-- ordinary insert of a key that is not seeded. The statement fires allowlist_changed as any other.
CREATE FUNCTION quicksilver.allowlist_override_restore() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO quicksilver.allowlist (kind, ident, collation_rule, volatility, options, verified_by, note)
    VALUES (NEW.kind, NEW.ident, NEW.collation_rule, NEW.volatility, NEW.options, NEW.verified_by, NEW.note)
    ON CONFLICT (kind, ident) DO UPDATE SET collation_rule = EXCLUDED.collation_rule,
        volatility = EXCLUDED.volatility, options = EXCLUDED.options,
        verified_by = EXCLUDED.verified_by, note = EXCLUDED.note;
    RETURN NULL;
END $$;
CREATE TRIGGER allowlist_override_restore AFTER INSERT ON quicksilver.allowlist_override
    FOR EACH ROW EXECUTE FUNCTION quicksilver.allowlist_override_restore();

-- allowlist_deleted records a shipped key the allowlist no longer holds, and forgets a key that is
-- inserted again. A TRUNCATE deletes every shipped key.
CREATE FUNCTION quicksilver.allowlist_deletions() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'TRUNCATE' THEN
        INSERT INTO quicksilver.allowlist_deleted (kind, ident)
        SELECT s.kind, s.ident FROM quicksilver.allowlist_shipped s
        ON CONFLICT DO NOTHING;
        RETURN NULL;
    END IF;
    IF TG_OP = 'DELETE' OR (TG_OP = 'UPDATE' AND (OLD.kind, OLD.ident) IS DISTINCT FROM (NEW.kind, NEW.ident)) THEN
        INSERT INTO quicksilver.allowlist_deleted (kind, ident)
        SELECT OLD.kind, OLD.ident
        WHERE EXISTS (SELECT 1 FROM quicksilver.allowlist_shipped s WHERE s.kind = OLD.kind AND s.ident = OLD.ident)
        ON CONFLICT DO NOTHING;
    END IF;
    IF TG_OP = 'INSERT' OR TG_OP = 'UPDATE' THEN
        DELETE FROM quicksilver.allowlist_deleted d WHERE d.kind = NEW.kind AND d.ident = NEW.ident;
    END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER allowlist_deletions_row AFTER INSERT OR UPDATE OF kind, ident OR DELETE ON quicksilver.allowlist
    FOR EACH ROW EXECUTE FUNCTION quicksilver.allowlist_deletions();
CREATE TRIGGER allowlist_deletions_truncate AFTER TRUNCATE ON quicksilver.allowlist
    FOR EACH STATEMENT EXECUTE FUNCTION quicksilver.allowlist_deletions();

-- A restored deletion deletes the seeded row again. Deleting a row that is not there does nothing.
CREATE FUNCTION quicksilver.allowlist_deleted_restore() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM quicksilver.allowlist a WHERE a.kind = NEW.kind AND a.ident = NEW.ident;
    RETURN NULL;
END $$;
CREATE TRIGGER allowlist_deleted_restore AFTER INSERT ON quicksilver.allowlist_deleted
    FOR EACH ROW EXECUTE FUNCTION quicksilver.allowlist_deleted_restore();

-- The operator's changes are part of the allowlist: a change to either table invalidates the loaded
-- allowlist, as a change to allowlist does (quicksilver._changed), and a load that finds them unapplied
-- refuses what they name (qs_load_allowlist in pg_quicksilver.c).
CREATE TRIGGER allowlist_override_changed AFTER INSERT OR UPDATE OR DELETE OR TRUNCATE ON quicksilver.allowlist_override
    FOR EACH STATEMENT EXECUTE FUNCTION quicksilver._changed();
CREATE TRIGGER allowlist_deleted_changed AFTER INSERT OR UPDATE OR DELETE OR TRUNCATE ON quicksilver.allowlist_deleted
    FOR EACH STATEMENT EXECUTE FUNCTION quicksilver._changed();

-- Applies the operator's changes to allowlist: each row of allowlist_override is written to it (an UPDATE
-- of the seeded row of its key, or an insert), then each key of allowlist_deleted is deleted. The deletions
-- come last, so a key in both stays deleted. This is the repair for a restore that skipped its triggers
-- (pg_restore --disable-triggers, session_replication_role = replica): the load names it, and says so.
-- Closed to PUBLIC, as the rest of the registry's administrative functions are.
CREATE FUNCTION quicksilver.allowlist_reapply() RETURNS void
    LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    INSERT INTO quicksilver.allowlist (kind, ident, collation_rule, volatility, options, verified_by, note)
    SELECT o.kind, o.ident, o.collation_rule, o.volatility, o.options, o.verified_by, o.note
    FROM quicksilver.allowlist_override o
    ON CONFLICT (kind, ident) DO UPDATE SET collation_rule = EXCLUDED.collation_rule,
        volatility = EXCLUDED.volatility, options = EXCLUDED.options,
        verified_by = EXCLUDED.verified_by, note = EXCLUDED.note;
    DELETE FROM quicksilver.allowlist a USING quicksilver.allowlist_deleted d
     WHERE a.kind = d.kind AND a.ident = d.ident;
END $$;
REVOKE ALL ON FUNCTION quicksilver.allowlist_reapply() FROM PUBLIC;
