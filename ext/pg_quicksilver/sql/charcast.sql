-- char(n) and varchar(n) columns, and substring with constant positions, through the mirror.
-- The mirror holds a char(n) value padded to n, as the sidecar writes it, and a varchar as text. The
-- engine compares the trimmed form (qs_build_mirror_body), so every shape here is run on the heap and
-- then through the mirror, and the two answers are printed one after the other: they must be identical.
-- The decision after each mirror run says whether the mirror answered, and why it did not when it did not.
-- Runs on the primary (docs/40, "Lock order"); the tables are the test's own.
SET client_min_messages = warning;
CREATE SCHEMA cc;
CREATE SCHEMA ccm;

-- cc.t: char(5), char(1), varchar(8) and text, with the edge values: trailing blanks, an empty
-- string, NULL, a value that is the full length, multi-byte characters, a varchar with a trailing
-- blank (which varchar keeps and char does not).
CREATE TABLE cc.t (id int PRIMARY KEY, c char(5), c1 char(1), v varchar(8), t text);
INSERT INTO cc.t VALUES
  (1, 'ab', 'a', 'ab', 'ab'),
  (2, 'ab   ', ' ', 'ab   ', 'ab   '),
  (3, '', NULL, '', ''),
  (4, NULL, NULL, NULL, NULL),
  (5, 'a b', 'b', 'a b', 'a b'),
  (6, 'é', 'é', 'é', 'é'),
  (7, 'ab', 'a', 'ab ', 'ab '),
  (8, 'abcde', 'z', 'abcdefgh', 'zz'),
  (9, 'ABCDE', 'Z', 'ÄB', 'x');
-- the mirror views are typed as the sidecar types them (its ex.t_str view): char(n) as character(n),
-- varchar(n) as character varying(n), text as text. The engine's own values are the DuckLake's text.
CREATE VIEW ccm.t AS
SELECT r['id']::int AS id, r['c']::character(5) AS c, r['c1']::character(1) AS c1,
  r['v']::character varying(8) AS v, r['t']::text AS t
FROM duckdb.query($$ SELECT * FROM (VALUES
  (1, 'ab   ', 'a', 'ab', 'ab'),
  (2, 'ab   ', ' ', 'ab   ', 'ab   '),
  (3, '     ', NULL, '', ''),
  (4, NULL, NULL, NULL, NULL),
  (5, 'a b  ', 'b', 'a b', 'a b'),
  (6, 'é    ', 'é', 'é', 'é'),
  (7, 'ab   ', 'a', 'ab ', 'ab '),
  (8, 'abcde', 'z', 'abcdefgh', 'zz'),
  (9, 'ABCDE', 'Z', 'ÄB', 'x')
) t(id, c, c1, v, t) $$) r;
SELECT quicksilver.register_mirror('cc.t', 'ccm.t', 1000000000000);
SELECT quicksilver.report_applied_lsn('cc.t', pg_current_wal_lsn());

-- cc.tc: the same character column under the C collation, where ordering is byte order and routes.
CREATE TABLE cc.tc (id int PRIMARY KEY, c char(5) COLLATE "C", v varchar(8) COLLATE "C");
INSERT INTO cc.tc VALUES (1, 'ab', 'ab'), (2, 'ab   ', 'ab   '), (3, 'a b', 'a b'), (4, NULL, NULL), (5, 'Ab', 'Ab');
CREATE VIEW ccm.tc AS
SELECT r['id']::int AS id, r['c']::character(5) AS c, r['v']::character varying(8) AS v
FROM duckdb.query($$ SELECT * FROM (VALUES
  (1, 'ab   ', 'ab'), (2, 'ab   ', 'ab   '), (3, 'a b  ', 'a b'), (4, NULL, NULL), (5, 'Ab   ', 'Ab')
) t(id, c, v) $$) r;
SELECT quicksilver.register_mirror('cc.tc', 'ccm.tc', 1000000000000);
SELECT quicksilver.report_applied_lsn('cc.tc', pg_current_wal_lsn());

\set s01 'SELECT id, c FROM cc.t ORDER BY id'
\set s02 'SELECT id FROM cc.t WHERE c = ''ab'' ORDER BY id'
\set s03 'SELECT id FROM cc.t WHERE c <> ''ab'' ORDER BY id'
\set s04 'SELECT id FROM cc.t WHERE c = '''' ORDER BY id'
\set s05 'SELECT id, c FROM cc.t WHERE c IN (''ab'', ''abcde'', ''zz'') ORDER BY id'
\set s06 'SELECT id FROM cc.t WHERE c = t ORDER BY id'
\set s07 'SELECT id FROM cc.t WHERE c = v ORDER BY id'
\set s08 'SELECT id, c1 FROM cc.t WHERE c1 = ''a'' ORDER BY id'
\set s09 'SELECT id FROM cc.t WHERE c IS NULL OR c = ''abcde'' ORDER BY id'
\set s10 'SELECT a.id, b.id FROM cc.t a JOIN cc.t b ON a.c = b.c AND a.id < b.id ORDER BY 1, 2'
\set s11 'SELECT count(c), count(*) FROM cc.t'
\set s12 'SELECT id, substring(c FROM 1 FOR 2), substring(v FROM 2) FROM cc.t ORDER BY id'
\set s13 'SELECT id FROM cc.t WHERE v LIKE ''ab%'' ORDER BY id'
\set s14 'SELECT id FROM cc.t WHERE v NOT LIKE ''%b'' ORDER BY id'
\set s15 'SELECT s.id, s.c FROM (SELECT id, c FROM cc.t WHERE id < 5) s ORDER BY s.id'
\set s16 'SELECT c, count(*) FROM cc.t GROUP BY c HAVING count(*) > 1'
\set s17 'SELECT id, c FROM cc.tc ORDER BY c, id'
\set s18 'SELECT id FROM cc.tc WHERE c < ''ab'' ORDER BY id'
\set s19 'SELECT id, v FROM cc.tc WHERE v >= ''ab'' ORDER BY v, id'
\set s20 'SELECT id, c FROM cc.t WHERE c = ''ab   '' ORDER BY id'
\set s21 'SELECT id FROM cc.t WHERE c1 = '' '' ORDER BY id'
\set s22 'SELECT id FROM cc.t WHERE v = ''ab '' ORDER BY id'
\set s23 'SELECT id, c FROM cc.t ORDER BY c, id'
\set s24 'SELECT id, substring(v FROM 0 FOR 2) FROM cc.t ORDER BY id'
\set s25 'SELECT id, substring(v FROM id FOR 2) FROM cc.t ORDER BY id'
\set s26 'SELECT max(c) FROM cc.t'
\set s27 'SELECT id, CASE WHEN id > 3 THEN c END FROM cc.t ORDER BY id'
\set s28 'SELECT id FROM cc.t WHERE c LIKE ''ab%'' ORDER BY id'
\set s29 'SELECT id FROM cc.t WHERE octet_length(c) = 5 ORDER BY id'
\set s30 'SELECT c FROM cc.t UNION SELECT c FROM cc.t ORDER BY 1'
\set s31 'SELECT id FROM cc.t WHERE c ~ ''^ab$'' ORDER BY id'
\set s32 'SELECT id, c || ''x'' FROM cc.t ORDER BY id'

-- shapes the mirror answers: the output of a char column, comparisons with constants, with text and
-- with varchar, IN lists, the empty string, NULL, multi-byte values, joins, grouping, substring with
-- constant positions, LIKE on varchar

-- shape 1
SET quicksilver.route = heap;
:s01;
SET quicksilver.route = mirror;
:s01;
SELECT 'output of c' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 2
SET quicksilver.route = heap;
:s02;
SET quicksilver.route = mirror;
:s02;
SELECT 'c = literal' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 3
SET quicksilver.route = heap;
:s03;
SET quicksilver.route = mirror;
:s03;
SELECT 'c <> literal' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 4: the empty string
SET quicksilver.route = heap;
:s04;
SET quicksilver.route = mirror;
:s04;
SELECT 'c = empty' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 5
SET quicksilver.route = heap;
:s05;
SET quicksilver.route = mirror;
:s05;
SELECT 'c IN list' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 6: char against text
SET quicksilver.route = heap;
:s06;
SET quicksilver.route = mirror;
:s06;
SELECT 'c = text column' AS shape, side, reason FROM quicksilver.last_decision();

-- refused: char against varchar. PostgreSQL casts the varchar to char (a binary relabel, not trimmed),
-- so its trailing blanks count there and the engine would not see them: stays on the heap
SET quicksilver.route = heap;
:s07;
SET quicksilver.route = mirror;
:s07;
SELECT 'refused: c = varchar column' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 8: char(1)
SET quicksilver.route = heap;
:s08;
SET quicksilver.route = mirror;
:s08;
SELECT 'char(1) = literal' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 9: NULL and a value of full length
SET quicksilver.route = heap;
:s09;
SET quicksilver.route = mirror;
:s09;
SELECT 'c IS NULL or full length' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 10: join on char
SET quicksilver.route = heap;
:s10;
SET quicksilver.route = mirror;
:s10;
SELECT 'join on c' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 11
SET quicksilver.route = heap;
:s11;
SET quicksilver.route = mirror;
:s11;
SELECT 'count(c)' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 12: text of a char and substring with constant positions
SET quicksilver.route = heap;
:s12;
SET quicksilver.route = mirror;
:s12;
SELECT 'substring(c), substring(v)' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 13: LIKE on varchar
SET quicksilver.route = heap;
:s13;
SET quicksilver.route = mirror;
:s13;
SELECT 'v LIKE' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 14: NOT LIKE on varchar
SET quicksilver.route = heap;
:s14;
SET quicksilver.route = mirror;
:s14;
SELECT 'v NOT LIKE' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 15: a char output of a derived table
SET quicksilver.route = heap;
:s15;
SET quicksilver.route = mirror;
:s15;
SELECT 'output of c in a subquery' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 16: grouping on char, with the padded output
SET quicksilver.route = heap;
:s16;
SET quicksilver.route = mirror;
:s16;
SELECT 'group by c' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 17: ordering of char under the C collation
SET quicksilver.route = heap;
:s17;
SET quicksilver.route = mirror;
:s17;
SELECT 'order by c under C' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 18: comparison of char under the C collation
SET quicksilver.route = heap;
:s18;
SET quicksilver.route = mirror;
:s18;
SELECT 'c < literal under C' AS shape, side, reason FROM quicksilver.last_decision();

-- shape 19: varchar ordering under C
SET quicksilver.route = heap;
:s19;
SET quicksilver.route = mirror;
:s19;
SELECT 'v >= literal under C' AS shape, side, reason FROM quicksilver.last_decision();

-- The shapes that stay on the heap. Their answers are the heap's and are printed the same way; the
-- decision names the construct that refused each one.

-- refused: a character constant with trailing blanks (the engine would keep them)
SET quicksilver.route = mirror;
:s20;
SELECT 'refused: c = constant with trailing blanks' AS shape, side, reason FROM quicksilver.last_decision();
SET quicksilver.route = mirror;
:s21;
SELECT 'refused: char(1) = single blank' AS shape, side, reason FROM quicksilver.last_decision();

-- a varchar keeps its trailing blanks on both sides, so a text constant with them is exact
SET quicksilver.route = heap;
:s22;
SET quicksilver.route = mirror;
:s22;
SELECT 'v = constant with trailing blank' AS shape, side, reason FROM quicksilver.last_decision();

-- ORDER BY char under the database's (ICU) collation: refused
SET quicksilver.route = mirror;
:s23;
SELECT 'refused: order by c under icu' AS shape, side, reason FROM quicksilver.last_decision();

-- substring outside constant positions 1+ and 0+: refused
SET quicksilver.route = mirror;
:s24;
SELECT 'refused: substring from 0' AS shape, side, reason FROM quicksilver.last_decision();
SET quicksilver.route = mirror;
:s25;
SELECT 'refused: substring from a column' AS shape, side, reason FROM quicksilver.last_decision();

-- min/max of char, a CASE that returns char, LIKE and regular expressions on char (they see the padding)
SET quicksilver.route = mirror;
:s26;
SELECT 'refused: max(c)' AS shape, side, reason FROM quicksilver.last_decision();
SET quicksilver.route = mirror;
:s27;
SELECT 'refused: CASE returning c' AS shape, side, reason FROM quicksilver.last_decision();
SET quicksilver.route = mirror;
:s28;
SELECT 'refused: c LIKE' AS shape, side, reason FROM quicksilver.last_decision();
SET quicksilver.route = mirror;
:s29;
SELECT 'refused: octet_length(c)' AS shape, side, reason FROM quicksilver.last_decision();
SET quicksilver.route = mirror;
:s30;
SELECT 'refused: union of char' AS shape, side, reason FROM quicksilver.last_decision();
SET quicksilver.route = mirror;
:s31;
SELECT 'refused: c ~ regex' AS shape, side, reason FROM quicksilver.last_decision();
SET quicksilver.route = mirror;
:s32;
SELECT 'refused: c || text' AS shape, side, reason FROM quicksilver.last_decision();

RESET quicksilver.route;
DROP SCHEMA cc CASCADE;
DROP SCHEMA ccm CASCADE;
