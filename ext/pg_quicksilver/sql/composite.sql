-- Composite primary keys (docs/16, "Composite keys"): a table whose key is two
-- columns is mirrored like any other, and a routed answer over it is the heap's.
-- The tables are the harness's cp_links (PRIMARY KEY (a_id uuid, tag_id int)) and
-- cp_lineitem (PRIMARY KEY (orderkey bigint, linenumber int)), 200,000 rows each,
-- loaded by validate/real/composite_tables.sql; composite.py changes them live.
-- Each grouped answer is printed twice, heap first and then routed: the two
-- blocks must be identical, and the decision after the routed one says mirror.
\set last 'SELECT side, reason FROM quicksilver.last_decision();'
SET search_path = public;
SET client_min_messages = warning;
SELECT quicksilver.forget_last();

-- The mirror holds both tables: each is routed when the aggregate is large.
SET quicksilver.route = auto;
SELECT count(*), sum(qty), sum(tag_id) FROM cp_links;
:last
SELECT count(*), sum(quantity), sum(linenumber) FROM cp_lineitem;
:last

-- Grouped by one member of the key, and by a member of the key with a text
-- column: heap, then routed.
SET quicksilver.route = heap;
SELECT tag_id, count(*) AS n, sum(qty) AS s FROM cp_links GROUP BY tag_id ORDER BY tag_id;
SET quicksilver.route = auto;
SELECT tag_id, count(*) AS n, sum(qty) AS s FROM cp_links GROUP BY tag_id ORDER BY tag_id;
:last

SET quicksilver.route = heap;
SELECT status, count(*) AS n, sum(quantity) AS s FROM cp_lineitem GROUP BY status ORDER BY count(*), sum(quantity);
SET quicksilver.route = auto;
SELECT status, count(*) AS n, sum(quantity) AS s FROM cp_lineitem GROUP BY status ORDER BY count(*), sum(quantity);
:last
SET quicksilver.route = heap;
SELECT linenumber, count(*) AS n, sum(orderkey) AS s FROM cp_lineitem GROUP BY linenumber ORDER BY linenumber;
SET quicksilver.route = auto;
SELECT linenumber, count(*) AS n, sum(orderkey) AS s FROM cp_lineitem GROUP BY linenumber ORDER BY linenumber;
:last

-- A point lookup by the whole key finds the row the heap finds.
SELECT count(*) FROM cp_links l
 WHERE l.a_id = (SELECT a_id FROM cp_links ORDER BY a_id, tag_id LIMIT 1 OFFSET 7)
   AND l.tag_id = (SELECT tag_id FROM cp_links ORDER BY a_id, tag_id LIMIT 1 OFFSET 7);
SET quicksilver.route = heap;
SELECT count(*) FROM cp_lineitem WHERE orderkey = 1234 AND linenumber = 3;
SET quicksilver.route = auto;
SELECT count(*) FROM cp_lineitem WHERE orderkey = 1234 AND linenumber = 3;

RESET quicksilver.route;
