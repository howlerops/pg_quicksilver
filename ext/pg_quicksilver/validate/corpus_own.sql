-- Statements over the router's tables (public.orders, 1M rows; public.customers)
-- and the exactness tables (ex.*), built from the seed allowlist's constructs,
-- plus the ones next to them that must stay on the heap. Same format as
-- bench/exactness/corpus: an id line, then one statement.
-- Run with search_path = ex, public; public tables are always qualified.

-- @id own-001
SELECT count(*) FROM public.orders;
-- @id own-002
SELECT status, count(*), sum(amount) FROM public.orders GROUP BY status;
-- @id own-003
SELECT sum(amount) FROM public.orders WHERE created_at >= '2024-01-03 00:00:00+00' AND created_at < '2024-01-05 00:00:00+00';
-- @id own-004
SELECT c.region, sum(o.amount) FROM public.orders o JOIN public.customers c ON c.id = o.customer_id GROUP BY c.region;
-- @id own-005
SELECT id, amount FROM public.orders WHERE amount > 990;
-- @id own-006
SELECT id, amount FROM public.orders ORDER BY amount DESC, id LIMIT 10;
-- @id own-007
SELECT count(*), sum(amount) FROM public.orders WHERE customer_id = 1;
-- @id own-008
SELECT count(*), sum(amount) FROM public.orders WHERE customer_id = 5;
-- @id own-009
SELECT min(id), max(id), min(amount), max(amount), min(created_at), max(created_at) FROM public.orders;
-- @id own-010
SELECT customer_id, count(*) FROM public.orders GROUP BY customer_id ORDER BY customer_id LIMIT 20;
-- @id own-011
SELECT customer_id, sum(amount) AS total FROM public.orders GROUP BY customer_id HAVING sum(amount) > 100000 ORDER BY customer_id;
-- @id own-012
SELECT count(*) FROM public.orders WHERE status = 'paid';
-- @id own-013
SELECT count(*) FROM public.orders WHERE status <> 'paid' AND amount >= 500;
-- @id own-014
SELECT count(*) FROM public.orders WHERE note IS NULL;
-- @id own-015
SELECT count(*) FROM public.orders WHERE note IS NOT NULL AND customer_id = 1;
-- @id own-016
SELECT count(note), count(*) FROM public.orders;
-- @id own-017
SELECT status, min(amount), max(amount) FROM public.orders GROUP BY status;
-- @id own-018
SELECT sum(amount * 2), sum(amount + 1), sum(amount - 1) FROM public.orders;
-- @id own-019
SELECT sum(id), sum(customer_id) FROM public.orders;
-- @id own-020
SELECT sum(id * 2), sum(customer_id + 1), sum(id - customer_id) FROM public.orders;
-- @id own-021
SELECT id, id + 1, id - 1, id * 3, customer_id * 2 FROM public.orders WHERE id <= 2000 ORDER BY id;
-- @id own-022
SELECT id, amount, amount * 2, amount + 0.5, amount - 100 FROM public.orders WHERE id > 999000 ORDER BY id;
-- @id own-023
SELECT id, amount * amount FROM public.orders WHERE id > 999900 ORDER BY id;
-- @id own-024
SELECT count(*) FROM public.orders WHERE amount = 42.42;
-- @id own-025
SELECT count(*) FROM public.orders WHERE amount BETWEEN 10 AND 20;
-- @id own-026
SELECT count(*) FROM public.orders WHERE id IN (1, 2, 3, 500000) OR customer_id = 1;
-- @id own-027
SELECT CASE WHEN amount < 100 THEN 1 WHEN amount < 500 THEN 2 ELSE 3 END AS bucket, count(*) FROM public.orders GROUP BY 1 ORDER BY 1;
-- @id own-028
SELECT coalesce(note, 'none') = 'none' AS missing, count(*) FROM public.orders GROUP BY 1;
-- @id own-029
SELECT count(*) FROM public.orders WHERE NOT (status = 'new' OR status = 'paid');
-- @id own-030
SELECT count(*) FROM public.orders WHERE (amount > 500) IS TRUE;
-- @id own-031
SELECT o.id, c.name, c.region FROM public.orders o JOIN public.customers c ON c.id = o.customer_id WHERE o.id > 999990 ORDER BY o.id;
-- @id own-032
SELECT c.id, count(o.id) FROM public.customers c LEFT JOIN public.orders o ON o.customer_id = c.id GROUP BY c.id ORDER BY c.id LIMIT 30;
-- @id own-033
SELECT c.region, count(*), min(o.amount), max(o.amount) FROM public.orders o JOIN public.customers c ON c.id = o.customer_id WHERE o.status = 'paid' GROUP BY c.region;
-- @id own-034
SELECT region, count(*) FROM public.customers GROUP BY region;
-- @id own-035
SELECT q.customer_id, q.n FROM (SELECT customer_id, count(*) AS n FROM public.orders GROUP BY customer_id) q WHERE q.n > 100 ORDER BY q.customer_id;
-- @id own-036
SELECT count(*) FROM (SELECT id FROM public.orders WHERE amount > 900) q;
-- @id own-037
SELECT created_at, id FROM public.orders WHERE created_at < '2024-01-01 00:01:00+00' ORDER BY created_at, id;
-- @id own-038
SELECT max(created_at) FROM public.orders WHERE customer_id = 1;
-- @id own-039
SELECT id FROM public.orders WHERE created_at = '2024-01-05 12:00:00+00';
-- @id own-040
SELECT id, customer_id, status, amount, created_at, note FROM public.orders WHERE id > 999950 ORDER BY id;
-- @id own-041
SELECT * FROM public.orders WHERE customer_id = 1 AND amount > 999.9 ORDER BY id;
-- @id own-042
SELECT id, note FROM public.orders WHERE note = 'n-777';
-- @id own-043
SELECT count(*) FROM public.orders o WHERE o.amount > 999 AND o.customer_id > 5000;
-- @id own-044
SELECT status, customer_id, count(*) FROM public.orders WHERE customer_id < 10 GROUP BY status, customer_id ORDER BY customer_id, count(*) DESC, max(id);
-- @id own-045
SELECT sum(CASE WHEN status = 'paid' THEN amount ELSE 0 END), sum(CASE WHEN status = 'new' THEN 1 ELSE 0 END) FROM public.orders;
-- @id own-046
SELECT id FROM public.orders ORDER BY id DESC LIMIT 5;
-- @id own-047
SELECT id, note FROM public.orders WHERE id <= 30 ORDER BY note IS NULL, id;

-- the same shapes that must stay on the heap
-- @id own-100
SELECT count(*) FROM public.orders WHERE id / 2 = 5;
-- @id own-101
SELECT avg(amount) FROM public.orders;
-- @id own-102
SELECT status, count(*) FROM public.orders GROUP BY status ORDER BY status;
-- @id own-103
SELECT min(status), max(note) FROM public.orders;
-- @id own-104
SELECT count(*) FROM public.orders WHERE status < 'paid';
-- @id own-105
SELECT count(*) FROM public.orders WHERE created_at < now();
-- @id own-106
SELECT count(*) FROM public.orders WHERE note LIKE 'n-1%';
-- @id own-107
SELECT * FROM public.orders LIMIT 10;
-- @id own-108
SELECT count(*) FROM public.orders o JOIN public.audit_log a ON a.id = o.id;
-- @id own-109
SELECT count(*), sum(amount)::float8 FROM public.orders;
-- @id own-110
SELECT upper(status), count(*) FROM public.orders GROUP BY 1;
-- @id own-111
SELECT count(*) FROM public.orders WHERE created_at::date = '2024-01-05';
-- @id own-112
SELECT count(DISTINCT customer_id) FROM public.orders;
-- @id own-113
SELECT id, row_number() OVER (ORDER BY id) FROM public.orders WHERE id < 20;
-- @id own-114
SELECT order_total(5), count(*) FROM public.orders;
-- @id own-115
SELECT count(*) FROM public.orders WHERE amount > 990 AND random() >= 0;
-- @id own-116
SELECT id FROM public.orders WHERE id < 5 UNION ALL SELECT id FROM public.orders WHERE id > 999998;
-- @id own-117
SELECT o.id FROM public.orders o WHERE EXISTS (SELECT 1 FROM public.customers c WHERE c.id = o.customer_id AND c.region = 'emea') AND o.id > 999990;
-- @id own-118
SELECT sum(amount) / count(*) FROM public.orders;
-- @id own-119
SELECT current_date, count(*) FROM public.orders;
-- @id own-120
SELECT tableoid::regclass, count(*) FROM public.orders GROUP BY 1;
-- @id own-121
SELECT o FROM public.orders o WHERE id = 3;
-- @id own-122
SELECT ctid, id FROM public.orders WHERE id = 3;

-- seed constructs over the exactness tables (NULLs, extremes, both write paths)
-- @id own-200
SELECT count(*), count(i), count(bi), count(n), count(si) FROM t_num;
-- @id own-201
SELECT sum(i), sum(bi), sum(n), sum(n0) FROM t_num WHERE id < 9000;
-- @id own-202
SELECT min(si), max(si), min(i), max(i), min(bi), max(bi), min(n), max(n), min(n0), max(n0) FROM t_num;
-- @id own-203
SELECT g, count(*), sum(i), sum(n), min(bi), max(bi) FROM t_num GROUP BY g ORDER BY g;
-- @id own-204
SELECT id, i, bi, n FROM t_num ORDER BY i DESC, id;
-- @id own-205
SELECT id, i, bi, n FROM t_num ORDER BY bi NULLS FIRST, id;
-- @id own-206
SELECT id, n FROM t_num ORDER BY n DESC NULLS LAST, id LIMIT 40;
-- @id own-207
SELECT id FROM t_num WHERE i > 0 AND bi < 0 ORDER BY id;
-- @id own-208
SELECT id FROM t_num WHERE si = i OR si < bi ORDER BY id;
-- @id own-209
SELECT id, i + 1, i - 1, i * 2 FROM t_num WHERE id < 9000 ORDER BY id;
-- @id own-210
SELECT id, bi + 1, bi - i, bi * 2 FROM t_num WHERE id < 9000 ORDER BY id;
-- @id own-211
SELECT id, n + n0, n - n0, n * n0 FROM t_num WHERE id < 9000 ORDER BY id;
-- @id own-212
SELECT id, n * 3, n + 1, n0 - 7 FROM t_num WHERE id < 9000 ORDER BY id;
-- @id own-213
SELECT id, i IS NULL, n IS NOT NULL, b IS TRUE, b IS NOT FALSE, b IS UNKNOWN FROM t_num ORDER BY id;
-- @id own-214
SELECT id, coalesce(i, 0), coalesce(n, 0.00), coalesce(bi, i, si) FROM t_num ORDER BY id;
-- @id own-215
SELECT id, CASE WHEN i > 0 THEN n WHEN i < 0 THEN n0 ELSE NULL END FROM t_num ORDER BY id;
-- @id own-216
SELECT b, count(*) FROM t_num GROUP BY b ORDER BY b;
-- @id own-217
SELECT id FROM t_num WHERE b ORDER BY id LIMIT 25;
-- @id own-218
SELECT id FROM t_num WHERE NOT b AND i <> 5 ORDER BY id LIMIT 25;
-- @id own-219
SELECT id, i FROM t_num WHERE i IN (1, 2, 3, 100, -100, 2147483647) ORDER BY id;
-- @id own-220
SELECT id, i + 1 FROM t_num WHERE id >= 9000 ORDER BY id;
-- @id own-221
SELECT id, bi * 2 FROM t_num WHERE id >= 9000 ORDER BY id;
-- @id own-222
SELECT sum(bi) FROM t_num;
-- @id own-223
SELECT id, d FROM t_time WHERE d >= '2024-03-01' AND d < '2024-04-01' ORDER BY d, id;
-- @id own-224
SELECT min(d), max(d), min(ts), max(ts), min(tz), max(tz) FROM t_time;
-- @id own-225
SELECT id, ts FROM t_time WHERE ts > '2024-06-01 12:00:00' ORDER BY ts DESC, id LIMIT 30;
-- @id own-226
SELECT id, tz FROM t_time WHERE tz <= '2024-03-10 03:00:00-04' ORDER BY tz, id;
-- @id own-227
SELECT d, count(*) FROM t_time GROUP BY d ORDER BY d LIMIT 50;
-- @id own-228
SELECT id, d, ts, tz FROM t_time ORDER BY id;
-- @id own-229
SELECT id, u FROM t_str WHERE u = 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11' ORDER BY id;
-- @id own-230
SELECT id, u FROM t_str ORDER BY id;
-- @id own-231
SELECT g, count(*) FROM t_str GROUP BY g;
-- @id own-232
SELECT id, t FROM t_str WHERE t = 'apple' OR t <> g ORDER BY id;
-- @id own-233
SELECT id, t, g FROM t_str ORDER BY id;
-- @id own-234
SELECT count(u), count(t), count(g) FROM t_str;
-- @id own-235
SELECT o.id, o.amount, c.name FROM orders o JOIN customers c ON c.id = o.cust_id ORDER BY o.id;
-- @id own-236
SELECT c.id, c.name, count(o.id), sum(o.amount) FROM customers c LEFT JOIN orders o ON o.cust_id = c.id GROUP BY c.id, c.name ORDER BY c.id;
-- @id own-237
SELECT o.status, count(*), sum(o.qty), sum(o.amount) FROM orders o GROUP BY o.status;
-- @id own-238
SELECT o.id, o.qty * 2, o.amount * o.qty FROM orders o ORDER BY o.id;
-- @id own-239
SELECT c.region, count(*) FROM customers c GROUP BY c.region;
-- @id own-240
SELECT id, created FROM customers WHERE created > '2023-06-01' ORDER BY created, id;
-- @id own-241
SELECT o.id, o.placed FROM orders o WHERE o.placed >= '2024-01-01 00:00:00+00' ORDER BY o.placed, o.id LIMIT 60;
-- @id own-242
SELECT q.g, q.s FROM (SELECT g, sum(i) AS s FROM t_num GROUP BY g) q WHERE q.s IS NOT NULL ORDER BY q.g;
-- @id own-243
SELECT g, sum(n) FROM t_num GROUP BY g HAVING count(*) > 10 ORDER BY g;
-- @id own-244
SELECT id, nu FROM t_num ORDER BY id;
-- @id own-245
SELECT id, vc, ch FROM t_str ORDER BY id;
-- @id own-246
SELECT id, e, ip FROM t_str ORDER BY id;
-- @id own-247
SELECT id, r, d FROM t_num ORDER BY id;
-- @id own-248
SELECT id, si + si, si * si FROM t_num ORDER BY id;
-- @id own-249
SELECT id, i * i FROM t_num WHERE id < 9000 ORDER BY id;
-- @id own-250
SELECT id, bi * bi FROM t_num WHERE id < 100 ORDER BY id;

-- char(n) and varchar(n) (ex.t_str: ch char(8) with trailing and leading blanks, NULL and '' rows,
-- multi-byte values; vc varchar(40), kept as written; t text). Routed where the trimmed comparison is
-- PostgreSQL's bpchar comparison (sql/charcast.sql); the rest must stay on the heap and agree with it.
-- @id char-001
SELECT id, ch FROM t_str WHERE ch = 'banana' ORDER BY id;
-- @id char-002
SELECT count(*) FROM t_str WHERE ch <> 'banana';
-- @id char-003
SELECT id, ch FROM t_str WHERE ch IN ('banana', 'Zebra', 'uber', 'x') ORDER BY id;
-- @id char-004
SELECT id, ch FROM t_str WHERE ch = '' ORDER BY id;
-- @id char-005
SELECT id, ch FROM t_str WHERE ch IS NULL ORDER BY id;
-- @id char-006
SELECT id, ch FROM t_str WHERE id < 40 ORDER BY id;
-- @id char-007
SELECT id FROM t_str WHERE ch = t ORDER BY id;
-- @id char-008
SELECT id FROM t_str WHERE ch = vc ORDER BY id;
-- @id char-009
SELECT id, substring(ch FROM 2 FOR 3), substring(vc FROM 2) FROM t_str WHERE id < 60 ORDER BY id;
-- @id char-010
SELECT g, count(*) FROM t_str WHERE ch = 'naive' GROUP BY g ORDER BY g;
-- @id char-011
SELECT id, vc FROM t_str WHERE vc LIKE 'User 1%' ORDER BY id;
-- @id char-012
SELECT count(*) FROM t_str WHERE vc NOT LIKE '%9';
-- @id char-013
SELECT ch, count(*) FROM t_str GROUP BY ch HAVING count(*) > 2;
-- @id char-014
SELECT max(ch) FROM t_str;
-- @id char-015
SELECT id, length(ch), octet_length(ch) FROM t_str WHERE id < 30 ORDER BY id;
-- @id char-016
SELECT id, ch || '!' FROM t_str WHERE id < 30 ORDER BY id;
-- @id char-017
SELECT id, ch FROM t_str WHERE id = (SELECT min(id) FROM t_str WHERE ch = 'Zebra') ORDER BY id;
-- @id char-018
SELECT a.id, b.id FROM t_str a JOIN t_str b ON a.ch = b.ch AND a.id < b.id WHERE a.id < 300 ORDER BY 1, 2;
-- @id char-019
SELECT id, CASE WHEN id % 2 = 0 THEN ch END FROM t_str WHERE id < 40 ORDER BY id;
-- @id char-020
SELECT id, ch FROM t_str WHERE ch = 'Zebra   ' ORDER BY id;
-- @id char-021
SELECT id, substring(ch FROM 1 FOR 2) FROM t_str WHERE ch = 'Éclair' ORDER BY id;
-- @id char-022
SELECT id, vc FROM t_str WHERE vc = 'User 4  ' ORDER BY id;
-- @id char-023
SELECT count(*) FROM t_str WHERE ch = 'naïve' OR ch = 'naive';
-- @id char-024
SELECT id, ch FROM t_str WHERE ch LIKE 'a%' ORDER BY id;

-- Common table expressions (feature cte): non-recursive, read once and twice, over the 1M-row and exactness tables
-- @id own-cte-001
WITH c AS (SELECT customer_id, count(*) AS n, sum(amount) AS s FROM public.orders GROUP BY customer_id) SELECT count(*), sum(n) FROM c;
-- @id own-cte-002
WITH c AS (SELECT cust_id, count(*) AS n FROM ex.orders GROUP BY cust_id) SELECT c.n, count(*) FROM c GROUP BY c.n ORDER BY c.n;
-- @id own-cte-003
WITH c AS (SELECT id FROM ex.customers WHERE tier IS NOT NULL) SELECT count(*) FROM ex.orders o JOIN c ON c.id = o.cust_id;
-- @id own-cte-004
WITH a AS (SELECT id, qty FROM ex.orders), b AS (SELECT qty, count(*) AS n FROM a GROUP BY qty) SELECT qty IS NULL, sum(n) FROM b GROUP BY 1 ORDER BY 1;
-- @id own-cte-005
WITH c AS MATERIALIZED (SELECT id, u FROM ex.t_str) SELECT count(*), count(u) FROM c WHERE id > 100;
-- @id own-cte-006
SELECT count(*) FROM ex.t_num t WHERE t.id IN (WITH x AS (SELECT id FROM ex.t_num WHERE i > 0) SELECT id FROM x);
-- @id own-cte-007
WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 20) SELECT count(*), sum(n) FROM r, ex.customers c WHERE c.id = 1;

-- DISTINCT aggregates (feature agg_distinct): integers, bigint, numeric, uuid, dates, timestamps, text, booleans
-- @id own-dist-001
SELECT count(DISTINCT customer_id), count(DISTINCT status), count(DISTINCT created_at) FROM public.orders;
-- @id own-dist-002
SELECT sum(DISTINCT amount), count(DISTINCT amount), count(DISTINCT note) FROM public.orders;
-- @id own-dist-003
SELECT status, count(DISTINCT customer_id) FROM public.orders GROUP BY status ORDER BY status;
-- @id own-dist-004
SELECT count(DISTINCT cust_id), sum(DISTINCT qty), count(DISTINCT placed), count(DISTINCT note) FROM ex.orders;
-- @id own-dist-005
SELECT count(DISTINCT n), sum(DISTINCT i), count(DISTINCT bi), count(DISTINCT b), sum(DISTINCT si) FROM ex.t_num;
-- @id own-dist-006
SELECT count(DISTINCT u), count(DISTINCT t), count(DISTINCT e) FROM ex.t_str;
-- @id own-dist-007
SELECT count(DISTINCT d), count(DISTINCT ts), count(DISTINCT tz) FROM ex.t_time;

-- uuid ordering (operators < <= > >= and ORDER BY on uuid): every value of ex.t_str's u column in order
-- @id own-uuid-001
SELECT id, u FROM ex.t_str ORDER BY u, id;
-- @id own-uuid-002
SELECT count(*) FROM ex.t_str WHERE u < 'c0000000-0000-0000-0000-000000000000';
-- @id own-uuid-003
SELECT count(*) FROM ex.t_str WHERE u >= '40000000-0000-0000-0000-000000000000' AND u <= 'a0000000-0000-0000-0000-000000000000';
-- @id own-uuid-004
SELECT id, u FROM ex.t_str WHERE u > 'ffffff00-0000-0000-0000-000000000000' ORDER BY u DESC, id LIMIT 20;

-- width_bucket (double precision of an integer; integral bounds; count 1..2^20): histograms over the tables
-- @id own-wb-001
SELECT width_bucket(customer_id, 0, 10001, 20) AS b, count(*), sum(customer_id) FROM public.orders GROUP BY 1 ORDER BY 1;
-- @id own-wb-002
SELECT width_bucket(i, -1000, 1000, 7) AS b, count(*), sum(id) FROM ex.t_num GROUP BY 1 ORDER BY 1 NULLS LAST;
-- @id own-wb-003
SELECT width_bucket(qty, 100, 0, 5) AS b, count(*) FROM ex.orders GROUP BY 1 ORDER BY 1 NULLS LAST;
-- @id own-wb-004
SELECT id, width_bucket(i, 0, 1, 1), width_bucket(i, 2147483647, -2147483647, 1048576) FROM ex.t_num WHERE id <= 20 ORDER BY id;

-- must stay on the heap: a numeric operand, a bigint operand, a float operand
-- @id own-heap-wb-001
SELECT width_bucket(amount, 0, 1000, 10), count(*) FROM public.orders GROUP BY 1 ORDER BY 1;
-- @id own-heap-wb-002
SELECT width_bucket(bi, 0, 1000, 10), count(*) FROM ex.t_num GROUP BY 1 ORDER BY 1;
-- @id own-heap-wb-003
SELECT width_bucket(d, 0, 1000, 10), count(*) FROM ex.t_num GROUP BY 1 ORDER BY 1;
-- @id own-heap-dist-001
SELECT count(DISTINCT iv) FROM ex.t_time;
-- @id own-heap-dist-002
SELECT count(DISTINCT ip) FROM ex.t_str;

-- @id own-251
SELECT sum(amount*2) FROM public.orders;
-- @id own-252
SELECT sum(1 - amount) FROM public.orders;
-- @id own-253
SELECT sum(amount + 1) FROM public.orders;
-- @id own-254
SELECT sum(amount - 1.5) FROM public.orders;
-- @id own-255
SELECT sum(amount * amount) FROM public.orders;
-- @id own-256
SELECT sum(amount * (1 - 0.05)) FROM public.orders;
-- @id own-257
SELECT sum(amount * customer_id) FROM public.orders;
-- @id own-258
SELECT sum(customer_id * amount) FROM public.orders;
-- @id own-259
SELECT sum(amount * 1000000000000.00) FROM public.orders;
-- @id own-260
SELECT sum(amount * (1 + 0.5) * (1 - 0.25)) FROM public.orders;
-- @id own-261
SELECT max(amount * 2), min(1 - amount) FROM public.orders;
-- @id own-262
SELECT id, amount * 2, 1 - amount FROM public.orders WHERE id <= 5 ORDER BY id;
-- @id own-263
SELECT id, amount * amount FROM public.orders WHERE id <= 5 ORDER BY id;
-- @id own-264
SELECT count(*) FROM public.orders WHERE amount * 2 > 100;
-- @id own-265
SELECT count(*) FROM public.orders WHERE 1 - amount < 0;
-- @id own-266
SELECT status, sum(amount * (1 + 0.1)) FROM public.orders GROUP BY status ORDER BY 1;
-- @id own-267
SELECT sum(amount * (2 - amount)) FROM public.orders;
-- @id own-268
SELECT sum(amount + customer_id) FROM public.orders;
-- @id own-269
SELECT sum(amount * 2) + 1 FROM public.orders;
-- @id own-270
SELECT sum(2 * amount) FROM public.orders;
-- @id own-271
SELECT sum(amount * 10000000000) FROM public.orders;
-- @id own-272
SELECT sum(amount * 9999999999999999) FROM public.orders;
-- @id own-273
SELECT sum(amount * 2.00000000000000000000) FROM public.orders;
-- @id own-274
SELECT sum(amount * 0) FROM public.orders;
-- @id own-275
SELECT sum(amount * -1) FROM public.orders;
-- @id own-276
SELECT sum(-amount) FROM public.orders;
-- @id own-277
SELECT sum(amount / 2) FROM public.orders;
-- @id own-278
SELECT sum(amount * 2)::float8 FROM public.orders;
-- @id own-279
SELECT sum(amount * 1.5) FROM public.orders WHERE amount > 500;
-- @id own-280
SELECT id, n * 2, n + 1, n - 1, 1 - n, 2 * n FROM t_num WHERE id < 60 ORDER BY id;
-- @id own-281
SELECT id, n * n, n * n0, n0 * 2 FROM t_num WHERE id < 60 ORDER BY id;
-- @id own-282
SELECT sum(n * (1 - 0.05)), sum(n + n0), sum(1 - n) FROM t_num;
-- @id own-283
SELECT count(*) FROM t_num WHERE n * 2 > 10 AND 1 - n < 0;
-- @id own-284
SELECT sum(n * i), sum(n * bi) FROM t_num;
-- @id own-285
SELECT id, n * 1000000000000.00, n * 9999999999999999 FROM t_num WHERE id < 40 ORDER BY id;
