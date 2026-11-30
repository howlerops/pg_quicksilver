import sys, json
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p2")
from dk import *
con, _ = attach()
q = {
 "customers": 'SELECT count(*) AS n, count(__qs_d_id) AS nn, count(DISTINCT __qs_d_id) AS nd, min(__qs_d_id) AS mn, max(__qs_d_id) AS mx, count(DISTINCT id) AS id_distinct FROM lake."public"."customers"',
 "orders": 'SELECT count(*) AS n, count(__qs_d_customer_id) AS nn, count(DISTINCT __qs_d_customer_id) AS nd, min(__qs_d_customer_id) AS mn, max(__qs_d_customer_id) AS mx FROM lake."public"."orders"',
 "orders_matching_customers": 'SELECT count(*) FROM lake."public"."orders" o WHERE o.__qs_d_customer_id IN (SELECT __qs_d_id FROM lake."public"."customers")',
 "join_rows_companion": 'SELECT count(*) FROM lake."public"."orders" o JOIN lake."public"."customers" c ON c.__qs_d_id = o.__qs_d_customer_id',
 "join_rows_uuid": 'SELECT count(*) FROM lake."public"."orders" o JOIN lake."public"."customers" c ON c.id = o.customer_id',
 "companion_dense_check": 'SELECT count(*) AS n, count(DISTINCT __qs_d_id) AS nd, max(__qs_d_id) - min(__qs_d_id) + 1 AS span FROM lake."public"."customers"',
}
out = {}
for k, s in q.items():
    out[k] = con.execute(s).fetchall()[0]
    print(k, out[k], flush=True)
json.dump(out, open("/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p2/step5.json", "w"), indent=1, default=str)
