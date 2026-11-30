import json
CAPTURED = json.load(open("/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p2/captured_join.json"))["main"]
assert len(set(CAPTURED)) == 1, "captured statements differ"
P1 = CAPTURED[0]
ORD_WRAP = "system.main.query(' SELECT * FROM lake.\"public\".\"orders\" '::text)"
CUS_WRAP = "system.main.query(' SELECT * FROM lake.\"public\".\"customers\" '::text)"
assert P1.count(ORD_WRAP) == 1 and P1.count(CUS_WRAP) == 1
# P2: same SQL, table function replaced by direct lake reference (casts and all columns kept)
P2 = P1.replace(ORD_WRAP, 'lake."public"."orders"').replace(CUS_WRAP, 'lake."public"."customers"')
assert "system.main" not in P2
OUTER = ("SELECT date_trunc('month'::text, o.created_at) AS month, sum(o.amount) AS revenue, count(*) AS orders "
         "FROM ({ORD}) o JOIN ({CUS}) c ON ((c.__qs_d_id = o.__qs_d_customer_id)) "
         "GROUP BY (date_trunc('month'::text, o.created_at))")
# P3: P2 with the inner subqueries listing only amount, created_at, __qs_d_customer_id (orders) and __qs_d_id (customers); casts kept
P3 = OUTER.format(
    ORD=("SELECT m.amount, m.created_at, m.__qs_d_customer_id FROM (SELECT (r.amount)::numeric(12,2) AS amount, "
         "(r.created_at)::timestamp with time zone AS created_at, (r.__qs_d_customer_id)::bigint AS __qs_d_customer_id "
         "FROM lake.\"public\".\"orders\" r) m"),
    CUS=("SELECT m.__qs_d_id FROM (SELECT (r.__qs_d_id)::bigint AS __qs_d_id FROM lake.\"public\".\"customers\" r) m"))
# P4: P3 with the casts removed (columns as stored)
P4 = OUTER.format(
    ORD=("SELECT m.amount, m.created_at, m.__qs_d_customer_id FROM (SELECT r.amount, r.created_at, r.__qs_d_customer_id "
         "FROM lake.\"public\".\"orders\" r) m"),
    CUS=("SELECT m.__qs_d_id FROM (SELECT r.__qs_d_id FROM lake.\"public\".\"customers\" r) m"))
# P5: hand-written minimal form (exact text from the brief)
P5 = ("SELECT date_trunc('month', o.created_at), sum(o.amount), count(*) FROM lake.public.orders o "
      "JOIN lake.public.customers c ON c.__qs_d_id = o.__qs_d_customer_id GROUP BY 1")
# P0 uses the bench text
Q_JOIN = "SELECT date_trunc('month', o.created_at) AS month, sum(o.amount) AS revenue, count(*) AS orders FROM public.orders o JOIN public.customers c ON c.id = o.customer_id GROUP BY 1"
