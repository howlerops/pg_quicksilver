# Exact DuckDB-side statements the routed plan sent, captured from DuckDB's QueryLog (cap_log2.py).
W = "SELECT m.id, m.tenant_id, m.customer_id, m.status, m.amount, m.created_at, NULL::integer AS payload, m.note FROM (SELECT (r.id)::uuid AS id, (r.tenant_id)::integer AS tenant_id, (r.customer_id)::uuid AS customer_id, (r.status)::text AS status, (r.amount)::numeric(12,2) AS amount, (r.created_at)::timestamp with time zone AS created_at, (r.payload)::text AS payload, (r.note)::text AS note, (r.__qs_d_customer_id)::bigint AS __qs_d_customer_id FROM system.main.query(' SELECT * FROM lake.\"public\".\"orders\" '::text) r) m"
DUCK_SQL = {
 "Q_COUNT_STAR": f"SELECT count(*) AS count FROM ({W}) orders",
 "Q_COUNT_BY_STATUS": f"SELECT status, count(*) AS count FROM ({W}) orders GROUP BY status",
 "Q_ONE_MONTH": f"SELECT count(*) AS count, sum(amount) AS sum FROM ({W}) orders WHERE ((created_at >= '2025-06-01 00:00:00+00'::timestamp with time zone) AND (created_at < '2025-07-01 00:00:00+00'::timestamp with time zone))",
}
# In-process equivalent of the same statement without pg_duckdb's system.main.query wrapper (not runnable in plain duckdb).
DUCK_SQL_INPROC = {
 "Q_COUNT_STAR": 'SELECT count(*) AS count FROM lake."public"."orders"',
 "Q_COUNT_BY_STATUS": 'SELECT status, count(*) AS count FROM lake."public"."orders" GROUP BY status',
 "Q_ONE_MONTH": "SELECT count(*) AS count, sum(amount) AS sum FROM lake.\"public\".\"orders\" WHERE created_at >= TIMESTAMPTZ '2025-06-01 00:00:00+00' AND created_at < TIMESTAMPTZ '2025-07-01 00:00:00+00'",
}
