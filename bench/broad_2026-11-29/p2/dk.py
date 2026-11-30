import os, time, statistics, json, hashlib
from decimal import Decimal
from datetime import timezone
import duckdb
CAT = "/var/lib/postgresql/prof/mirror/_ducklake/catalog.sqlite"
def attach():
    con = duckdb.connect()
    t0 = time.perf_counter()
    con.execute(f"ATTACH 'ducklake:sqlite:{CAT}' AS lake (READ_ONLY)")
    attach_ms = (time.perf_counter() - t0) * 1000
    return con, attach_ms
def norm(rows):
    out = []
    for m, rev, o in rows:
        if getattr(m, "tzinfo", None) is not None:
            m = m.astimezone(timezone.utc)
        out.append(f"{m:%Y-%m-%d %H:%M:%S}|{Decimal(rev):.2f}|{int(o)}")
    return out
def md5n(rows):
    lines = sorted(norm(rows))
    return len(lines), hashlib.md5("\n".join(lines).encode()).hexdigest()
def timeit(con, sql, n=7):
    con.execute(sql).fetchall()  # warm-up, discarded
    xs = []
    for _ in range(n):
        t0 = time.perf_counter()
        con.execute(sql).fetchall()
        xs.append((time.perf_counter() - t0) * 1000)
    return {"min": min(xs), "median": statistics.median(xs), "raw": xs}
W_OPEN = 'SELECT date_trunc(\'month\'::text, o.created_at) AS month, sum(o.amount) AS revenue, count(*) AS orders FROM ((SELECT m.id, m.tenant_id, m.customer_id, m.status, m.amount, m.created_at, NULL::integer AS payload, m.note, m.__qs_d_customer_id FROM (SELECT (r.id)::uuid AS id, (r.tenant_id)::integer AS tenant_id, (r.customer_id)::uuid AS customer_id, (r.status)::text AS status, (r.amount)::numeric(12,2) AS amount, (r.created_at)::timestamp with time zone AS created_at, (r.payload)::text AS payload, (r.note)::text AS note, (r.__qs_d_customer_id)::bigint AS __qs_d_customer_id FROM lake."public"."orders" r) m) o JOIN (SELECT m.id, m.tenant_id, m.name, m.email, m.created_at, m.__qs_d_id FROM (SELECT (r.id)::uuid AS id, (r.tenant_id)::integer AS tenant_id, (r.name)::text AS name, (r.email)::text AS email, (r.created_at)::timestamp with time zone AS created_at, (r.__qs_d_id)::bigint AS __qs_d_id FROM lake."public"."customers" r) m) c ON ((c.__qs_d_id = o.__qs_d_customer_id))) GROUP BY (date_trunc(\'month\'::text, o.created_at))'
# uuid-join variant: same SQL, join on the uuid columns
SQL_A = W_OPEN
SQL_B = W_OPEN.replace("ON ((c.__qs_d_id = o.__qs_d_customer_id))", "ON ((c.id = o.customer_id))")
assert SQL_B != SQL_A
