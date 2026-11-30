import sys, json, os
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p2")
from dk import *
D = "/var/lib/postgresql/prof/p2"
con, _ = attach(); con.execute("SET threads=4"); con.execute("SET TimeZone='UTC'")
print("source schema:", con.execute('DESCRIBE SELECT created_at, amount, __qs_d_customer_id FROM lake."public"."orders"').fetchall(), flush=True)
print("customers companion type:", con.execute('DESCRIBE SELECT __qs_d_id FROM lake."public"."customers"').fetchall(), flush=True)
ORD = 'SELECT created_at, amount, __qs_d_customer_id FROM lake."public"."orders"'
copies = {
 "cust_companion.parquet": 'COPY (SELECT __qs_d_id FROM lake."public"."customers") TO \'%s/cust_companion.parquet\' (FORMAT PARQUET)',
 "base_rg122880.parquet": 'COPY (%s) TO \'%s/base_rg122880.parquet\' (FORMAT PARQUET, ROW_GROUP_SIZE 122880)',
 "rg65536.parquet": 'COPY (%s) TO \'%s/rg65536.parquet\' (FORMAT PARQUET, ROW_GROUP_SIZE 65536)',
 "rg1000000.parquet": 'COPY (%s) TO \'%s/rg1000000.parquet\' (FORMAT PARQUET, ROW_GROUP_SIZE 1000000)',
 "dbl.parquet": 'COPY (SELECT created_at, CAST(amount AS DOUBLE) AS amount, __qs_d_customer_id FROM lake."public"."orders") TO \'%s/dbl.parquet\' (FORMAT PARQUET, ROW_GROUP_SIZE 122880)',
 "sorted.parquet": 'COPY (%s ORDER BY created_at) TO \'%s/sorted.parquet\' (FORMAT PARQUET, ROW_GROUP_SIZE 122880)',
}
for name, tmpl in copies.items():
    p = f"{D}/{name}"
    if os.path.exists(p): os.remove(p)
    if name == "cust_companion.parquet":
        s = tmpl % D
    elif name.startswith("dbl"):
        s = tmpl % D
    elif name.startswith("sorted"):
        s = tmpl % (ORD, D)
    else:
        s = tmpl % (ORD, D)
    con.execute(s)
    print("wrote", name, os.path.getsize(p), flush=True)
