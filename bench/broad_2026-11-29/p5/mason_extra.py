import psycopg, json
URL = open('/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p5/mason_url.txt').read().strip()
out = {}
c = psycopg.connect(URL, autocommit=True)
c.execute("SET TimeZone = 'UTC'")
Q = {"sum_amount": "SELECT sum(amount) FROM orders",
     "q_join_month": "SELECT date_trunc('month', o.created_at) AS month, sum(o.amount) AS revenue, count(*) AS orders FROM public.orders o JOIN public.customers c ON c.id = o.customer_id GROUP BY 1"}
for n, q in Q.items():
    for kind in ["EXPLAIN", "EXPLAIN ANALYZE"]:
        try:
            lines = [r[0] for r in c.execute(f"{kind} {q}").fetchall()]
            out[f"{n}|{kind}"] = {"ok": True, "plan": lines}
            print(f"--- {kind} {n}: ok, {len(lines)} lines"); print("\n".join(lines[:25]))
        except Exception as e:
            out[f"{n}|{kind}"] = {"ok": False, "error": f"{type(e).__name__}: {str(e)[:300]}"}
            print(f"--- {kind} {n}: ERR {out[f'{n}|{kind}']['error']}")
            c = psycopg.connect(URL, autocommit=True); c.execute("SET TimeZone = 'UTC'")
try:
    rows = c.execute("SELECT table_schema, table_name, column_name, data_type, is_nullable FROM information_schema.columns WHERE table_name IN ('orders','customers') AND (column_name IN ('amount','created_at','customer_id','id')) ORDER BY table_name, column_name").fetchall()
    out["types"] = rows
    for r in rows: print("TYPE", r)
except Exception as e:
    print("types ERR", type(e).__name__, str(e)[:300]); out["types_error"] = str(e)[:300]
json.dump(out, open(f"/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p5/mason_explain_types.json", "w"), indent=1, default=str)
