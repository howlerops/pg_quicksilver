import sys, json
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p2")
from dk import *
con, _ = attach(); con.execute("SET threads=4")
res = {}
print("default TimeZone in duckdb:", con.execute("SELECT current_setting('TimeZone')").fetchone()[0], flush=True)
res["default_timezone"] = con.execute("SELECT current_setting('TimeZone')").fetchone()[0]
PROJ = 'SELECT (r.created_at)::timestamp with time zone AS created_at, (r.amount)::numeric(12,2) AS amount, (r.__qs_d_customer_id)::bigint AS __qs_d_customer_id FROM lake."public"."orders" r'
P = {
 "i_count_sum_no_group": 'SELECT count(*), sum(amount) FROM lake."public"."orders"',
 "ii_dtrunc_tz_UTC": 'SELECT date_trunc(\'month\', created_at), sum(amount), count(*) FROM lake."public"."orders" GROUP BY 1',
 "ii_dtrunc_tz_default": None,  # filled below with default tz
 "ii_dtrunc_cast_timestamp_UTC": 'SELECT date_trunc(\'month\', CAST(created_at AS TIMESTAMP)), sum(amount), count(*) FROM lake."public"."orders" GROUP BY 1',
 "iii_join_count_only": 'SELECT count(*) FROM (SELECT amount, created_at, __qs_d_customer_id FROM lake."public"."orders") o JOIN (SELECT __qs_d_id FROM lake."public"."customers") c ON c.__qs_d_id = o.__qs_d_customer_id',
 "iv_semijoin_form_group": 'SELECT date_trunc(\'month\', created_at), sum(amount), count(*) FROM lake."public"."orders" WHERE __qs_d_customer_id IN (SELECT __qs_d_id FROM lake."public"."customers") GROUP BY 1',
 "iv_semijoin_form_count_only": 'SELECT count(*) FROM lake."public"."orders" WHERE __qs_d_customer_id IN (SELECT __qs_d_id FROM lake."public"."customers")',
}
for k, sql in P.items():
    if sql is None:
        continue
    if k == "ii_dtrunc_tz_UTC":
        con.execute("SET TimeZone='UTC'")
    st = timeit(con, sql, 7); res[k] = st
    print(f"{k:30s} min={st['min']:.1f} median={st['median']:.1f}", flush=True)
# default TimeZone variant (no SET)
con2, _ = attach(); con2.execute("SET threads=4")
sql = P["ii_dtrunc_tz_UTC"]
st = timeit(con2, sql, 7); res["ii_dtrunc_tz_default"] = st
res["ii_dtrunc_tz_default"]["timezone"] = con2.execute("SELECT current_setting('TimeZone')").fetchone()[0]
print(f"{'ii_dtrunc_tz_default':30s} min={st['min']:.1f} median={st['median']:.1f} tz={res['ii_dtrunc_tz_default']['timezone']}", flush=True)
con.execute("SET TimeZone='UTC'")
json.dump(res, open("/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p2/step4.json", "w"), indent=1)
