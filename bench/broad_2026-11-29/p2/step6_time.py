import sys, json, os
sys.path.insert(0, "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p2")
from dk import timeit, md5n
import duckdb
D = "/var/lib/postgresql/prof/p2"
con = duckdb.connect()
con.execute("SET threads=4"); con.execute("SET TimeZone='UTC'")
ref = ("25", "a21493bcedf6d56010cbe65502f0d43b")
res = {"reference": ref, "variants": {}}
def q(orders_file):
    return (f"SELECT date_trunc('month', o.created_at) AS month, sum(o.amount) AS revenue, count(*) AS orders "
            f"FROM read_parquet('{orders_file}') o JOIN read_parquet('{D}/cust_companion.parquet') c ON c.__qs_d_id = o.__qs_d_customer_id GROUP BY 1")
V = [
 ("L0_baseline_rg122880_decimal_orig", "base_rg122880.parquet"),
 ("L1a_rg65536", "rg65536.parquet"),
 ("L1b_rg1000000", "rg1000000.parquet"),
 ("L2_amount_double", "dbl.parquet"),
 ("L3_sorted_by_created_at", "sorted.parquet"),
]
for name, f in V:
    path = f"{D}/{f}"
    rg = con.execute(f"SELECT count(DISTINCT row_group_id) FROM parquet_metadata('{path}')").fetchone()[0]
    sz = os.path.getsize(path)
    sql = q(path)
    ans = md5n(con.execute(sql).fetchall())
    st = timeit(con, sql, 7)
    st.update({"row_groups": rg, "file_bytes": sz, "answer_rows": ans[0], "answer_md5": ans[1], "answer_equal": ans[1] == ref[1]})
    res["variants"][name] = st
    print(f"{name:36s} rg={rg:4d} bytes={sz} min={st['min']:.1f} median={st['median']:.1f} equal={st['answer_equal']}", flush=True)
json.dump(res, open(f"{os.path.dirname(os.path.abspath(__file__))}/step6.json", "w"), indent=1)
