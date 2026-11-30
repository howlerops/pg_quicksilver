# Generate TPC-H SF1 with DuckDB's built-in dbgen and export the 8 tables as CSV (header row, comma, quoted when needed).
import duckdb, os, sys
GEN = "/var/lib/postgresql/tpch/gen"
DB = os.path.join(GEN, "tpch_sf1.duckdb")
if os.path.exists(DB):
    os.remove(DB)
con = duckdb.connect(DB)
con.execute("CALL dbgen(sf=1)")
tables = ["region", "nation", "supplier", "part", "partsupp", "customer", "orders", "lineitem"]
for t in tables:
    n = con.execute(f"SELECT count(*) FROM {t}").fetchall()[0][0]
    con.execute(f"COPY {t} TO '{GEN}/{t}.csv' (FORMAT csv, HEADER true)")
    print(t, n, flush=True)
con.close()
