import duckdb
con = duckdb.connect()
con.execute("ATTACH 'ducklake:sqlite:/var/lib/postgresql/tpch/mirror/_ducklake/catalog.sqlite' AS lake (READ_ONLY)")
con.execute("USE lake.public")
for q in ["SELECT l_shipmode, length(l_shipmode), count(*) FROM lineitem GROUP BY 1,2 ORDER BY 1",
          "SELECT r_name, length(r_name) FROM region",
          "SELECT c_mktsegment, length(c_mktsegment), count(*) FROM customer GROUP BY 1,2",
          "SELECT count(*) FROM lineitem", "SELECT count(*) FROM orders", "SELECT count(*) FROM customer",
          "SELECT min(o_orderdate), max(o_orderdate) FROM orders",
          "SELECT p_brand, length(p_brand) FROM part LIMIT 2"]:
    print(q, "->", con.execute(q).fetchall()[:8])
