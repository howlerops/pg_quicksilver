# DuckDB 2.0.1's built-in TPC-H query text (validation parameters), written verbatim, one file per query.
import duckdb, os
OUT = "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/tpch/queries"
con = duckdb.connect()
rows = con.execute("SELECT query_nr, query FROM tpch_queries() ORDER BY query_nr").fetchall()
for nr, q in rows:
    with open(os.path.join(OUT, f"q{int(nr):02d}.sql"), "w") as f:
        f.write(q.rstrip() + "\n")
print("queries written:", len(rows))
