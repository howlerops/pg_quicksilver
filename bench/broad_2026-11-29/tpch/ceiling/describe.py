import duckdb, sys
CAT = "/var/lib/postgresql/tpch/mirror/_ducklake/catalog.sqlite"
con = duckdb.connect()
con.execute(f"ATTACH 'ducklake:sqlite:{CAT}' AS lake (READ_ONLY)")
con.execute("USE lake.public")
out = []
for t in ["region","nation","supplier","part","partsupp","customer","orders","lineitem"]:
    rows = con.execute(f"DESCRIBE {t}").fetchall()
    out.append(t + ": " + ", ".join(f"{r[0]} {r[1]}" for r in rows))
    print(out[-1])
open("/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/tpch/ceiling/describe.txt","w").write("\n".join(out)+"\n")
