import sqlite3, time, json
CAT = "/var/lib/postgresql/prof/mirror/_ducklake/catalog.sqlite"
def q(con, s):
    return con.execute(s).fetchall()
con = sqlite3.connect(f"file:{CAT}?mode=ro", uri=True)
out = {}
out["tables"] = [r[0] for r in q(con, "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'ducklake%' ORDER BY name")]
out["snapshot_count"] = q(con, "SELECT count(*) FROM ducklake_snapshot")[0][0]
out["snapshot_range"] = q(con, "SELECT min(snapshot_id), max(snapshot_id) FROM ducklake_snapshot")[0]
tid = q(con, "SELECT table_id, table_name FROM ducklake_table WHERE table_name IN ('orders','customers') AND end_snapshot IS NULL")
out["live_tables"] = tid
for t, name in tid:
    live = q(con, f"SELECT count(*), coalesce(sum(record_count),0), coalesce(sum(file_size_bytes),0) FROM ducklake_data_file WHERE table_id={t} AND end_snapshot IS NULL")[0]
    allf = q(con, f"SELECT count(*) FROM ducklake_data_file WHERE table_id={t}")[0][0]
    dels = q(con, f"SELECT count(*) FROM ducklake_delete_file WHERE table_id={t} AND end_snapshot IS NULL")[0][0]
    out[f"{name}"] = {"live_data_files": live[0], "live_rows": live[1], "live_bytes": live[2], "all_data_file_rows_ever": allf, "live_delete_files": dels}
    out[f"{name}_files"] = [r[0] for r in q(con, f"SELECT path FROM ducklake_data_file WHERE table_id={t} AND end_snapshot IS NULL")]
    out[f"{name}_snapshots_touching"] = q(con, f"SELECT count(*) FROM ducklake_snapshot_changes WHERE changes_made LIKE '%{name}%'")[0][0] if 'ducklake_snapshot_changes' in out["tables"] else None
out["latest_snapshot_t0"] = q(con, "SELECT max(snapshot_id), max(snapshot_time) FROM ducklake_snapshot")[0]
print(json.dumps(out, indent=1, default=str))
json.dump(out, open("/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1/catalog_counts.json", "w"), indent=1, default=str)
