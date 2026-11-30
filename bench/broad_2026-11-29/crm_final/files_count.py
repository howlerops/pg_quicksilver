"""usage: files_count.py  -> prints JSON: per mirrored table, files and bytes by kind (base, delta = data; dv = delete
vectors; index = index files; other), plus totals for the whole mirror directory."""
import json, os, sys

M = "/var/lib/postgresql/crm/mirror"
TABLES = ["crm.users", "crm.accounts", "crm.contacts", "crm.opportunities", "crm.activities",
          "crm.opportunity_stage_history", "crm.tags", "crm.account_tags"]
out = {"tables": {}}
tot_files = tot_bytes = 0
for t in TABLES:
    d = os.path.join(M, t)
    rec = {}
    for sub in ["base", "delta", "dv", "index"]:
        p = os.path.join(d, sub)
        n = b = 0
        if os.path.isdir(p):
            for name in os.listdir(p):
                fp = os.path.join(p, name)
                if os.path.isfile(fp):
                    n += 1
                    b += os.path.getsize(fp)
        rec[sub] = {"files": n, "bytes": b}
    rec["data_files"] = rec["base"]["files"] + rec["delta"]["files"]
    rec["delete_files"] = rec["dv"]["files"]
    out["tables"][t] = rec
fc = fb = 0
for root, _, names in os.walk(M):
    for n in names:
        try:
            fb += os.path.getsize(os.path.join(root, n)); fc += 1
        except OSError:
            pass
out["mirror_total_files"] = fc
out["mirror_total_bytes"] = fb
out["mirror_data_files"] = sum(v["data_files"] for v in out["tables"].values())
out["mirror_delete_files"] = sum(v["delete_files"] for v in out["tables"].values())
out["ducklake_catalog_files"] = sum(1 for root, _, names in os.walk(os.path.join(M, "_ducklake")) for _ in names)
print(json.dumps(out, indent=1))
