import re, glob, collections, json
D = "/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p1"
# bucket rules, applied to a frame line; the innermost frame that matches decides the sample's bucket
RULES = [
 ("i_quicksilver", r"pg_quicksilver\.so|\bin qs_|\bin QS_|quicksilver"),
 ("iv_ducklake_catalog", r"DuckLake|ducklake|Ducklake|sqlite|Sqlite|SQLITE"),
 ("iii_duckdb_plan", r"duckdb::(Parser|Binder|Planner|Optimizer|Transformer|FilterPushdown|PhysicalPlan|PlanGenerator|Prepare|ClientContext::(CreatePrepared|SubmitStatement|QueryInternal|Query\b)|Catalog::|CatalogEntryRetriever|EntryLookup|LogicalOperator|BindContext|ExpressionBinder|SQLStatement|Connection::Query|Connection::Prepare)|RunBuiltInOptimizers|CreatePreparedStatement|SubmitStatement|ParseQuery|BindStatement|Binder|Optimizer"),
 ("ii_pgduckdb_deparse", r"deparse|get_query_def|get_rule|get_from_clause|get_select|get_target|get_const_expr|get_oper_expr|get_func_expr|ruleutils|pg_get_|get_sort_group|get_with_clause|get_setop|get_query_def|make_viewdef|pgduckdb_(get|deparse|query|plan|create|prepare|build|transform)"),
 ("v_execution_parquet", r"PhysicalOperator|Pipeline|Parquet|parquet|Executor|ExecuteTask|TaskExecutor|ReadAhead|Prefetch|Decompress|Thread|Aggregate|HashGroup|Scan|ExecuteInternal|ExecuteTasks|ProcessChunk|Sink|Source|ColumnData|Buffer"),
 ("vi_result_conversion", r"FetchChunk|pgduckdb_.*(Datum|Tuple|Slot|Convert|Result|Fetch|Chunk)|Convert|ToPostgres|Datum|TupleTableSlot|ExecCustomScan|ExecuteQuery|Duckdb_ExecCustomScan|Duckdb_ReScan|DuckdbRangeTableEntry"),
]
RULES = [(n, re.compile(p)) for n, p in RULES]
frame_re = re.compile(r"^#(\d+)\s+(?:0x[0-9a-f]+ in )?(.*)$")
files = sorted(glob.glob(f"{D}/samples/s_*.txt"))
bucket_counts = collections.Counter(); inclusive = collections.Counter(); leaves = collections.Counter()
per_sample = []
for f in files:
    frames = []
    for line in open(f):
        m = frame_re.match(line.strip())
        if m: frames.append(m.group(2))
    if not frames:
        bucket_counts["vii_other(no frames)"] += 1; per_sample.append(None); continue
    leaves[re.sub(r"\(.*", "", frames[0])[:110] + "  [" + (frames[0].split("from ")[-1].split("/")[-1] if "from " in frames[0] else "?") + "]"] += 1
    chosen = None; sets = set()
    for fr in frames:
        for name, rx in RULES:
            if rx.search(fr):
                sets.add(name)
                if chosen is None: chosen = name
    if chosen is None: chosen = "vii_other"
    bucket_counts[chosen] += 1
    for s in sets: inclusive[s] += 1
    per_sample.append({"file": f.split("/")[-1], "innermost_bucket": chosen, "depth": len(frames)})
print("samples:", len(files))
print("innermost-matching-frame bucket counts:")
for k, v in sorted(bucket_counts.items()): print(f"  {k:28s} {v}")
print("inclusive (sample's stack contains a frame of bucket):")
for k in [r[0] for r in RULES]: print(f"  {k:28s} {inclusive[k]}")
print("top leaf frames:")
for k, v in leaves.most_common(15): print(f"  {v:3d}  {k}")
print("median stack depth:", sorted(p["depth"] for p in per_sample if p)[len(per_sample)//2])
json.dump({"bucket_counts": bucket_counts, "inclusive": inclusive, "leaves": leaves.most_common(40), "per_sample": per_sample}, open(f"{D}/stack_agg.json", "w"), indent=1, default=str)
