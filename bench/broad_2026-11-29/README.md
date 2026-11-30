# Broad measurements, 2026-11-28 to 2026-11-29

Raw output and the scripts that produced it, for the measurements that replaced the
six-query benchmark as the yardstick and led to the changes in docs/40, "Coverage
widened, and freshness under writes". Nothing here is typed by hand except this file.

One shared 4-core, 15 GB container, PostgreSQL 17.12, pg_duckdb 1.2.2 (DuckDB 2.0.1) with
both carried patches. Paths inside the scripts and logs are the scratch paths of the run
(`/var/lib/postgresql/<name>`, and a session scratch directory under `/tmp`); to re-run,
edit them. The clusters no longer exist. Files over 600 KB (per-transaction pgbench logs,
the corpus's per-statement `results.jsonl`, heap profiles) were left out. Mason is
`@mason-data/cli` 0.23.4; its query passwords were removed.

Everything is a single run, or best and median of a few warm runs where a table says so.
From `crm/` onward, other work shared the machine: read ratios, not absolute times.

| directory | what it is | start with |
|---|---|---|
| `p1/` | Where the 4 to 8 ms a routed statement costs over DuckDB in-process goes: baselines, the planner part, 60 stack samples, catalog counts. 10M orders. | `raw_*.json`, `agg.py` |
| `p2/` | The revenue-by-month join, operator by operator, threads, uuid against companion keys, file layout. | `step3_profile.json` |
| `p3/` | `date_trunc` on 10M rows against a two-stage 15-minute bucket (not implemented in the router). | `cheap_t4-1.json` |
| `p4/` | Routed against in-process DuckDB with the SQL shape varied: the shape is not the gap. | `pg_results.json` |
| `p5/` | Mason head to head on the six queries plus the month-only join, two passes in opposite order, ten cold clients, Mason's plans. | `pass_fwd.json`, `pass_rev.json`, `mason_extra.log` |
| `c2/` | The 1,241-statement corpus on heap, routed, forced mirror and Mason, with answers compared. | `analysis.txt` |
| `tpch/` | TPC-H at scale factor 1 on heap, routed and Mason; `ceiling/` is DuckDB reading the mirror's files directly. | `analysis.txt`, `ceiling/summary.txt` |
| `crm/` | A CRM-shaped primary (4.7M rows, eight tables): schema, load, the pgbench mix, eight dashboards; `load/` is the write side with and without the sidecar, `read/` the dashboards under 2,000 transactions a second. Old build. | `load/*_lat.json`, `read/B_summary.json` |
| `crm_final/` | The same dashboard-under-load run on the merged build. | `bc/summary.json` |

## What they said

**The six queries against Mason, 10M orders** (median ms, both passes): `count(*)` 6.3 to
7.5 against 4.8 to 5.3; `GROUP BY status` 33 to 40 against 24 to 26; `sum(amount)` 26 to 28
against 7.6 to 7.7; one month 19 to 23 against 6.4 to 6.5; the join by month 470 to 500
against 208; the join by month and signup year 905 to 949 against 238 to 240; a primary-key
lookup 0.1 (the router leaves it on the heap) against 17.5 to 18. Ten cold clients on
`GROUP BY status`: 1,713 ms against 191. Mason's plan for the join groups on a stored
15-minute bucket; `p3/` measures the same idea at 75 ms against 339 ms in-process.

**The corpus.** Of 1,211 statements the heap answers: routed 1,211 the same; Mason 1,164 the
same, 11 with different rows, 16 with different column types, 20 errors. On the 1M-row table
Mason's median was 14.4 ms against 21.5 routed; on everything else 14.3 ms against 0.48,
because the router leaves small statements on the heap.

**TPC-H.** The router sent 1 of 22 queries to the mirror; 19 were refused for a construct
not on the allowlist, and two do not finish on the heap in 300 s. Mason answered 22, all 20
comparable ones equal to the heap, in 1.55 s against the heap's 11.5 s. DuckDB on the
mirror's files returned wrong answers for 11 of 20, every one from `char(n)` values stored
padded; on the 9 it got right it took 703 ms against Mason's 726. So the refusal was right,
and the gap was coverage, not speed.

**CRM.** With the sidecar attached the primary did 11% fewer transactions a second and
p50 to p99 latency rose 13 to 16% (everything on one machine). No transaction failed and
every table matched the heap. But with the old build no dashboard read was answered by the
mirror under load, at any `max_lag`: 8 of 9 statements were refused for a construct, and the
ninth joined a table nobody writes to, reported gigabytes behind.

**After the changes** (`crm_final/`, and the integration run recorded in docs/40): 7 of 9
dashboards can route; under the same load with `max_lag = '16MB'` 53% of reads were answered
by the mirror and with `'256MB'` 78%; the sidecar's reported lag peaked at 19 s where it had
said 716 s; `/readyz` failed in 0 of 143 samples where it had failed in 137. TPC-H: 10 of 22
route under `C` collation, 5 under ICU, every answer equal to the heap's.

## Corrections to things said along the way

- "Numeric arithmetic is 11 times slower than Mason" (`c2/analysis.txt`, where we lose) was
  wrong. `sum(amount*2)` was not routed: the 130 ms was the heap. Routed, such statements
  take about 17 ms against the heap's 73 on 1M rows.
- The 1.6 to 1.9 GB of sidecar memory in `crm/` was a sidecar sized for the 14 GB the
  machine has. With the plugin's limit the peak is 649 MB.
- The earlier comparison of the join with Mason (457 ms against 238) set two different
  queries side by side; `p5/` times both forms on both engines.
