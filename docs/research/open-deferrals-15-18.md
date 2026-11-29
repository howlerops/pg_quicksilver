# Research 15-18: pg_quicksilver open deferrals

Branch `claude/busy-wozniak-0k5d5n`, head `f4e5af5`. Read-only: no repository file changed, no PostgreSQL started, nothing built. Computation was limited to read-only Python over `ext/pg_quicksilver/validate/results/tz_check.tsv` and Python `zoneinfo`. Labels: **[code]** read here, `file:line`. **[doc]** a claim in this repo's docs, not re-measured. **[meas]** a measurement the repo records, not re-run. **[ext]** external, URL given. **[inf]** my inference.

> **Later note.** This report was written against an earlier head of the branch, read-only, and has not
> been re-checked since. One of its premises is out of date: the registry fight behind METRICS finding 7
> (item 3 below, Q16) is fixed, so that wrong answer is no longer an open correctness bug with a known
> cause; what remains is that two sidecars with different table lists have not been run again live. The
> keyword-quoting patch it recommends reporting upstream is now carried in `bench/patches/`. Treat the
> rest as proposals, not as measured results.

---

## Summary

1. **Q15 (ordinary roles).** Keep the patch for now. Every patch-free route found either gives a role the whole local file system or moves the lake off local disk. Run two tracks in parallel: an upstream feature request (pg_duckdb, then DuckDB), and a prototype of a read-only, prefix-scoped object-storage lake. Reject "mirror role holds both server-file roles"; the code refuses it on purpose.
2. **Q17 (time zones).** Extend `tz_check.py` to record the last disagreeing year per zone, then admit a statement only if its minimum timestamp (from Parquet statistics) is after that year. Upper bound about 117 of the 257 denials, plus up to 59 more if their disagreements end by 2025. Populous zones that look recoverable: Shanghai, Kolkata, Dhaka, Karachi, Lagos, Jakarta, Manila, Seoul, Lima, Kuala Lumpur, Taipei, Singapore, Johannesburg. Zones whose rules run to 2099 (Cairo, Rome, Santiago) need a rule-aware proof.
3. **Q16 (join domains).** Fix the open correctness observation first (METRICS finding 7). Replace the mid-statement error with a heap fallback while no row has been sent. Then run a quiet benchmark matrix. Int and bigint keys get no rewrite today, so they gain nothing.
4. **Q18 (deferrals).** NOT NULL machinery exists but nothing calls it; handle `NotNullViolation` before wiring. The whole-table rewrite (65.8 s at 10M) is operational. The Parquet gap is mostly the churned delete path, not the file format; isolate it first.
5. **Upstream reports (Q15d).** File the keyword-quoting issue with pg_duckdb now. Reproduce the memory growth without pg_duckdb before choosing the repository. Ranked list at the end.

---

## Q15. The carried pg_duckdb patch

### 15(a) What the patch changes

`bench/patches/pg_duckdb-1.2.2-allowed-directories.patch`, a diff against pg_duckdb tag v1.2.2. Five files [code]:
- `include/pgduckdb/pgduckdb_duckdb.hpp` (patch l.1): flag `filesystem_confined`.
- `src/pgduckdb_duckdb.cpp` (l.26): registers the confined file system before the CA-bundle file system (l.42); resets it on teardown (l.51). `UseAllowedDirectories()` (l.64) is true when the role lacks both server-file roles and `duckdb.allowed_directories` is set. `DisabledFileSystems()` (l.68-72) then keeps the stock list instead of adding `LocalFileSystem`. `ConfineToAllowedDirectories()` (l.89) runs `SET enable_external_access=false`, `SET lock_configuration=true`, `DenyLocalFileWrites()`. `RefreshConnectionState()` (l.96) returns early once confined and confines last (l.111-113).
- `src/pgduckdb_guc.cpp` (l.118): read-only GUC `duckdb.confined_file_access`, always `on` (l.126, 134-136). The TimeZone hook (around l.163) adds `TimeZone` to `allowed_configs` for its own `SET` only, via an RAII guard.
- `include/pgduckdb/pgduckdb_confined_fs.hpp` (l.169) and `src/pgduckdb_confined_fs.cpp` (l.201): a `LocalFileSystem` subclass with the same name (so `disabled_filesystems` still matches). Once a process-wide atomic is set, it refuses open-for-write, memory-map-for-write, create, remove, move. Reads are untouched. Behaviour [doc, `bench/patches/README.md`]: reads are confined by DuckDB's own `allowed_directories` (enforced only while external access is off, which the patch sets, then locks). Writes are refused by the subclass because DuckDB's allowlist does not separate reads from writes. The confinement is per backend and fails closed; a confined backend stops refreshing its DuckDB configuration; spill files cannot be written. Verification [meas]: on the patched build an unprivileged role reads 196,000 rows and each listed escape is refused. On stock 1.2.2 every local read fails with `LocalFileSystem has been disabled by configuration`.

### 15(b) Upstreamable as-is? Minimal feature?

**Upstream state** [ext]. The pg_duckdb releases page (https://github.com/duckdb/pg_duckdb/releases) lists v1.2.2 as newest at fetch time. v1.0.0's note: "By default `duckdb.disabled_filesystems` is now empty. The release also appends `LocalFileSystem` for users without the `pg_read_server_files` or `pg_write_server_files` privileges, to keep the default install secure." The settings reference (https://raw.githubusercontent.com/duckdb/pg_duckdb/v1.2.2/docs/settings.md) states that for non-superusers without both roles "the `LocalFileSystem` is always disabled", and describes `allowed_directories` as "always allowed for file access", without mentioning non-superusers. No pg_duckdb issue asking for this was found. The README sends feature requests to Discussions. **DuckDB settings** [ext: https://duckdb.org/docs/2.0/operations_manual/securing_duckdb/overview.html]: `allowed_directories` / `allowed_paths` are "fine-grained access control"; allow-listed paths "can be written to as well as read from", so DuckDB has no read-only allowlist. `enable_external_access=false` stops file `COPY` and file `ATTACH`. `lock_configuration=true` blocks later `SET`s. Order matters and is one-way: after external access is off, the allowlists cannot change; after `LocalFileSystem` is disabled, no extension can load. **What maintainers would object to** [inf]:
1. Relaxing the v1.0.0 security default. It must be a new explicit opt-in.
2. The write refusal: a `LocalFileSystem` subclass duplicating DuckDB internals. They would want the write restriction in DuckDB core.
3. The process-global atomic (safe only because each backend has one instance).
4. The TimeZone exemption: a named hole in a locked configuration. Setting the zone before the lock is cleaner.
5. Spill: denying writes denies temporary files too.
6. The marker GUC: they would want a capability, not a feature flag.
7. No upstream tests. **Minimal upstream feature that lets this repo drop the patch** [inf]:
- pg_duckdb: for a role without both server-file roles, keep `LocalFileSystem` when `allowed_directories` is set, and do the `enable_external_access=false` plus `lock_configuration` as the last refresh step (the patch's `DisabledFileSystems()` and `ConfineToAllowedDirectories()`). Do the zone `SET` before the lock.
- DuckDB: a read-only allowlist (`allowed_directories` refusing writes, or a separate option). This removes the subclass. pg_duckdb cannot drop the subclass without it, so file this first, with pg_duckdb as the consumer.

### 15(c) Patch-free routes?

**Why the patch is needed, in code.** The extension already runs the mirror side as the mirror role: `qs_elev_begin()` (`ext/pg_quicksilver/pg_quicksilver.c:1857`) switches identity to `quicksilver_mirror_reader` with `SECURITY_RESTRICTED_OPERATION`; `qs_duck_raw()` (l.1939) runs `duckdb.raw_query` under it. Stock pg_duckdb chooses the local file system from the current user at refresh: `DisabledFileSystems()` tests `AllowRawFileAccess()`, which needs both server-file roles. The mirror role has neither, and `qs_mirror_role_ok()` (l.1746) requires that. So the identity is right and the file-system setting is wrong. The patch changes only that decision; the allowlist walk and the pre-switch privilege checks are unchanged.

| route | patch-free | gives | security trade-off | cost |
|---|---|---|---|---|
| A. Mirror role also holds both server-file roles; operator sets `allowed_directories` and `enable_external_access=off` | yes (stock) | DuckDB keeps local FS, read-limited by allowlist | No lock. A `SET` of external access or the allowlist through `duckdb.raw_query` (the mirror role is a `postgres_role` member) could widen access. It can also `COPY TO` into the lake directory. Whether stock accepts such a `SET` here is untested [inf]. The repo rejects this on purpose (`docs/40`, "Ordinary roles"). | low code, high risk |
| B. `SECURITY DEFINER` wrapper, owner with both roles, fixed SQL body | yes | fixed mirror query for ordinary roles | the owner's identity becomes the file system for the backend's life; any caller influence on SQL text becomes file read as owner; `search_path` must be pinned [inf] | medium; body generated from the allowlist walk |
| C. Application role joins `duckdb.postgres_role` | yes | DuckDB for app role | re-opens the bypass; `docs/40` measured a member reading a mirror file with no SELECT privilege | rejected |
| D. Lake on object storage, read-only credential scoped to the lake prefix, via pg_duckdb secrets | yes for reads [inf] | ordinary-role reads without `LocalFileSystem` | stock disables only `LocalFileSystem` (settings.md); httpfs is not that. The credential is readable by every `postgres_role` member, a narrower version of C. DuckDB allows remote prefixes in the allowlist [ext]. Sidecar writes move to object storage. Untested. | high (architecture), but keeps reads inside DuckDB's controls |
| E. Reader outside the backend (sidecar read service, separate DuckDB) | yes | reads outside pg_duckdb rules | privileges must be reproduced in the router | high |
| F. Keep the patch | no | today | maintain a 1.2.2 patch | low now, rising |

**Recommendation.** Keep F until D or E is proven or rejected. Do not do A. B only with a generated, reviewed body. **First three steps:**
1. Prototype D: a read-only S3-compatible lake, a secret scoped to its prefix, and check whether an ordinary role can `read_parquet` on stock 1.2.2 with no patch. Measure latency. List which roles can read the secret.
2. File upstream: pg_duckdb first (read confinement under `allowed_directories` for non-server-file roles, with the two patch hunks as the proposal); DuckDB second (a read-only allowlist).
3. With the security owner, decide whether route B is acceptable for the mirror path. If so, generate the body from the allowlist and test that callers cannot change its text.

### 15(d) Memory leak and keyword quoting

**DuckLake read-path memory** [doc+meas, `docs/16-deploying.md` l.849, "Memory in each routed backend"]: unrouted DuckLake reads of one text grew 16.6 to 52.0 MB over 20,000 statements (about 1.8 KB per statement); growth is glibc heap, mostly DuckDB `BlockHandle` registrations and eviction-queue entries; it is not bounded by `duckdb.memory_limit`; `CALL duckdb.recycle_ddb()` reclaims most of it, but only as a top-level `CALL`. **Owner.** The repo's experiment cannot separate layers: "a pg_duckdb-only cluster" still runs pg_duckdb's per-backend instance. Candidates: `duckdb/duckdb` (buffer manager), if plain DuckDB 2.0.1 leaks; `duckdb/ducklake` (read path and caches), if it needs an attach and reads but not pg_duckdb; `duckdb/pg_duckdb` (backend instance lifetime, `recycle_ddb`), if it only appears in a long-lived backend. Not to be confused with pg_duckdb PR #784 (JSON/LIST scan leak, https://github.com/duckdb/pg_duckdb/pull/784) or duckdb-postgres #361 (https://github.com/duckdb/duckdb-postgres/issues/361); neither matches [ext]. **Good report** [inf]: versions (PostgreSQL 17.12; pg_duckdb v1.2.2 at `4e921ff`, DuckDB submodule `8d78114`, DuckDB 2.0.1; DuckLake catalog type, here `ducklake:sqlite:`); a standalone loop without pg_duckdb (20,000 reads of one constant, RSS every 1,000), then the same under pg_duckdb; the RSS series with and without `memory_limit`; a malloc-tracer summary of live `BlockHandle`s; the `recycle_ddb` workaround and why it is insufficient. **Keyword quoting** [code+doc, `docs/40`, "Keyword names", l.1708]. pg_duckdb writes DuckDB SQL and passes names through PostgreSQL's `quote_identifier`. DuckDB reserves words PostgreSQL does not (AT, PIVOT, QUALIFY, ASOF, ANTI, SEMI, POSITIONAL, LAMBDA, DESCRIBE, SUMMARIZE, SHOW, and others). Measured: 105 of DuckDB 2.0.1's 502 keywords fail in at least one of three shapes. The extension refuses such tables (`sql/keywords.sql`).
- Owner: `duckdb/pg_duckdb`, deparser. The doc's fix: quote every identifier it writes.
- Report: a minimal `SELECT at, pivot FROM (...)` through the deparser; the 105-word list; the expected output; suggest a check against `duckdb_keywords()` [inf]. No existing issue found.

---

## Q16. Join domains

### 16(a) Current state

Off by default: `QS_JOIN_DOMAINS` (`go/cmd/qs-mirror/joindomains.go:3-7`); cap `QS_JOIN_DOMAIN_MAX_KEYS`, default 5,000,000 (`joindomains.go:7, 22`).
- Each member uuid column gets a hidden companion `__qs_d_<col>`, an int64 dense id (`go/internal/mirror/joindomain.go:1-20`). Non-uuid members are refused at attach (`joindomain.go`, about l.190).
- Dictionary `joindict.go`: `Assign()` (l.124) appends to a log and keeps all keys in a Go map. At the cap it calls `disableLocked()` (l.136, 173); the disable is durable.
- Writer: `fillCompanions()` (`joindomain.go:279`). A non-NULL member with a disabled domain returns `errCompanionDropped` (l.295, 303), and the file is written **without** the companion column (l.226-233). Completeness is derived from files (`domainCompleteIn`, l.412). The docs call the cap's effect "NULL companions" (`docs/40`, "Join keys"); at the file level it is a missing column, which reads as NULL.
- Backfill: `BackfillDue()` (`joinbackfill.go:41`) forces a base rewrite (compaction reason `join-domain`) when a file lacks its companion. Measured 5.4 to 6.6 s at 1M orders, including a kill -9 recovery [meas, METRICS l.196-230].
- Extension: only `=` on two uuid columns of two mirrored relations at one level, both in one domain, both complete on this node (`pg_quicksilver.c:6205-6212`, `5895-5915`; `docs/40` l.1538).
- Mid-statement flip: `qs_join_recheck()` (`pg_quicksilver.c:3891`) raises SQLSTATE 40001, "a join domain column changed while this statement ran", hint "The statement can be run again" (l.3906). It runs before each row and at the end. **Measured** [meas, METRICS l.241-262, 10M orders, 1M customers, median of 5 warm runs]:

| query | TZ | routed, domains off | routed, domains on | heap off / on |
|---|---|---|---|---|
| revenue by month, join | UTC | 1,271 ms | 457 ms (2.8x) | 5,478 / 5,829 ms |
| revenue by month, join | New York | 974 ms | 1,666 ms | 5,906 / 5,641 ms |
| sum(amount) | UTC | 25 ms | 31 ms | 456 / 527 ms |
| count(*) | UTC | 9 ms | 5 ms | 260 / 238 ms |

The New York slowdown coincides with heap numbers moving up to 40%, which points at host load. Not established. The 1M runs are within noise (METRICS §0.2 and the join-domain section, l.196-230). **Open correctness issue** [meas, METRICS l.386, 512-516, 556]. Finding 7: with two sidecars that have different table lists on one primary, a routed join returned `('0', 'None')` where the heap returned `('232112', '928463')`. Recorded as unexplained and open. The same join was EQUAL with one sidecar on a fresh mirror.

### 16(b) Caveats: fundamental or fixable

| caveat | class | note |
|---|---|---|
| Mid-statement flip raises an error | fixable | Rows already sent cannot be recalled. Before the first row, a heap fallback is safe. `docs/40` says results are streamed once `work_mem` fills [doc], so the window before is where the fallback applies [inf]. Steady-state flips are rare (backfill finish, cap trip, restart). The 1,240 errors in 17,284 answers came from a test that flipped 793 times [meas]. |
| Cap disables the domain permanently | cap value fixable; the dictionary is needed | A hash companion is not exact: with n keys in 2^64 the collision chance is about n^2/2^65, so equality would need verifying [inf]. The bijection is what the correctness argument uses. |
| Dictionary memory | fixable | Peak RSS 441 MB with domains vs 312 MB without at 10M / 1M customers [meas, METRICS l.231-233]: about 130 MB for about 1M keys. Linear extrapolation to 5M keys gives roughly 600 MB [inf], against a default sidecar memory of 1Gi. Keep the map off-heap or on disk. |
| Backfill memory | fixable | Peak RSS 305-330 MB during backfill vs 248-249 MB without [meas, METRICS l.219-224]. It is the clustered rewrite's cost. |
| Two sidecars, different table lists | fundamental unless the id space is shared | Each sidecar has its own `mirrorPath/_domains` (`cmd/qs-mirror/joindomains.go:48`), so two dictionaries assign different ids to one uuid. A join across them compares different id spaces [code+inf]. Finding 7 is this configuration. Refuse cross-sidecar domain joins, or share one dictionary. |
| Only uuid keys | fixable | Extension to int/bigint has no benefit (16(d)). Composite and NULL-heavy keys are not covered by any test I found. |
| Restart and completeness | handled | Completeness is derived from files; a crash leaves the table due again (`TestBackfillDueUntilEveryFileHasItsCompanion`). Reports are per node in shared memory, not persisted (`docs/40`): after a restart routing falls back to heap until reported. Safe. |

### 16(c) What it takes to default on

**Blocking:**
1. Explain or remove finding 7 on a fresh two-sidecar cluster.
2. Refuse, at configuration, a domain whose members are served by more than one sidecar, or share the dictionary. Test: a cross-sidecar join falls back to the heap.
3. Surface cap trips in `/readyz` and `mirror_status()`; today the extension only sees "incomplete". **Should fix:** heap fallback instead of the error before the first row; dictionary memory sized by the cap, not by key count; correct "NULL companions" in `docs/40`. **Missing tests and benchmarks:**
- Quiet-host matrix: sizes 1M, 10M (50M if the disk allows); keys uuid and bigint as control; UTC and New York; five warm runs, interleaved with the heap, load recorded before and after. The repo's runs were on a host with load 2 to 15 [meas, 0.2].
- Correctness: two-sidecar case; cap trip mid-write; NULL members; a key's last row deleted; a flip storm with the fallback in place. Existing: restart mid-backfill, `validate/real/joinnodes.py`.
- Memory at 1M and at the cap, with and without domains.
- Equality: `validate/corpus_join.sql` (75 statements, 60 routed, identical [doc]). Add composite and NULL-heavy joins.

### 16(d) Is the win uuid-specific?

**Verified:** only uuid equality is rewritten (`pg_quicksilver.c:6205-6212`; `docs/40`, "default uuid equality"). int and bigint keys get no rewrite, so the 2.8x does not apply to them. **Inference:** a hash join on a 16-byte uuid costs more than on an 8-byte integer, so a dense int64 companion helps uuid keys. For bigint keys the comparison is already integer; the companion would add a column and a dictionary without a clear gain, and might lose. Not measured. The control: the same 10M shape with a bigint customer key, routed with and without a rewrite (the rewrite would need extending first).

---

## Q17. Time zones for date_trunc

### 17(a) Current state

- `date_trunc(text, timestamptz)` is an allowlisted, stable, zone-dependent function (`ext/pg_quicksilver/pg_quicksilver--0.1.sql:355-360`). The unit must be a string constant in the proven set (`qs_unit_proven`, `pg_quicksilver.c:2901`). The session zone must be admitted (`qs_zone_ok`, l.2924), and DuckDB's zone must match at run time (`docs/40`, "Time zones in date_trunc", l.1479).
- 240 admitted zones appear as `('timezone', ...)` rows; the set equals the TSV's admitted set [verified]. 40 admit `hour` (`'{hour}'`).
- Generator `validate/tz_check.py`: each zone's transitions 1900-2100 to the minute, 15-minute steps around each, 2,000 seeded instants; compares PostgreSQL and DuckDB `date_trunc` and wall clock [code].
- Results [meas]: 499 zones; 240 admitted; 259 denied = 2 refused by one side (`localtime`, `posixrules`) + 257 differ.

### 17(b) The 257 denials by cause

Parsed from `tz_check.tsv` (`wall_diffs`, `diffs`, `decreases`, `transitions`). Transition years come from Python `zoneinfo`, which is not the same data as PostgreSQL's or ICU's, so year buckets are indicative. **A. Wall-clock drift against ICU: 128 zones** (`wall_diffs > 0`; no truncation rule can fix a disagreement about local time). `docs/40` says 130; the TSV gives 128 among the 257. Recorded as found.

| last offset change (zoneinfo) | zones | examples |
|---|---|---|
| none | 8 | Africa/Kinshasa (2,236 instants), Africa/Lome, Africa/Bujumbura, EST, HST, MST, Indian/Cocos, Indian/Christmas |
| up to 1970 | 79 | Africa/Accra (12,740), Africa/Dar_es_Salaam (7,748), Africa/Addis_Ababa (5,772) |
| 1971-1990 | 5 | Asia/Kuala_Lumpur (221; last change 1981), Asia/Bahrain, Pacific/Saipan |
| 1991-2025 | 15 | America/Sao_Paulo (65; last change 2019), America/Manaus, America/Belem |
| rules run past 2025 | 21 | Europe/Amsterdam (17,134), Copenhagen, Oslo, Stockholm, Luxembourg, Monaco, Zagreb, CET, EET, MET, America/Havana, America/Nassau |

Hypothesis [inf]: tzdata 2022b moved Europe/Amsterdam, Copenhagen, Luxembourg, Monaco, Oslo, Stockholm and Asia/Kuala_Lumpur to `backzone`, where pre-1970 history depends on which data a build includes [ext: https://raw.githubusercontent.com/eggert/tz/main/NEWS, 2022b]. A PostgreSQL build and ICU can differ there. This fits the buckets (Europe drift with rules to 2099; Kuala Lumpur drift ending 1981) but is not measured. **B. Quarter or decade only; wall clock agrees: 129 zones.** Signatures: quarter only 85, decade only 31, quarter and decade 13. By last offset change: up to 1970: 18; 1971-1990: 15; 1991-2025: 59; rules past 2025: 37. Heuristic [inf]: 103 of the 129 have an offset change at local midnight (76 of 85 quarter-only, 15 of 31 decade-only, 12 of 13 both). A quarter or decade starts at local midnight; if that wall time is skipped or repeated, the two sides may pick different offsets. The other 26 are not explained by this; Rome (quarter only, rules to 2099) needs a per-instant dump. Santiago's denial has a change in 2099, so it is not purely historical. **C. A side refuses the zone: 2.** `localtime`, `posixrules`; "Unknown TimeZone" from pg_duckdb's hook. Not real zones. **Not part of the 257: `hour`.** 200 admitted zones do not admit `hour` (repeated-hour zones). They are routed for every proven unit, so this is not a denial category.

### 17(c) Rules that would recover zones

The TSV records disagreeing **counts** per unit, not years, so no per-year rule can be tested from it yet.

| idea | needs | recovers (estimate) | risk |
|---|---|---|---|
| **Cutoff year per zone.** Admit a statement only if its minimum timestamp (Parquet per-file statistics) is after the zone's last disagreeing year | `tz_check.py` records that year | up to 117 zones whose last change is by 1990 (B: 33; A: 84), if disagreements are historical; up to 59 more (1991-2025, B) | low, if the proof is per year |
| **Rule-aware proof** for zones whose rules continue | a second validator over the rule set | up to 37 (B) plus about 21 (A) zones with rules past 2025 | medium; midnight edge cases |
| **Truncation from offsets we supply** (DuckDB given the zone's offset table) | a generated offset table | everything that is purely an offset question (B); not A | medium-high; semantics change |
| **Pin one tzdata** in both PostgreSQL and DuckDB | deployment | A, if backzone choice is the cause [inf] | operational, cluster-wide |

**Populous zones** (metro populations from general knowledge, approximate):

| zone (metros) | status | cause, last change | cutoff? |
|---|---|---|---|
| Asia/Shanghai (Shanghai, Beijing, Guangzhou, Tianjin) | denied | B quarter, 1991 | likely |
| Asia/Kolkata (Delhi, Mumbai, Kolkata) | denied | B quarter+decade, 1945 | likely |
| Asia/Dhaka, Asia/Karachi (Dhaka, Karachi, Lahore) | denied | B, 2009 | likely if pre-2010 |
| Africa/Lagos, Asia/Jakarta, Asia/Manila, Asia/Seoul | denied | B, 1919 / 1963 / 1990 / 1988 | likely |
| Asia/Kuala_Lumpur (Kuala Lumpur) | denied | A drift, 1981 | likely [inf] |
| Asia/Singapore, Asia/Taipei, Africa/Johannesburg, Asia/Yangon, America/Lima | denied | B, 1944 to 1994 | likely |
| Asia/Baghdad, Europe/Istanbul | denied | B, 2007 / 2016 | maybe |
| America/Sao_Paulo (São Paulo) | denied | A drift, 2019 | needs per-year data |
| Africa/Kinshasa (Kinshasa) | denied | A drift, no change by zoneinfo | needs per-year data |
| Africa/Cairo, Europe/Rome, America/Santiago | denied | B, rules to 2099 | no: rule-aware proof |
| Asia/Tokyo, Asia/Tehran, Asia/Bangkok, Asia/Hong_Kong, Asia/Ho_Chi_Minh, Asia/Dubai, Europe/Moscow, America/Mexico_City, America/New_York, America/Chicago, Europe/London, Europe/Paris | admitted | — | — |

Roughly 13 of about 20 denied large metros look recoverable by cutoff if the years match the transition years. Buenos Aires (America/Argentina/Buenos_Aires, quarter only) is denied too; its year was not checked.


**Recommendation:** extend `tz_check.py` to record the years of each disagreement, regenerate the table, re-prove, then gate routing on the Parquet minimum timestamp against each zone's cutoff.

### 17(d) Other zone-dependent functions

The allowlist SQL has no `cast` rows and no `extract`, `date_part`, `to_char`, `timezone()` or `AT TIME ZONE` entries [code]. So none is routed; `docs/40` lists "every function call" as unrouted.

| function | zone-dependent | proof needed | analytic weight |
|---|---|---|---|
| `extract` / `date_part` on timestamptz | yes | the date_trunc model per field; `hour` is the hard unit | high: year, month, hour, weekday keys |
| `timestamptz::date` (and `::timestamp`) | yes | its own validator at midnight edges | high: the common day key |
| `AT TIME ZONE` | yes, both directions | reverse direction needs the repeated/missing-time rule (the `hour` problem) | medium |
| `to_char` with zone specifiers | yes | abbreviation agreement between tzdata and ICU | low-medium; presentation |

Most matters: `extract` and the `::date` cast. Both depend on the zone as date_trunc does, so the same zone table and cutoff rule can serve them; each still needs its own proof.

---

## Q18. Older deferrals

### 18(a) NOT NULL

**The crash-loop note was not found.** I searched `docs/`, `METRICS.md`, `HANDOFF.md`, code comments and commit messages. The nearest material is `go/internal/mirror/nullability.go:14-25` and `:74-84`: a NULL in a column declared NOT NULL fails the batch with `NotNullViolation`; the table is deliberately not halted; the claim must hold "at the point of the stream the mirror is at". Commit `f14e65a` adds column-partial tests. The hazard below is a design hazard, not a reproduced fact. **Current state [code].** `SetNotNull` (`nullability.go:87`) and `required()` (l.111) make a column REQUIRED only when declared NOT NULL; the writer uses it (`mirror.go:809-813`). Nothing in `go/cmd/qs-mirror` or `go/internal/plugin` calls `SetNotNull`, so production files are all OPTIONAL. The sidecar has no `NotNullViolation` handler; wiring the claim without one would retry a failing batch, which is the crash-loop shape. **What is lost** [doc+meas]: Parquet REQUIRED skips the definition-level decode. `nullability.go:3-8`: `count(*) GROUP BY status` cost 47 ms CPU with OPTIONAL and 33 ms with REQUIRED on 10M rows (about 30%). Optimiser facts from DuckLake's nullability are not measured here [inf]. **Safe design** [inf]: (1) derive the claim from the DDL events already received (`SET`/`DROP NOT NULL`), applied at that stream position, never from the current catalog, and record it with the LSN; (2) on `NotNullViolation`, call `SetNotNull()` with no arguments, reapply the batch once, and count it, so a crash loop becomes one extra file; (3) keep the existing rule that each file records the nullability it was written with.

### 18(b) Idle rewrite

**Measured** [meas, `bench/final_validation/out/sidecar_bench_mirror.log` l.26-28, 77-78; `METRICS.md` l.417]: clustered rewrite of 10M base + 700k delta: `compacted` in 65.8 s (scan 1.9 s, spill 6.1 s, load 2.5 s, clustered write 63.6 s). Unclustered rewrite of 10.155M rows: 44.2 s. The brief's "84 s" was not found. **Structure** [code]: the base is one file in heap order, then clustered (`go/internal/mirror/compact_cluster.go` header, l.1-25). The manifest holds `BaseFiles` as a list, so several base files are representable. Deletes are deletion vectors (`dv.go`), so a rewrite is not needed for deletes alone. One rewrite at a time (`QS_MAX_CONCURRENT_REWRITES`, `docs/16`); idle threshold `QS_COMPACT_IDLE_SECONDS` default 30 (`mirror.go:2229`).

| option | cost | risk |
|---|---|---|
| 1. Range-partition the base on the clustering column into N files; route delta rows to the files whose range they fall in; rewrite only files with a hit or a high dead fraction. Gate on the existing overlap metric (`ReclusterOverlap`, `compact_cluster.go:1371`) | medium | clustering quality across files |
| 2. Schedule rewrites rather than trigger on idle | low | does not shrink the work |
| 3. Shorten the spill and load phases (6.1 s + 2.5 s of 63.6 s) | low | small win |
| 4. Raise the idle threshold and document | very low | does not fix scaling |

**Recommendation:** option 1, using the clustering column as the partition key. (1) Store per-file min and max on it in the manifest; (2) route each delta row to the file(s) in range; (3) rewrite those files only, above an overlap or dead-fraction threshold. Keep the whole-table path for tables without a clustering column.

### 18(c) Parquet vs DuckDB-native

**Measured gap** [meas, `bench/engine_compare/four_engines/results/*.json`, best of runs, ms; `qs` is the mirror read via DuckDB directly, `native` a plain DuckDB file; 3 cores]:

| query | A warm native / qs | B warm native / qs |
|---|---|---|
| sum(amount) | 2.3 / 36.6 (16x) | 5.4 / 127.4 (24x) |
| count(*) | 0.4 / 3.0 (7.5x) | 1.5 / 331.8 (221x) |
| count by status | 10.8 / 19.2 (1.8x) | 16.4 / 112.2 (7x) |
| month filter + agg | 1.3 / 10.1 (8x) | 1.5 / 47.5 (32x) |
| revenue by month join | 865 / 1,376 (1.6x) | 883 / 1,519 (1.7x) |

Cold, `sum(amount)`: A 31 vs 48 ms; B 41 vs 158 ms. Point lookup: mirror 238 ms warm vs native 11 ms. **Cause** [inf]. Most of the gap is state B (the churned state), mainly the delete representation, not the file format. `count(*)` rises from 3 to 332 ms on the mirror between A and B and stays about 1.5 ms on native. `bench/engine_compare/delete_layouts/raw/summary.txt` shows the same: at one thread, `2_compacted` reads `count(*)` in 5 ms, `5_part16` in 1,265 ms, `6_live_mask_positional` in 1,034 ms. The state-A gap is the Parquet-specific part. Candidates:
- Row groups: `QS_ROW_GROUP` = 65,536 (`go/internal/mirror/read.go:406`); DuckDB defaults to 122,880 for Parquet and native [ext: https://duckdb.org/docs/1.4/data/parquet/tips.html]. The file-formats guide says aggregate time is flat above about 100,000 rows [ext: https://duckdb.org/docs/guides/performance/file_formats]. Effect unknown.
- Encodings: numerics already use DELTA_BINARY_PACKED with a measured crossover (`encoding.go`); text and uuid use dictionary plus zstd level 1 (`stream.go:231`). A native file has its own compression and no page layer.
- The generated view's casts (`r['col']::type`, `docs/11` l.382). Pushdown unmeasured. **Data inlining** [ext: https://www.ducklake.select/docs/stable/duckdb/advanced_features/data_inlining; https://duckdb.org/2026/04/02/data-inlining-in-ducklake]: inlining stores small changes in the metadata catalog (default 10 rows) and flushes to Parquet later. It targets small files and small deletes, not large reads. The mirror does not use it: the publisher writes Parquet and registers files in a SQLite catalog (`go/internal/ducklake/publisher.go:7`, `catalog.go:686`), and nothing sets `DATA_INLINING_ROW_LIMIT` [code]. It would need DuckDB to write the lake or the publisher to write DuckLake's inlined-table schema. It does not address the sum gap. **Native lake format** would close the Parquet part but breaks immutable manifest files, deletion vectors (`dv.go`), and external Parquet readers [inf]. Not a first step. **Encodings that keep the properties** [inf]: 122,880-row groups; for text and uuid, check whether plain-dictionary-only or DELTA_BYTE_ARRAY is faster for group-by columns, as was done for numerics; keep deletion vectors separate. **First three steps:**
1. Reproduce in DuckDB alone, no PostgreSQL: the same 10M rows as (i) the mirror's Parquet at 65,536 and 122,880 rows, (ii) a native `.duckdb`, (iii) the mirror's view. Time sum, count(*) and group-by, warm and cold.
2. Repeat state B with deletes compacted. If mirror `count(*)` matches native, the delete path is the gap for that query.
3. Only then change row-group size or text encoding, behind `QS_ROW_GROUP`, re-using the crossover measurement method.

---

## Ranked list

Ranked by effect on a real analytics drop-in, then effort and risk.

| rank | item | impact | effort | risk | why here |
|---|---|---|---|---|---|
| 1 | Q15: settle the ordinary-role route (object-storage prototype; upstream issues) | very high: without it routing is superuser-only | medium-high | high if route A is taken | every other gain is blocked for an application role |
| 2 | Q17: cutoff-year rule, then `extract` and the `::date` cast | high: about 13 of the large metros above recoverable | low-medium | low: per-year proof | most value per unit of risk; the data is in the repo |
| 3 | Q16: finding 7, then heap fallback, then the matrix | medium: 2.8x on uuid FK joins at 10M | medium | medium | correctness first; the dictionary bound before any cap change |
| 4 | Q15d: keyword report to pg_duckdb; memory report after the standalone repro | medium: 105 keywords fall to heap; about 40 MB per routed backend | low | low | cheap, clear owner; file now |
| 5 | Q18c: isolate the Parquet gap with a DuckDB-only repro | medium for speed | low to isolate | low | the delete path may recover most of it without a format change |
| 6 | Q18b: range-partitioned base rewrite | operational: 65.8 s idle rewrite at 10M | medium-high | medium | matters for large mirrors, not a drop-in blocker |
| 7 | Q18a: NOT NULL wiring | low-medium: about 30% on one GROUP BY | low-medium | medium: silent wrong claim | after `NotNullViolation` handling |

**Next action:** rank 1's decision in parallel with rank 2's data work: one is a security and upstream track, the other a proof track.

---

## Verification status

- **Verified in code:** patch hunks; `qs_elev_begin`, `qs_mirror_role_ok`, `qs_duck_raw`, `qs_join_recheck`; `qs_unit_proven`, `qs_zone_ok`; 240 timezone rows matching the TSV; join-domain cap, disable and companion drop; `SetNotNull` has no production caller; `RowGroupRows`, `ZstdLevel`; no cast, extract, date_part, to_char or timezone rows in the allowlist; no `DATA_INLINING_ROW_LIMIT`.
- **Measured in repo, not re-run:** join numbers, memory series, engine-comparison JSON, delete layouts, clustered-rewrite log lines, the 105-keyword count. Denial counts recomputed from `tz_check.tsv`.
- **External (fetched):** pg_duckdb releases and settings v1.2.2; DuckDB securing overview; pg_duckdb closed-issue index (https://issues.ecosyste.ms/hosts/GitHub/repositories/duckdb%2Fpg_duckdb/issues?page=2); pg_duckdb PR #784; duckdb-postgres #361; tzdata NEWS (https://raw.githubusercontent.com/eggert/tz/main/NEWS); DuckLake inlining docs; DuckDB row-group docs. URLs are in the sections above.
- **Inference:** all items marked [inf].
- **Not verified:** no PostgreSQL run; cutoff years come from `zoneinfo`, not PostgreSQL or ICU data; pg_duckdb refresh call sites are from the patch and docs only; whether stock accepts a DuckDB `SET` via `duckdb.raw_query` for the mirror role; Lord_Howe; Buenos Aires year.
- **Discrepancies:** `docs/40` says 130 drift denials, the TSV gives 128 of 257. `docs/40` says the cap writes "NULL companions"; the code writes files without the column. The brief's "84 s" rewrite is not in the repo; measured are 65.8 s and 44.2 s.
