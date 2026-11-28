# DuckLake reads: memory that is not given back (pg_duckdb 1.2.2)

A PostgreSQL backend that reads a DuckLake table through pg_duckdb keeps the memory of
each read. The growth is live glibc heap in the backend's DuckDB instance, is not bounded
by `duckdb.memory_limit`, and does not need pg_quicksilver: it shows up with routing
switched off. This directory has the reproduction for upstream. It needs PostgreSQL 17,
pg_duckdb 1.2.2, and the `ducklake` and `sqlite` DuckDB extensions. Nothing else.

## 1. A DuckLake to read

```sql
CREATE EXTENSION pg_duckdb;
SELECT duckdb.install_extension('ducklake');
SELECT duckdb.install_extension('sqlite');

-- a DuckLake with a SQLite catalog, under a directory the server can write
SELECT duckdb.raw_query($$
  ATTACH 'ducklake:sqlite:/var/lib/postgresql/leak/catalog.sqlite'
  AS lake (DATA_PATH '/var/lib/postgresql/leak/data/')
$$);
SELECT duckdb.raw_query($$
  CREATE TABLE lake.orders AS
  SELECT range AS id, (range * 37) % 100 AS customer_id,
         'paid' AS status, range % 997 AS amount
  FROM range(1000000)
$$);
```

The directory must exist and be writable by the server, and `duckdb.allowed_directories`
must cover it if you confine DuckDB.

## 2. The loop

Each statement is an ordinary read of the lake; the literal changes so that the plan
is not the same statement every time. Routing is off in this session, so pg_quicksilver
does nothing; the reads are pg_duckdb's alone.

```python
# leak.py PORT N CATALOG   (psycopg 3)
import sys, psycopg

port, n, catalog = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]

def anon_mb(pid):                       # RssAnon of the backend, MB
    for line in open("/proc/%d/status" % pid):
        if line.startswith("RssAnon:"):
            return int(line.split()[1]) / 1024.0

conn = psycopg.connect(host="/tmp", port=port, user="postgres", dbname="app", autocommit=True)
conn.execute("SET quicksilver.route = off")
pid = conn.info.backend_pid
conn.execute("SELECT duckdb.raw_query($$ATTACH IF NOT EXISTS 'ducklake:sqlite:%s' AS lake (READ_ONLY)$$)" % catalog)
for i in range(1, n + 1):
    conn.execute("SELECT * FROM duckdb.query($$SELECT count(*) FROM lake.public.orders "
                 "WHERE customer_id = %d$$)" % (i % 97))
    if i in (1000, 5000, 10000, 20000):
        print(i, round(anon_mb(pid), 1), flush=True)
```

The attach is `lake.public.orders` because the DuckLake schema is `public` by default;
use whatever schema your DuckLake has.

## 3. What it measured

One backend, pg_duckdb 1.2.2, PostgreSQL 17.12, the 1,000,000-row table above, the reads
above with `quicksilver.route = off`. RssAnon in MB:

| statements | RssAnon |
|---:|---:|
| 0 (lake attached) | 16.2 |
| 1,000 | 37.5 |
| 5,000 | 44.4 |
| 10,000 | 55.4 |
| 20,000 | 57.5 |

The growth is steepest at the start and keeps rising at a slower rate. An earlier
measurement of unrouted reads of one repeated text, on the same build, went from 16.6 to
52.0 MB in 20,000 statements and was still rising between 10,000 and 20,000 (see
docs/16, "Memory in each routed backend").

## 4. Where the memory is

Reported from earlier allocation tracing of this build with a malloc tracer; this
directory does not re-run that trace. The live allocations are DuckDB buffer-manager
block registrations (`duckdb::BlockHandle`, made by `StandardBufferManager::RegisterMemory`)
and the eviction-queue entries they add (`EvictionQueue::AddToEvictionQueue`), on DuckLake's
read path (`TupleDataAllocator::BuildChunkPart` as the allocating frame in DuckLake). The
tracked size grew 3.7 MB over 1,800 unrouted statements, which matched the RssAnon slope.
Nothing is freed until the DuckDB instance is dropped.

## 5. The workaround

Dropping the instance returns most of the memory. From a top-level statement, outside a
transaction block:

```sql
CALL duckdb.recycle_ddb();
```

In the same measurement one call took the backend from 36.3 to 22.7 MB in 17 ms, and the
next lake statement paid the re-attach of about 0.25 s.

pg_quicksilver does this itself: `quicksilver.recycle_after_statements` (default 5000) and
`quicksilver.recycle_above_mb` (default 5), at the start of a top-level SELECT. Its
measured effect, on a mixed six-statement workload of five routed reads and one unrouted
read over the 1,000,000-row mirror, is in docs/16, "Memory in each routed backend": with
the defaults RssAnon stayed between 42 and 46 MB from 5,000 to 200,000 statements, where
the same run without recycling reached 90 MB.

## What this does not show

- The check of "not ours" above was made with pg_quicksilver loaded and routing off, not on
  a cluster without it. The upstream claim needs only pg_duckdb and DuckLake; this
  directory's check does not replace a run without the extension.
- The allocating frames in section 4 are from an earlier trace and were not re-run.
- Growth on a newer pg_duckdb or DuckDB is not measured here.
