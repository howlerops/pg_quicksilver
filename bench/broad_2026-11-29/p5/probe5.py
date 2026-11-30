import psycopg, sys
STANDBY = "host=/tmp port=8301 dbname=app user=postgres options='-c timezone=UTC'"
MASON = open('/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/p5/mason_url.txt').read().strip()
q_join = "SELECT date_trunc('month', o.created_at) AS month, sum(o.amount) AS revenue, count(*) AS orders FROM public.orders o JOIN public.customers c ON c.id = o.customer_id GROUP BY 1"
q_cnt = "SELECT status, count(*) FROM orders GROUP BY status ORDER BY status"
c = psycopg.connect(STANDBY, autocommit=True)
c.execute("SET quicksilver.route = 'auto'")
for q in (q_cnt, q_join):
    print('--- EXPLAIN auto:', q[:60])
    for (line,) in c.execute("EXPLAIN " + q).fetchall():
        print('   ', line)
for g in ["duckdb.threads", "max_parallel_workers_per_gather", "quicksilver.route"]:
    try: print('standby SHOW', g, '=', c.execute(f"SHOW {g}").fetchone()[0])
    except Exception as e: print('standby SHOW', g, 'ERR', str(e)[:120])
m = psycopg.connect(MASON, autocommit=True)
for g in ["threads", "duckdb.threads", "server_version", "max_parallel_workers_per_gather"]:
    try: print('mason SHOW', g, '=', m.execute(f"SHOW {g}").fetchone()[0])
    except Exception as e: print('mason SHOW', g, 'ERR', type(e).__name__, str(e)[:120]); m = psycopg.connect(MASON, autocommit=True)
print('mason explain:')
for (line,) in m.execute("EXPLAIN " + q_join).fetchall()[:10]:
    print('   ', line)
