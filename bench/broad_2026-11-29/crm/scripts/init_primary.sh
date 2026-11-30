#!/usr/bin/env bash
# initdb (LOCALE=C), primary config as the tpch primary, start, database app, extensions, schema, load.
# Ports 8360 (primary), 8361 (standby), 8362 (sidecar health). Nothing else is touched. The sidecar is NOT started.
set -euo pipefail
. "$(dirname "$0")/../env.sh"
for p in $PPORT $SPORT $HPORT; do
  if (echo > /dev/tcp/127.0.0.1/$p) 2>/dev/null; then echo "port $p already in use" >&2; exit 1; fi
done
if [ -e "$BASE" ]; then echo "$BASE exists; refusing to reuse it" >&2; exit 1; fi
mkdir -p "$BASE" "$MIRROR"; chown -R postgres:postgres "$BASE"
su postgres -c "$PG/initdb -D $PRIMARY_DATA -U postgres -A trust -E UTF8 --locale=C.UTF-8 --locale-provider=builtin --builtin-locale=C" >/dev/null
cat >> "$PRIMARY_DATA/postgresql.conf" <<CONF
port = $PPORT
listen_addresses = 'localhost'
unix_socket_directories = '/tmp'
wal_level = logical
shared_preload_libraries = 'pg_duckdb,pg_quicksilver'
shared_buffers = 1GB
max_wal_size = 4GB
timezone = 'UTC'
max_wal_senders = 10
max_replication_slots = 10
max_connections = 200
duckdb.postgres_role = 'qs_duck'
duckdb.enable_external_access = off
duckdb.allowed_directories = '$MIRROR/'
CONF
# DuckDB extensions the lake needs (ducklake, sqlite): copied from the prof primary, no network
mkdir -p "$PRIMARY_DATA/pg_duckdb"
cp -a "$PROF_BASE/primary/pg_duckdb/extensions" "$PRIMARY_DATA/pg_duckdb/"
chown -R postgres:postgres "$PRIMARY_DATA/pg_duckdb"
su postgres -c "$PG/pg_ctl -D $PRIMARY_DATA -l $PRIMARY_LOG -w start" >/dev/null
P() { su postgres -c "$PG/psql -X -h /tmp -p $PPORT -U postgres -d $1 -v ON_ERROR_STOP=1 -Atc \"$2\""; }
P postgres "CREATE DATABASE $DB"
P postgres "CREATE ROLE qs_duck"
P $DB "CREATE EXTENSION pg_duckdb"
P $DB "CREATE EXTENSION pg_quicksilver"
# deviation from the tpch cluster: the database default is heap, so the primary is measured without routing
P $DB "ALTER DATABASE $DB SET quicksilver.route = 'heap'"
su postgres -c "$PG/psql -X -h /tmp -p $PPORT -U postgres -d $DB -v ON_ERROR_STOP=1 -q -f -" < "$CRM_SCRIPTS/schema.sql"
echo "schema created"
