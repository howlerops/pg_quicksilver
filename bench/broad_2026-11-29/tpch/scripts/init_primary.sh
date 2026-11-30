#!/usr/bin/env bash
# initdb (LOCALE=C, as the 10M cluster), primary config as the prof cluster, databases, extensions, DuckDB extensions copied from prof.
set -euo pipefail
. "$(dirname "$0")/../env.sh"
mkdir -p "$BASE"; chown postgres:postgres "$BASE"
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
duckdb.allowed_directories = '$MIRROR'
CONF
# the DuckDB extensions the lake needs (ducklake, sqlite): copied from the prof primary, no network
mkdir -p "$PRIMARY_DATA/pg_duckdb"
cp -a "$PROF_BASE/primary/pg_duckdb/extensions" "$PRIMARY_DATA/pg_duckdb/"
chown -R postgres:postgres "$PRIMARY_DATA/pg_duckdb"
su postgres -c "$PG/pg_ctl -D $PRIMARY_DATA -l $PRIMARY_LOG -w start" >/dev/null
P() { su postgres -c "$PG/psql -X -h /tmp -p $PPORT -U postgres -d $1 -v ON_ERROR_STOP=1 -Atc \"$2\""; }
P postgres "CREATE DATABASE $DB"
P postgres "CREATE ROLE qs_duck"
P $DB "CREATE EXTENSION pg_duckdb"
P $DB "CREATE EXTENSION pg_quicksilver"
P $DB "GRANT qs_duck TO quicksilver_mirror_reader"
P $DB "ALTER DATABASE $DB SET quicksilver.route = auto"
echo "primary initialized on :$PPORT"
