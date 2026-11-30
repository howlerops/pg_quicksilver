#!/usr/bin/env bash
# physical slot on the primary, base backup as postgres (-R writes standby.signal), standby config as the prof standby, start.
set -euo pipefail
. "$(dirname "$0")/../env.sh"
su postgres -c "$PG/psql -X -h /tmp -p $PPORT -U postgres -d postgres -v ON_ERROR_STOP=1 -Atc \"SELECT pg_create_physical_replication_slot('qsint_standby', true)\""
su postgres -c "$PG/pg_basebackup -D $STANDBY_DATA -R -X stream -S qsint_standby -c fast -d 'host=/tmp port=$PPORT user=postgres dbname=postgres'"
cat >> "$STANDBY_DATA/postgresql.conf" <<CONF
port = $SPORT
hot_standby_feedback = on
sync_replication_slots = on
CONF
su postgres -c "$PG/pg_ctl -D $STANDBY_DATA -l $STANDBY_LOG -w start"
