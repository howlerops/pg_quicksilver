# shellcheck shell=bash
# env2.sh: CRM cluster on the NEW build (pg_quicksilver + sidecar from commit 1711dc5, branch claude/busy-wozniak-0k5d5n).
# Use:   . /tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/fan/crm2/env2.sh
# Sources the original CRM env.sh (same data directories, ports, workload, mirror path), then overrides ONLY the binaries.
. /tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/crm/env.sh
CRM2=/var/lib/postgresql/crm2
export CRM2_PREFIX=$CRM2/pg
export PG=$CRM2/pg/usr/lib/postgresql/17/bin
export PG_LIBDIR=$CRM2/pg/usr/lib/postgresql/17/lib
export LD_LIBRARY_PATH=$PG_LIBDIR          # libduckdb.so lives here (copied with the prefix)
export PATH=$PG:$PATH
export SIDECAR_BIN=$CRM2/qs-mirror         # built from /var/lib/postgresql/crm2/src (commit 1711dc5)
# Start/stop by hand, in this order (same data directories and config as before):
#  1. su postgres -c "LD_LIBRARY_PATH=$PG_LIBDIR $PG/pg_ctl -D $PRIMARY_DATA -l $PRIMARY_LOG -w start"
#  2. su postgres -c "LD_LIBRARY_PATH=$PG_LIBDIR $PG/pg_ctl -D $STANDBY_DATA -l $STANDBY_LOG -w start"
#  3. crm_sidecar_start   (the function from env.sh, which uses $SIDECAR_BIN)

# ---- ARRANGEMENT AS LEFT (after the crm2 measurement) -------------------------------------------------
# Binaries: postgres 17.12 + pg_duckdb + pg_quicksilver 1711dc5 from /var/lib/postgresql/crm2/pg (copy of prof/pg;
#   pg_quicksilver.so, .control and --0.1.sql replaced by the build of commit 1711dc5 against /usr/include/postgresql/17/server,
#   0 warnings). Sidecar: /var/lib/postgresql/crm2/qs-mirror (go build of ./go/cmd/qs-mirror at 1711dc5).
# Sources: /var/lib/postgresql/crm2/src is a worktree (detached 1711dc5) that was removed at the end of the run.
# Data directories, ports, config and the mirror path are the same as before: /var/lib/postgresql/crm/{primary,standby,mirror}.
# Config changed: none (postgresql.conf and postgresql.auto.conf name no prefix path).
# Database app: quicksilver extension dropped and recreated (DROP EXTENSION ... CASCADE; CREATE EXTENSION) so the allowlist
#   is the 1711dc5 seed (825 rows, 10 kinds; the old one had 410 rows, 8 kinds); ALTER DATABASE app SET quicksilver.route = 'auto'.
#   The old quicksilver.mirrors / lakes / sidecar_claims rows were recreated by the new sidecar (registry brought to the tables).
# Start, in this order (the sidecar is started by crm_sidecar_start in env.sh, which uses $SIDECAR_BIN from this file):
#   . $SCR/env2.sh
#   su postgres -c "LD_LIBRARY_PATH=$PG_LIBDIR $PG/pg_ctl -D $PRIMARY_DATA -l $PRIMARY_LOG -w start"
#   su postgres -c "LD_LIBRARY_PATH=$PG_LIBDIR $PG/pg_ctl -D $STANDBY_DATA -l $STANDBY_LOG -w start"
#   crm_sidecar_start
# Stop: crm_sidecar_stop (by pid in $SIDECAR_PIDFILE); kill -INT $(head -1 $PRIMARY_DATA/postmaster.pid); kill -INT $(head -1 $STANDBY_DATA/postmaster.pid)
# Note: the earlier sidecar (pid 18321, /var/lib/postgresql/m1/qs-mirror-after, slot qs_crm_crm_2) was stopped by pid at 22:48;
#   nothing else is running against this cluster.
# Workload scripts for this run: $SCR/work (phase_idle.py, phase_load.py, verify.py, unsafe.py, analyze_*.py).
