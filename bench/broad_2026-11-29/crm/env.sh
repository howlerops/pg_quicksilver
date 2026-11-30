# shellcheck shell=bash
# env.sh: the CRM test cluster (write-heavy primary :8360, hot standby :8361, sidecar health :8362 reserved).
# Use:   . /tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/crm/env.sh
# Sourcing starts nothing. The sidecar is NOT started: crm_sidecar_start below is a function that is only called by hand.
S=/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/prof/crm
export CRM_ENV=$S/env.sh
export CRM_SCRIPTS=$S/scripts

# ---- binaries (the prof prefix: PostgreSQL 17.12, pg_duckdb 1.2.2 patched, pg_quicksilver main; not rebuilt) ----
PROF_BASE=/var/lib/postgresql/prof
export PG=$PROF_BASE/pg/usr/lib/postgresql/17/bin
export PG_LIBDIR=$PROF_BASE/pg/usr/lib/postgresql/17/lib
export LD_LIBRARY_PATH=$PG_LIBDIR                       # libduckdb.so lives here
export PATH=$PG:$PATH

# ---- the cluster ----------------------------------------------------------------------------
export BASE=/var/lib/postgresql/crm
export CRM_PGB=$BASE/pgbench CRM_DASH=$BASE/dash   # deployed copies (postgres-readable); sources are $S/pgbench and $S/dash
export DB=app
export PPORT=8360 SPORT=8361 HPORT=8362
export HEALTH=127.0.0.1:$HPORT
export PRIMARY_DATA=$BASE/primary PRIMARY_LOG=$BASE/primary.log
export STANDBY_DATA=$BASE/standby STANDBY_LOG=$BASE/standby.log
export MIRROR=$BASE/mirror                              # qs-mirror output (_ducklake/ holds the DuckLake catalog)
export SIDECAR_BIN=$BASE/qs-mirror                      # a copy of $PROF_BASE/qs-mirror (not rebuilt)
export SIDECAR_PIDFILE=$BASE/mirror.pid SIDECAR_LOG=$BASE/mirror.log
export SIDECAR_SH=/home/user/pg_quicksilver/ext/pg_quicksilver/validate/real/sidecar.sh   # read only, for reference

# ---- row counts the workload scripts draw from (must match the load) ---------------------------
export NUSERS=200 NACC=200000 NCON=600000 NOPP=300000 NACT=3000000 NHIST=600000 NTAGS=500
export PGB_VARS="-D NUSERS=$NUSERS -D NACC=$NACC -D NCON=$NCON -D NOPP=$NOPP -D NACT=$NACT"

# ---- psql ------------------------------------------------------------------------------------
# Primary (heap; the database default is quicksilver.route = heap):
#   su postgres -c "$PG/psql -X -h /tmp -p $PPORT -U postgres -d $DB"
crm_primary() { su postgres -c "$PG/psql -X -h /tmp -p $PPORT -U postgres -d $DB -Atc \"$1\""; }
# Standby:
#   su postgres -c "$PG/psql -X -h /tmp -p $SPORT -U postgres -d $DB"

# ---- pgbench mix: 55% reads (r_ scripts 28 + 27), 45% writes (opportunity 12, activity 14, contact 8, complete 7, create 3, delete 1)
export PGB_MIX="-f $CRM_PGB/r_point_account.sql@28 -f $CRM_PGB/r_my_tasks.sql@27 -f $CRM_PGB/w_update_opportunity.sql@12 -f $CRM_PGB/w_log_activity.sql@14 -f $CRM_PGB/w_update_contact.sql@8 -f $CRM_PGB/w_complete_task.sql@7 -f $CRM_PGB/w_create_contact.sql@3 -f $CRM_PGB/w_delete_activity.sql@1"
# Run (CLIENTS and SECONDS set by the caller, e.g. CLIENTS=8 SECONDS_RUN=20):
#   su postgres -c "$PG/pgbench -h /tmp -p $PPORT -U postgres -d $DB -n -M prepared -c \${CLIENTS:-8} -j 4 -T \${SECONDS_RUN:-20} -P 5 $PGB_VARS $PGB_MIX"
crm_mix() { su postgres -c "$PG/pgbench -h /tmp -p $PPORT -U postgres -d $DB -n -M prepared -c ${CLIENTS:-8} -j 4 -T ${SECONDS_RUN:-20} -P 5 $PGB_VARS $PGB_MIX $*"; }

# ---- the mirror: tables to mirror (all crm data tables; NOT the pick_* helpers) ----------------------
export QS_TABLES_OVERRIDE=crm.users,crm.accounts,crm.contacts,crm.opportunities,crm.activities,crm.opportunity_stage_history,crm.tags,crm.account_tags
# Commented alternative for the join-domain run (NOT used now). It describes the uuid joins users.id <- *.owner_id and
# accounts.id <- contacts / opportunities / activities .account_id. Only uuid columns are accepted; a column belongs to one domain.
# QS_JOIN_DOMAINS='user=crm.users.id,crm.accounts.owner_id,crm.contacts.owner_id,crm.opportunities.owner_id,crm.activities.owner_id;account=crm.accounts.id,crm.contacts.account_id,crm.opportunities.account_id,crm.activities.account_id'
export JOIN_DOMAINS=off
export SIDECAR_ENV="QS_GATE_ON_REPLAY=on"

# ---- start, in this order, each by hand (nothing here starts them) -------------------------------------
#  1. primary:  su postgres -c "$PG/pg_ctl -D $PRIMARY_DATA -l $PRIMARY_LOG -w start"
#  2. standby:  su postgres -c "$PG/pg_ctl -D $STANDBY_DATA -l $STANDBY_LOG -w start"
#  3. sidecar:  crm_sidecar_start                 (NOT run yet; waits for http://$HEALTH/readyz)
# Stop, by pid, the sidecar with crm_sidecar_stop; the servers with the postmaster.pid first line:
#   kill -INT $(head -1 $PRIMARY_DATA/postmaster.pid)   kill -INT $(head -1 $STANDBY_DATA/postmaster.pid)

crm_sidecar_start() {
  # a live sidecar is never overwritten: its pid file is the only handle to stop it
  if [ -n "$(cat $SIDECAR_PIDFILE 2>/dev/null)" ] && kill -0 "$(cat $SIDECAR_PIDFILE)" 2>/dev/null; then
    echo "sidecar already running (pid $(cat $SIDECAR_PIDFILE)); stop it first" >&2; return 1
  fi
  # same environment as the tpch sidecar.sh, with the crm names; the slot is QS_SLOT (sidecar creates it on the primary)
  su postgres -c "QS_CLUSTER=crm QS_MODE=shadow QS_INGEST=logical QS_DUCKLAKE=on \
    QS_DUCKLAKE_RETENTION=60s QS_SERVE_WITH_HALTED_TABLES=on \
    QS_TABLES=$QS_TABLES_OVERRIDE QS_SLOT=qs_crm QS_PUBLICATION=qs_crm \
    QS_MIRROR_PATH=$MIRROR QS_FRESHNESS_SLO=30s $SIDECAR_ENV \
    QS_PRIMARY_HOST=localhost QS_PRIMARY_PORT=$PPORT \
    QS_LOCAL_SOCKET_DIR=/tmp QS_LOCAL_PORT=$SPORT \
    QS_DATABASE=$DB QS_PGUSER=postgres QS_POD_NAME=crm-2 \
    QS_HEALTH_ADDR=$HEALTH setsid $SIDECAR_BIN >> $SIDECAR_LOG 2>&1 & echo \$! > $SIDECAR_PIDFILE"
  for _ in $(seq 1 600); do
    [ "$(curl -s -o /dev/null -w '%{http_code}' "http://$HEALTH/readyz" 2>/dev/null)" = 200 ] && return 0
    kill -0 "$(cat $SIDECAR_PIDFILE)" 2>/dev/null || { tail -5 "$SIDECAR_LOG"; return 1; }
    sleep 0.5
  done
  tail -20 "$SIDECAR_LOG"; return 1
}
crm_sidecar_stop() { kill -TERM "$(cat $SIDECAR_PIDFILE)"; }

# ---- what was built, and what differs from a plain CRM schema ----------------------------------
# Schema and load: $CRM_SCRIPTS/schema.sql, load_a.sql (users, accounts, contacts, opportunities), load_b.sql (activities),
#   load_c.sql (history, tags, account_tags, indexes, ANALYZE). Helpers crm.pick_<table>(n int primary key, id uuid) are
#   for the pgbench scripts only and are not mirrored. LOCALE C.
# Schema concessions for the mirror (each is recorded here, none hidden):
#   1. crm.account_tags: the link table has a surrogate uuid primary key plus UNIQUE (account_id, tag_id). A composite key
#      is refused by the sidecar.
#   2. jsonb (accounts.custom, contacts.custom) and text/char-like columns are VARCHAR in the mirror. The mirror keeps the text
#      PostgreSQL prints. JSON operators do not work on the mirror.
#   3. Enumerations are plain text (stage, type, lifecycle_stage, status), no CREATE TYPE. Same mirror type.
#   4. accounts.parent_account_id is a plain uuid with no foreign key (self-reference left undeclared).
#   5. No composite keys, no generated columns, no volatile-default ADD COLUMN, no unconstrained numeric anywhere. Every
#      mirrored table has one primary key. Money columns are numeric(14,2) (DECIMAL(14,2) in the mirror).
#   6. The database default is quicksilver.route = heap (the tpch database used auto). The next agent sets it to auto
#      with ALTER DATABASE if routing is wanted.
#   7. Secondary indexes were created after the bulk load, not during it. Indexes are not in the mirror.

# ---- STATUS (final) ------------------------------------------------------------------------------
# Running: primary 8360 (pid in $PRIMARY_DATA/postmaster.pid), hot standby 8361 (in recovery, replaying).
#   Sidecar NOT started. No logical slot and no publication for the sidecar exist on the primary.
#   Physical slot crm_standby on the primary (for the standby). Health port 8362 is free.
# Route default: set on the primary's database app by init_primary.sh with
#   ALTER DATABASE app SET quicksilver.route = 'heap'
#   (one ALTER DATABASE statement, per-database default; sessions can still SET quicksilver.route).
#   To switch to routing when the sidecar starts: ALTER DATABASE app SET quicksilver.route = 'auto';
#   (new sessions pick it up; running sessions keep their value). The tpch cluster used 'auto'.
# Row counts: users 200, accounts 200,000, contacts 600,000, opportunities 300,000, activities 3,012,567 (after smoke
#   inserts; 3,000,000 at load), opportunity_stage_history 600,000 at load, tags 500, account_tags 382,883.
# Heap of the 8 mirror tables: 1797 MB now (1769 MB at load). Helpers pick_* about 205 MB (not mirrored).
#   The 2.5 GB heap target was NOT reached: data was kept at this size on purpose (the coordinator confirmed).
# Standby: base backup via standby.sh, -R (standby.signal), slot crm_standby, hot_standby_feedback on,
#   sync_replication_slots on. Replay advanced 1/321EDC40 -> 1/4AB891B0 during the smoke test; count(*) on the standby
#   activities equals the primary.
# DuckDB ducklake and sqlite registered on the primary (duckdb_ext.sql, via stdin): install_extension ok.
# Smoke test: crm_mix, CLIENTS=8, SECONDS_RUN=20, 88,546 transactions processed, 0 failed, 0 errors in the pgbench
#   output ($CRM_DASH/smoke.out). Workload files are deployed at $CRM_PGB (postgres-readable; the scratch copies
#   are the source). Earlier failures were a pgbench quoting problem (:'var' is not substituted), fixed in the scripts.
# Dashboards (primary, heap): d1 0.10 s, d2 0.19 s, d3 0.41 s, d4 0.69 s, d5 0.85 s, d6 0.13 s, d7 1.07 s, d8 0.15 s
#   (single run each, $CRM_DASH/timings.txt). The dash files are deployed at $CRM_DASH.
# Stop by pid: kill -INT $(head -1 $PRIMARY_DATA/postmaster.pid); kill -INT $(head -1 $STANDBY_DATA/postmaster.pid).
