#!/bin/bash
# usage: pgb.sh NAME CLIENTS SECONDS [RATE]   (threads 4; -l per-transaction logs under the postgres-readable dir)
# Refuses to start under 5 GB free on /. Records the WAL position before and after.
set -u
. /tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/fan/crm2/env2.sh
NAME=$1; C=$2; T=$3; RATE=${4:-}
LOAD=/tmp/claude-0/-home-user-pg-quicksilver/58894071-fd3a-5a32-94ab-41a0530826ff/scratchpad/fan/crm2/work
PGLOG=/var/lib/postgresql/crm2/load
AVAIL=$(df -B1 --output=avail / | tail -1)
echo "free_before_bytes=$AVAIL  free_human=$(df -h / | tail -1 | awk '{print $4}')" | tee -a $LOAD/$NAME.meta
if [ "$AVAIL" -lt 5368709120 ]; then echo "STOP: under 5 GB free" | tee -a $LOAD/$NAME.meta; exit 3; fi
LSN0=$(crm_primary "select pg_current_wal_lsn()")
echo "wal_lsn_before=$LSN0" | tee -a $LOAD/$NAME.meta
RATEOPT=""; [ -n "$RATE" ] && RATEOPT="-R $RATE"
date +%s.%N > $LOAD/$NAME.start
su postgres -c "cd $PGLOG && $PG/pgbench -h /tmp -p $PPORT -U postgres -d $DB -n -M prepared -c $C -j 4 -T $T -P 10 --failures-detailed -l --log-prefix=$PGLOG/$NAME $RATEOPT $PGB_VARS $PGB_MIX" > $LOAD/$NAME.out 2>&1
RC=$?
date +%s.%N > $LOAD/$NAME.end
LSN1=$(crm_primary "select pg_current_wal_lsn()")
echo "wal_lsn_after=$LSN1 rc=$RC" | tee -a $LOAD/$NAME.meta
mkdir -p $LOAD/logs; cp $PGLOG/$NAME.* $LOAD/logs/ 2>/dev/null; chmod -R a+r $LOAD/logs
echo "pgbench_rc=$RC"; tail -4 $LOAD/$NAME.out
