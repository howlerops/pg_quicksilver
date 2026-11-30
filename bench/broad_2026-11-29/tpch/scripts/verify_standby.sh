#!/usr/bin/env bash
# On the standby: count(*) per table, route heap vs route mirror; EXPLAIN of the mirror route must say "Quicksilver: mirror"; lineitem also sum(l_extendedprice).
. "$(dirname "$0")/../env.sh"
Q() { su postgres -c "$PG/psql -X -h /tmp -p $SPORT -U postgres -d $DB -Atc \"$1\"" 2>&1 | tail -n 1; }
ok=0; bad=0
for t in region nation supplier part partsupp customer orders lineitem; do
  h=$(Q "SET quicksilver.route = 'heap'; SELECT count(*) FROM $t")
  m=$(Q "SET quicksilver.route = 'mirror'; SELECT count(*) FROM $t")
  ex=$(su postgres -c "$PG/psql -X -h /tmp -p $SPORT -U postgres -d $DB -Atc \"SET quicksilver.route = 'mirror'; EXPLAIN (COSTS OFF) SELECT count(*) FROM $t\"" 2>&1 | grep -c "Quicksilver: mirror")
  if [ "$h" = "$m" ] && [ "$ex" -ge 1 ]; then r=MATCH; ok=$((ok+1)); else r=MISMATCH; bad=$((bad+1)); fi
  extra=""
  if [ "$t" = lineitem ]; then
    hs=$(Q "SET quicksilver.route = 'heap'; SELECT sum(l_extendedprice) FROM lineitem")
    ms=$(Q "SET quicksilver.route = 'mirror'; SELECT sum(l_extendedprice) FROM lineitem")
    [ "$hs" = "$ms" ] && extra=" sum_extendedprice heap=$hs mirror=$ms SAME" || { extra=" sum_extendedprice heap=$hs mirror=$ms DIFFER"; bad=$((bad+1)); }
  fi
  echo "$t heap=$h mirror=$m explain_mirror_lines=$ex $r$extra"
done
echo "tables_matched=$ok tables_mismatched=$bad"
