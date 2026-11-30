#!/usr/bin/env bash
# count(*) per table over Mason's endpoint (query user, password from the mode-600 file) vs the primary's heap; lineitem also sum(l_extendedprice).
. "$(dirname "$0")/../env.sh"
eval "$(python3 -c "
import sys,urllib.parse as u
p=u.urlparse(open(sys.argv[1]).read().strip())
print('MU=%s MP=%s MPORT=%s MDB=%s' % (u.unquote(p.username), u.unquote(p.password), p.port, p.path[1:]))" "$MASON_URL_FILE")"
MQ() { PGPASSWORD="$MP" PGCONNECT_TIMEOUT=10 "$PG/psql" -X -h 127.0.0.1 -p "$MPORT" -U "$MU" -d "$MDB" -Atc "$1" 2>&1 | tail -n 1; }
PQ() { su postgres -c "$PG/psql -X -h /tmp -p $PPORT -U postgres -d $DB -Atc \"$1\"" 2>&1 | tail -n 1; }
ok=0; bad=0
for t in region nation supplier part partsupp customer orders lineitem; do
  h=$(PQ "SELECT count(*) FROM $t"); m=$(MQ "SELECT count(*) FROM $t")
  if [ "$h" = "$m" ]; then r=MATCH; ok=$((ok+1)); else r=MISMATCH; bad=$((bad+1)); fi
  extra=""
  if [ "$t" = lineitem ]; then hs=$(PQ "SELECT sum(l_extendedprice) FROM lineitem"); ms=$(MQ "SELECT sum(l_extendedprice) FROM lineitem"); extra=" sum heap=$hs mason=$ms"; [ "$hs" = "$ms" ] || { r=MISMATCH; bad=$((bad+1)); ok=$((ok-1)); }; fi
  echo "$t heap_primary=$h mason=$m $r$extra"
done
echo "matched=$ok mismatched=$bad"
