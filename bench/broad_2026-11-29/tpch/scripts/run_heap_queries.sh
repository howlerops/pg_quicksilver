#!/usr/bin/env bash
# each query on the primary's heap (route is not in play on the primary), statement_timeout 120 s; rows = result rows (psql -At lines)
. "$(dirname "$0")/../env.sh"
OUT=${1:-$TPCH_DIR/heap_results.txt}
: > "$OUT"
for f in "$QUERIES"/q*.sql; do
  n=$(basename "$f" .sql)
  t0=$(date +%s.%N)
  res=$( ( echo "SET statement_timeout = '120s';"; cat "$f" ) | su postgres -c "$PG/psql -X -At -v ON_ERROR_STOP=1 -h /tmp -p $PPORT -U postgres -d $DB -f -" 2>$TMPDIR_ERR; echo "__RC=$?" )
  rc=$(echo "$res" | sed -n 's/^__RC=//p'); rows=$(echo "$res" | grep -v '^__RC=' | grep -c . )
  t1=$(date +%s.%N)
  err=$(head -c 200 $TMPDIR_ERR | tr '\n' ' ')
  status=OK; [ "$rc" != 0 ] && status=FAIL
  printf '%s status=%s rows=%s seconds=%.2f err=%s\n' "$n" "$status" "$rows" "$(echo "$t1 - $t0" | bc)" "$err" | tee -a "$OUT"
done
