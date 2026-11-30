#!/usr/bin/env bash
# samples the summed VmRSS (kB) of every process whose cwd is the Mason project, once a second, for N seconds; writes peak to OUT
OUT=$1; N=$2; PROJ=$3
peak=0
end=$(( $(date +%s) + N ))
while [ "$(date +%s)" -lt "$end" ]; do
  sum=0
  for d in /proc/[0-9]*; do
    c=$(readlink "$d/cwd" 2>/dev/null) || continue
    case "$c" in "$PROJ"*) r=$(awk '/^VmRSS/{print $2}' "$d/status" 2>/dev/null); sum=$(( sum + ${r:-0} ));; esac
  done
  [ "$sum" -gt "$peak" ] && peak=$sum && echo "$peak" > "$OUT"
  sleep 1
done
echo "peak_rss_kb=$peak" > "$OUT.done"
