#!/usr/bin/env bash
# Fault injection: every INTERVAL seconds, kill -9 one random replica and
# restart it DOWNTIME seconds later. At most one replica per group is down at
# a time, so every group keeps a majority. Run it alongside
# `kvbench -verify` to show that no acknowledged write is lost.
#
#   scripts/chaos.sh DURATION [INTERVAL] [DOWNTIME]
set -euo pipefail
cd "$(dirname "$0")/.."

duration=${1:?usage: chaos.sh DURATION [INTERVAL] [DOWNTIME]}
interval=${2:-3}
downtime=${3:-2}
RUN=run

victims=($(ls "$RUN"/*.pid | sed -E 's#.*/g([0-9]+)-r([0-9]+)\.pid#\1 \2#' | tr ' ' ':'))
kills=0
end=$((SECONDS + duration))
while ((SECONDS < end)); do
  v=${victims[$((RANDOM % ${#victims[@]}))]}
  g=${v%%:*}
  r=${v##*:}
  pid=$(cat "$RUN/g$g-r$r.pid")
  kill -9 "$pid" 2>/dev/null || true
  kills=$((kills + 1))
  echo "  chaos: killed group $g replica $r (pid $pid)"
  sleep "$downtime"
  scripts/cluster.sh restart-one "$g" "$r"
  sleep "$((interval > downtime ? interval - downtime : 0))"
done
echo "chaos: $kills replicas killed with SIGKILL and restarted"
