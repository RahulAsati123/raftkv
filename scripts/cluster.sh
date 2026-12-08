#!/usr/bin/env bash
# Start a local cluster of GROUPS shard groups x REPLICAS replicas, each in
# its own process. Writes cluster.json and keeps PIDs in run/.
#
#   scripts/cluster.sh start [GROUPS] [REPLICAS]   (default 3 x 3)
#   scripts/cluster.sh stop
#   scripts/cluster.sh restart-one GROUP REPLICA
set -euo pipefail
cd "$(dirname "$0")/.."

BASE_PORT=${BASE_PORT:-7000}
RUN=run
BIN=bin/kvserver

start_replica() {
  local g=$1 r=$2
  "$BIN" -config cluster.json -group "$g" -id "$r" -data "$RUN/data" \
    >>"$RUN/g$g-r$r.log" 2>&1 &
  echo $! >"$RUN/g$g-r$r.pid"
}

case "${1:-}" in
start)
  groups=${2:-3}
  replicas=${3:-3}
  go build -o bin/ ./cmd/...
  mkdir -p "$RUN"
  {
    echo '{"groups": ['
    port=$BASE_PORT
    for ((g = 0; g < groups; g++)); do
      peers=""
      for ((r = 0; r < replicas; r++)); do
        peers+="\"127.0.0.1:$port\""
        ((r < replicas - 1)) && peers+=", "
        port=$((port + 1))
      done
      sep=","
      ((g == groups - 1)) && sep=""
      echo "  {\"id\": $g, \"peers\": [$peers]}$sep"
    done
    echo ']}'
  } >cluster.json
  for ((g = 0; g < groups; g++)); do
    for ((r = 0; r < replicas; r++)); do
      start_replica "$g" "$r"
    done
  done
  echo "started $groups groups x $replicas replicas (config: cluster.json, logs: $RUN/)"
  ;;
stop)
  for f in "$RUN"/*.pid; do
    [ -e "$f" ] || continue
    kill "$(cat "$f")" 2>/dev/null || true
    rm -f "$f"
  done
  echo "stopped"
  ;;
restart-one)
  start_replica "$2" "$3"
  ;;
*)
  echo "usage: $0 start [GROUPS] [REPLICAS] | stop | restart-one GROUP REPLICA" >&2
  exit 2
  ;;
esac
