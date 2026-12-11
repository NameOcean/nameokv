#!/usr/bin/env bash
# Latency of one client while the keyspace grows: redis-benchmark sets 4M
# new keys back to back (random keys out of 1e9), so every server's main
# table resizes several times underneath it. Reports p50, p99 and max per
# run; the max is where a resize that stops the world would show.
#
#   bash grow.sh [server ...]     (default: redis valkey nameokv)
#
# Server pinned to SERVER_CPUS, redis-benchmark to one CPU of the other CCD.
# Appends to $ROOT/results/<date>/grow.csv (fetched by fab bench-fetch).
set -euo pipefail

ROOT=${ROOT:-/opt/kvbench}
source "$ROOT/servers.env"
SERVERS=("$@")
[[ ${#SERVERS[@]} -gt 0 ]] || SERVERS=(redis valkey nameokv)
RUNS=${RUNS:-4}
N=${N:-4000000}
PORT=${PORT:-6499}
SERVER_CPUS=${SERVER_CPUS:-0-7}
CLIENT_CPU=${CLIENT_CPU:-8}
OUT="$ROOT/results/${DATE:-$(date +%F)}"
mkdir -p "$OUT"
CSV="$OUT/grow.csv"
[[ -s $CSV ]] || echo "workload,server,case,run,p50_ms,p99_ms,max_ms" >"$CSV"
BENCH="$REDIS_DIR/bin/redis-benchmark"
CLI="$REDIS_DIR/bin/redis-cli"

{
  echo "== start $(date -u +%FT%TZ)"
  echo "nameokv: $("$NAMEOKV_BIN" --version) commit $NAMEOKV_COMMIT"
  echo "redis: $("$REDIS_DIR/bin/redis-server" --version)"
  echo "valkey: $("$VALKEY_DIR/bin/valkey-server" --version)"
  echo "env: RUNS=$RUNS N=$N SERVER_CPUS=$SERVER_CPUS CLIENT_CPU=$CLIENT_CPU"
  echo "loadavg: $(cat /proc/loadavg)"
} >>"$OUT/grow.meta"

for s in "${SERVERS[@]}"; do
  case $s in
    redis) cmd=("$REDIS_DIR/bin/redis-server") ;;
    valkey) cmd=("$VALKEY_DIR/bin/valkey-server") ;;
    nameokv) cmd=("$NAMEOKV_BIN") ;;
    *) echo "unknown server $s" >&2; exit 1 ;;
  esac
  for run in $(seq "$RUNS"); do
    taskset -c "$SERVER_CPUS" "${cmd[@]}" --port "$PORT" --save "" --appendonly no \
      >"$OUT/grow-server-$s.log" 2>&1 &
    pid=$!
    for _ in $(seq 100); do "$CLI" -p "$PORT" ping >/dev/null 2>&1 && break; sleep 0.1; done
    row=$(taskset -c "$CLIENT_CPU" "$BENCH" -p "$PORT" -c 1 -n "$N" -r 1000000000 -t set --csv 2>/dev/null |
      tr -d '"' | awk -F, 'NR > 1 { print $5 "," $7 "," $8 }')
    keys=$("$CLI" -p "$PORT" dbsize | tr -d '\r')
    "$CLI" -p "$PORT" shutdown nosave >/dev/null 2>&1 || kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
    echo "grow,$s,SET 1 client to ${keys} keys,$run,$row" | tee -a "$CSV"
  done
done
echo "GROW DONE"
