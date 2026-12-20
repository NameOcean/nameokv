#!/usr/bin/env bash
# Quick comparison of Redis-compatible servers on a Mac (no CPU pinning, so
# client and server share the cores: a first look, not the hizir benchmark in
# bench/compare/). One server at a time, fresh process and data per server,
# persistence off (or the closest a disk-backed server has: WAL off).
#
#   run.sh [server ...]     servers: redis valkey keydb garnet kvrocks pika sabledb nameokv
#
# Binaries come from the environment (defaults: Homebrew / PATH):
#   REDIS_BIN VALKEY_BIN KEYDB_BIN GARNET_BIN KVROCKS_BIN KVROCKS_CONF
#   PIKA_BIN PIKA_CONF SABLEDB_BIN SABLEDB_INI NAMEOKV_BIN
# Settings: THREADS [8] server threads, RUNS [3], TIME [15], WARMUP [5],
# KEYS [1000000], CONNS "-t 4 -c 50" (200 connections), PIPELINES "1 16".
# Output: $OUT (default results/<date>-macos)/getset.csv + raw memtier logs.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
THREADS=${THREADS:-8}
RUNS=${RUNS:-3}
TIME=${TIME:-15}
WARMUP=${WARMUP:-5}
KEYS=${KEYS:-1000000}
CONNS=${CONNS:--t 4 -c 50}
PIPELINES=${PIPELINES:-1 16}
PORT=${PORT:-6499}
OUT=${OUT:-$HERE/results/$(date +%F)-macos}
WORK=$(mktemp -d "${TMPDIR:-/tmp}/kvbench-macos.XXXXXX")
mkdir -p "$OUT/raw"
CSV="$OUT/getset.csv"
[[ -f $CSV ]] || echo "server,case,run,ops_sec,p50_ms,p99_ms,p999_ms,server_cpu_pct" >"$CSV"

SERVERS=("$@")
[[ ${#SERVERS[@]} -gt 0 ]] || SERVERS=(redis valkey keydb garnet kvrocks pika sabledb nameokv)

log() { echo "[$(date +%T)] $*" >&2; }
cli() { redis-cli -p "$PORT" "$@"; }

SERVER_PID=
start() { # start <server>
  local s=$1 d="$WORK/$1"
  rm -rf "$d"; mkdir -p "$d"
  local redislike=(--port "$PORT" --bind 127.0.0.1 --dir "$d" --save "" --appendonly no --protected-mode no)
  local cmd
  case $s in
    redis)  cmd=("${REDIS_BIN:-redis-server}" "${redislike[@]}" --io-threads "$THREADS") ;;
    valkey) cmd=("${VALKEY_BIN:-valkey-server}" "${redislike[@]}" --io-threads "$THREADS") ;;
    keydb)  cmd=("${KEYDB_BIN:-keydb-server}" "${redislike[@]}" --server-threads "$THREADS") ;;
    garnet) cmd=("${GARNET_BIN:-GarnetServer}" --port "$PORT" --bind 127.0.0.1 --checkpointdir "$d" --logger-level Warning) ;;
    kvrocks)
      sed -e "s|^port .*|port $PORT|" -e "s|^workers .*|workers $THREADS|" -e "s|^dir .*|dir $d|" \
        -e "s|^rocksdb.write_options.disable_wal .*|rocksdb.write_options.disable_wal yes|" \
        "${KVROCKS_CONF:?}" >"$d/kvrocks.conf"
      cmd=("${KVROCKS_BIN:?}" -c "$d/kvrocks.conf") ;;
    pika)
      sed -e "s|^port .*|port : $PORT|" -e "s|^thread-num .*|thread-num : $THREADS|" \
        -e "s|^db-path .*|db-path : $d/db/|" -e "s|^log-path .*|log-path : $d/log/|" \
        -e "s|^dump-path .*|dump-path : $d/dump/|" -e "s|^db-sync-path .*|db-sync-path : $d/dbsync/|" \
        -e "s|^pidfile .*|pidfile : $d/pika.pid|" -e "s|^daemonize .*|daemonize : no|" \
        "${PIKA_CONF:?}" >"$d/pika.conf"
      cmd=("${PIKA_BIN:?}" -c "$d/pika.conf") ;;
    sabledb)
      sed -e "s|^public_address = .*|public_address = 127.0.0.1:$PORT|" \
        -e "s|^private_address = .*|private_address = 127.0.0.1:$((PORT + 1000))|" \
        -e "s|^workers = .*|workers = $THREADS|" -e "s|^log_level = .*|log_level = warn|" \
        -e "s|^db_path = .*|db_path = \"$d/sabledb.db\"|" -e "s|^config_dir = .*|config_dir = \"$d\"|" \
        -e "s|^disable_wal = .*|disable_wal = true|" "${SABLEDB_INI:?}" >"$d/sabledb.ini"
      cmd=("${SABLEDB_BIN:?}" "$d/sabledb.ini") ;;
    nameokv) cmd=("${NAMEOKV_BIN:-nameokv-server}" "${redislike[@]}" --connection-threads "$THREADS") ;;
    *) echo "unknown server $s" >&2; exit 1 ;;
  esac
  (cd "$d" && exec "${cmd[@]}") >"$OUT/server-$s.log" 2>&1 &
  SERVER_PID=$!
  for _ in $(seq 600); do
    [[ $(cli ping 2>/dev/null) == PONG ]] && return 0
    kill -0 "$SERVER_PID" 2>/dev/null || break
    sleep 0.1
  done
  echo "$s did not start" >&2; tail -20 "$OUT/server-$s.log" >&2; return 1
}

stop() {
  [[ -n $SERVER_PID ]] || return 0
  kill "$SERVER_PID" 2>/dev/null || true
  for _ in $(seq 100); do kill -0 "$SERVER_PID" 2>/dev/null || break; sleep 0.1; done
  kill -9 "$SERVER_PID" 2>/dev/null || true
  wait "$SERVER_PID" 2>/dev/null || true
  SERVER_PID=
}
trap 'stop; rm -rf "$WORK"' EXIT

cpu_secs() { ps -o time= -p "$SERVER_PID" | awk -F'[:.]' '{ if (NF==3) print $1*60+$2+$3/100; else print $1*3600+$2*60+$3+$4/100 }'; }

mt() { # mt <name> [memtier args]
  local name=$1; shift
  memtier_benchmark -s 127.0.0.1 -p "$PORT" --protocol=redis --hide-histogram \
    --print-percentiles=50,99,99.9 --json-out-file="$OUT/raw/$name.json" "$@" >"$OUT/raw/$name.log" 2>&1 ||
    { echo "memtier failed: $name" >&2; tail -5 "$OUT/raw/$name.log" >&2; return 1; }
}

row() { # row <server> <case> <run> <name> <server cpu %>
  python3 -I - "$OUT/raw/$4.json" "$@" >>"$CSV" <<'PY'
import json, sys
path, srv, case, run, _, cpu = sys.argv[1:]
t = json.load(open(path))["ALL STATS"]["Totals"]
p = t.get("Percentile Latencies", {})
print(",".join(map(str, [srv, case, run, round(t["Ops/sec"]), p.get("p50.00", ""), p.get("p99.00", ""), p.get("p99.90", ""), cpu])))
PY
}

for s in "${SERVERS[@]}"; do
  log "$s: starting"
  start "$s" || continue
  t0=$(date +%s)
  mt "$s-prefill" --ratio=1:0 --key-pattern=P:P --key-minimum=1 --key-maximum="$KEYS" \
    --data-size=32 --pipeline=64 -t 4 -c 4 --requests=allkeys
  log "$s: prefill done, EXISTS first+last key = $(cli exists memtier-1 "memtier-$KEYS" 2>/dev/null), in $(( $(date +%s) - t0 )) s"
  for p in $PIPELINES; do
    c="GET:SET 10:1 32B P=$p"
    args=(--ratio=1:10 --data-size=32 --key-pattern=R:R --key-minimum=1 --key-maximum="$KEYS"
      --pipeline="$p" $CONNS --distinct-client-seed)
    mt "$s-P$p-warmup" --test-time="$WARMUP" "${args[@]}"
    for r in $(seq "$RUNS"); do
      a=$(cpu_secs); w0=$(python3 -c 'import time;print(time.time())')
      mt "$s-P$p-$r" --test-time="$TIME" "${args[@]}"
      b=$(cpu_secs); w1=$(python3 -c 'import time;print(time.time())')
      cpu=$(python3 -c "print(round(($b-$a)/($w1-$w0)*100))")
      row "$s" "$c" "$r" "$s-P$p-$r" "$cpu"
      log "$s $c run $r: $(tail -1 "$CSV" | cut -d, -f4-8)"
    done
  done
  stop
done
log "done: $CSV"
