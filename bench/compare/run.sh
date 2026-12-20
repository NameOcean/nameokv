#!/usr/bin/env bash
# Runs one workload of the comparative benchmark against each server and
# appends CSV rows to $ROOT/results/<date>/<workload>.csv (raw memtier JSON
# under raw/, machine state in <workload>.meta).
#
#   run.sh <workload> [server ...]
#
# Workloads: getset rate types multi memory aof startup notify  (see README.md)
# Servers:   redis redis-io8 valkey valkey-io8 dragonfly nameokv  (default: all)
#            opt-in: sabledb (RocksDB on /dev/shm, WAL off), pika (RocksDB on
#            /dev/shm), keydb kvrocks garnet (official images, --network host)
#
# Each server runs alone, pinned to SERVER_CPUS; memtier runs in Docker
# (--network host) pinned to CLIENT_CPUS. On hizir the two CCDs are CPUs
# 0-7,16-23 and 8-15,24-31, so the server gets eight cores of CCD 0 and the
# client all of CCD 1.
#
# Environment (defaults in brackets): RUNS [3] TIME [60] WARMUP [10]
# SERVER_CPUS [0-7] CLIENT_CPUS [8-15,24-31] THREADS [8] PORT [6499]
# QUICK=1 shrinks every workload to a smoke test (1 run of 5 s, small key
# spaces). ALLOW_BUSY=1 runs although a VM is up or the load is high.
set -euo pipefail

ROOT=${ROOT:-/opt/kvbench}
source "$ROOT/servers.env"

WORKLOAD=${1:?usage: run.sh <workload> [server ...]}
shift
SERVERS=("$@")
[[ ${#SERVERS[@]} -gt 0 ]] || SERVERS=(redis redis-io8 valkey valkey-io8 dragonfly nameokv)

RUNS=${RUNS:-3}
TIME=${TIME:-60}
WARMUP=${WARMUP:-10}
SERVER_CPUS=${SERVER_CPUS:-0-7}
CLIENT_CPUS=${CLIENT_CPUS:-8-15,24-31}
THREADS=${THREADS:-8}
PORT=${PORT:-6499}
KEYS_SMALL=1000000
KEYS_LARGE=10000000
STARTUP_KEYS=20000000
if [[ ${QUICK:-} == 1 ]]; then
  RUNS=1 TIME=5 WARMUP=1 KEYS_SMALL=10000 KEYS_LARGE=100000 STARTUP_KEYS=200000
fi

DATE=${DATE:-$(date +%F)}
OUT="$ROOT/results/$DATE${QUICK:+-quick}"
RAW="$OUT/raw"
DATA="$ROOT/data"
CSV="$OUT/$WORKLOAD.csv"
mkdir -p "$RAW" "$DATA"
[[ -f $CSV ]] || echo "workload,server,case,run,ops_sec,p50_ms,p99_ms,p999_ms,max_ms,server_cpu_pct,client_cpu_pct,value,unit" >"$CSV"
CLI="$REDIS_DIR/bin/redis-cli"
cli() { "$CLI" -p "$PORT" "$@"; }
log() { echo "[$(date +%T)] $*" >&2; }

# --- machine state -----------------------------------------------------------

busy_check() {
  # The previous workload of a chain leaves the load average high for a
  # minute or two, so wait up to 5 minutes for it to drop below 4.
  local vms load end=$((SECONDS + 300))
  [[ ${ALLOW_BUSY:-} == 1 ]] && return 0
  while :; do
    vms=$(pgrep -a qemu-system || true)
    load=$(cut -d' ' -f1 /proc/loadavg)
    [[ -z $vms && ${load%.*} -lt 4 ]] && return 0
    if [[ -n $vms ]] || ((SECONDS >= end)); then
      echo "machine is busy (load $load${vms:+, a VM is running}); stop it or set ALLOW_BUSY=1" >&2
      exit 1
    fi
    sleep 10
  done
}

GOV_SAVED=()
set_governor() {
  local p
  for p in /sys/devices/system/cpu/cpufreq/policy*; do
    GOV_SAVED+=("$p:$(cat "$p/scaling_governor"):$(cat "$p/energy_performance_preference" 2>/dev/null || echo -)")
    echo performance | sudo tee "$p/scaling_governor" >/dev/null
  done
}
restore_governor() {
  local e p g epp
  for e in "${GOV_SAVED[@]}"; do
    IFS=: read -r p g epp <<<"$e"
    echo "$g" | sudo tee "$p/scaling_governor" >/dev/null
    [[ $epp == - ]] || echo "$epp" | sudo tee "$p/energy_performance_preference" >/dev/null 2>&1 || true
  done
}

write_meta() {
  {
    echo "== $1 $(date -u +%FT%TZ)"
    cat "$ROOT/manifest.txt"
    echo "env: RUNS=$RUNS TIME=$TIME WARMUP=$WARMUP SERVER_CPUS=$SERVER_CPUS CLIENT_CPUS=$CLIENT_CPUS THREADS=$THREADS QUICK=${QUICK:-0}"
    echo "servers: ${SERVERS[*]}"
    echo "loadavg: $(cat /proc/loadavg)"
    echo "governor: $(cat /sys/devices/system/cpu/cpufreq/policy0/scaling_governor)"
    echo "top cpu:"; ps -eo pcpu,rss,comm --sort=-pcpu | head -6
  } >>"$OUT/$WORKLOAD.meta"
}

# --- servers -------------------------------------------------------------------

SERVER_PID=
start_server() { # start_server <variant> <dir> [extra args...]
  local v=$1 dir=$2; shift 2
  mkdir -p "$dir"
  local common=(--port "$PORT" --bind 127.0.0.1 --dir "$dir")
  local cmd
  case $v in
    redis|redis-io8|valkey|valkey-io8)
      local base=${v%-io8} io=1
      [[ $v == *-io8 ]] && io=$THREADS
      cmd=("$( [[ $base == redis ]] && echo "$REDIS_DIR/bin/redis-server" || echo "$VALKEY_DIR/bin/valkey-server")"
        "${common[@]}" --protected-mode no --save "" --appendonly no --io-threads "$io"
        --enable-debug-command local "$@") ;;
    dragonfly)
      cmd=("$DRAGONFLY_BIN" "${common[@]}" --proactor_threads="$THREADS" --dbfilename=
        --version_check=false --logtostderr "$@") ;;
    sabledb)
      # Configured by its ini, not flags: upstream server.ini with our port,
      # $THREADS workers, and the closest to "persistence off" it has: the
      # RocksDB directory on tmpfs (README's own advice) and the WAL disabled.
      # A fresh database per start.
      local db=/dev/shm/kvbench-sabledb ini="$dir/sabledb.ini"
      rm -rf "$db"
      sed -e "s|^public_address = .*|public_address = 127.0.0.1:$PORT|" \
        -e "s|^private_address = .*|private_address = 127.0.0.1:$((PORT + 1000))|" \
        -e "s|^workers = .*|workers = $THREADS|" -e "s|^log_level = .*|log_level = warn|" \
        -e "s|^db_path = .*|db_path = \"$db\"|" -e "s|^config_dir = .*|config_dir = \"$dir\"|" \
        -e "s|^disable_wal = .*|disable_wal = true|" \
        "$(dirname "${SABLEDB_BIN:?rerun fab bench-setup}")/server.ini" >"$ini"
      cmd=("$SABLEDB_BIN" "$ini" "$@") ;;
    pika)
      # RocksDB-backed like SableDB: its directories on tmpfs, a fresh one per start.
      local pd=/dev/shm/kvbench-pika
      rm -rf "$pd"; mkdir -p "$pd"
      sed -e "s|^port .*|port : $PORT|" -e "s|^thread-num .*|thread-num : $THREADS|" \
        -e "s|^db-path .*|db-path : $pd/db/|" -e "s|^log-path .*|log-path : $pd/log/|" \
        -e "s|^dump-path .*|dump-path : $pd/dump/|" -e "s|^db-sync-path .*|db-sync-path : $pd/dbsync/|" \
        -e "s|^pidfile .*|pidfile : $pd/pika.pid|" -e "s|^daemonize .*|daemonize : no|" \
        "$(dirname "${PIKA_BIN:?rerun fab bench-setup}")/../conf/pika.conf" >"$dir/pika.conf"
      cmd=("$PIKA_BIN" -c "$dir/pika.conf" "$@") ;;
    keydb|kvrocks|garnet)
      # Official images: the container gets the server CPUs, host networking,
      # and a throwaway filesystem (data dir inside the container).
      local img args
      case $v in
        keydb) img=$KEYDB_IMAGE; args=(keydb-server --port "$PORT" --bind 127.0.0.1 --protected-mode no
          --save "" --appendonly no --server-threads "$THREADS") ;;
        kvrocks) img=$KVROCKS_IMAGE; args=(--port "$PORT" --bind 127.0.0.1 --workers "$THREADS"
          --rocksdb.write_options.disable_wal yes) ;;
        garnet) img=$GARNET_IMAGE; args=(--port "$PORT" --bind 127.0.0.1) ;;
      esac
      docker rm -f kvbench-server >/dev/null 2>&1 || true
      docker run -d --name kvbench-server --network host --cpuset-cpus "$SERVER_CPUS" \
        "${img:?rerun fab bench-setup}" "${args[@]}" "$@" >/dev/null
      SERVER_PID=$(docker inspect -f '{{.State.Pid}}' kvbench-server)
      SERVER_DOCKER=1
      wait_ready "${READY_TIMEOUT:-120}" || { echo "$v did not start:" >&2; docker logs --tail 20 kvbench-server >&2; return 1; }
      return 0 ;;
    nameokv|nameokv-dev)
      # Tokio sizes its worker pool from the CPU affinity mask (taskset).
      # nameokv-dev is the build of `fab bench-build` (work in progress).
      local nk=$NAMEOKV_BIN
      [[ $v == nameokv-dev ]] && nk=${NAMEOKV_DEV_BIN:?run fab bench-build first}
      cmd=("$nk" "${common[@]}" --protected-mode no --save "" --appendonly no "$@") ;;
    *) echo "unknown server $v" >&2; exit 1 ;;
  esac
  taskset -c "$SERVER_CPUS" "${cmd[@]}" >"$OUT/server-$v.log" 2>&1 &
  SERVER_PID=$!
  wait_ready "${READY_TIMEOUT:-120}" || { echo "$v did not start:" >&2; tail -20 "$OUT/server-$v.log" >&2; return 1; }
}

wait_ready() { # wait_ready <seconds>: until PING answers PONG (not LOADING)
  local end=$((SECONDS + $1))
  while ((SECONDS < end)); do
    [[ $(cli ping 2>/dev/null) == PONG ]] && return 0
    [[ -e /proc/$SERVER_PID ]] || return 1   # not kill -0: a container's server runs as another user
    sleep 0.02
  done
  return 1
}

SERVER_DOCKER=
stop_server() {
  [[ -n $SERVER_PID ]] || return 0
  if [[ -n $SERVER_DOCKER ]]; then
    docker logs kvbench-server >"$OUT/server-$CUR.log" 2>&1 || true
    docker rm -f kvbench-server >/dev/null 2>&1 || true
    SERVER_PID= SERVER_DOCKER=
    return 0
  fi
  kill "$SERVER_PID" 2>/dev/null || true
  for _ in $(seq 100); do kill -0 "$SERVER_PID" 2>/dev/null || break; sleep 0.1; done
  kill -9 "$SERVER_PID" 2>/dev/null || true
  wait "$SERVER_PID" 2>/dev/null || true
  SERVER_PID=
}

cpu_ticks() { awk '{print $14 + $15}' "/proc/$SERVER_PID/stat"; }
rss_bytes() { awk '/^VmRSS:/ {print $2 * 1024}' "/proc/$SERVER_PID/status"; }
used_memory() { cli info memory | tr -d '\r' | awk -F: '/^used_memory:/ {print $2}'; }
dbsize() { cli dbsize | tr -d '\r'; }

cleanup() { stop_server; restore_governor; }
trap cleanup EXIT

# --- load generator ----------------------------------------------------------

client_layout() { # client_layout <connections>: "-t T -c C" with T*C = connections
  local n=$1 t
  for t in 16 10 8 5 4 2 1; do
    if ((n % t == 0 && n / t >= 1)); then echo "-t $t -c $((n / t))"; return; fi
  done
}

# memtier <name> [args...]: runs memtier_benchmark, leaves JSON in $RAW/<name>.json,
# sets MT_CLIENT_CPU (percent of CLIENT_CPUS) and MT_SERVER_CPU (percent of one core).
memtier() {
  local name=$1; shift
  local ncpu t0 t1 w0 w1 times
  ncpu=$(taskset -c "$CLIENT_CPUS" nproc)
  t0=$(cpu_ticks); w0=$(date +%s.%N)
  times=$(docker run --rm --network host --cpuset-cpus "$CLIENT_CPUS" -v "$RAW:/out" \
    --entrypoint bash "$MEMTIER_IMAGE" -c \
    'n=$1; shift; memtier_benchmark "$@" >"/out/$n.log" 2>&1; rc=$?; times >"/out/$n.times"; tail -1 "/out/$n.times"; exit $rc' _ "$name" \
    -s 127.0.0.1 -p "$PORT" --protocol=redis --hide-histogram \
    --print-percentiles=50,99,99.9,100 --json-out-file="/out/$name.json" "$@" \
    2>&1) || { echo "memtier failed ($name):" >&2; tail -20 "$RAW/$name.log" >&2 || true; echo "$times" >&2; exit 1; }
  # `times` (not in a pipe: a subshell has no children) printed "<user>m<sec>s <sys>m<sec>s" for the memtier process.
  t1=$(cpu_ticks); w1=$(date +%s.%N)
  MT_SERVER_CPU=$(awk -v a="$t0" -v b="$t1" -v w0="$w0" -v w1="$w1" -v hz="$(getconf CLK_TCK)" \
    'BEGIN { printf "%.0f", (b - a) / hz / (w1 - w0) * 100 }')
  MT_CLIENT_CPU=$(echo "$times" | awk -v n="$ncpu" -v w0="$w0" -v w1="$w1" '
    function s(x,  m) { split(x, m, /[ms]/); return m[1] * 60 + m[2] }
    { printf "%.0f", (s($1) + s($2)) / (w1 - w0) / n * 100 }')
}

# row <case> <run> <json>: one CSV row from a memtier JSON file.
row() {
  python3 -I - "$RAW/$3.json" "$WORKLOAD" "$CUR" "$1" "$2" "$MT_SERVER_CPU" "$MT_CLIENT_CPU" >>"$CSV" <<'PY'
import json, sys
path, wl, srv, case, run, scpu, ccpu = sys.argv[1:]
t = json.load(open(path))["ALL STATS"]["Totals"]
p = t.get("Percentile Latencies", {})
def g(*keys):
    for k in keys:
        if k in p: return p[k]
    return ""
print(",".join(map(str, [wl, srv, case, run, round(t["Ops/sec"]),
    g("p50.00"), g("p99.00"), g("p99.90"), g("p100.00") or t.get("Max Latency", ""),
    scpu, ccpu, "", ""])))
PY
  if ((MT_CLIENT_CPU > 80)); then log "WARNING: client CPU $MT_CLIENT_CPU% in $CUR $1: the client may be the bottleneck"; fi
}

# measure <case> [memtier args...]: warm-up, then RUNS timed runs, one row each.
measure() {
  local c=$1; shift
  local tag="$WORKLOAD-$CUR-${c//[^a-zA-Z0-9]/_}"
  memtier "$tag-warmup" --test-time="$WARMUP" "$@"
  for r in $(seq "$RUNS"); do
    memtier "$tag-$r" --test-time="$TIME" "$@"
    row "$c" "$r" "$tag-$r"
    log "$CUR $c run $r: $(tail -1 "$CSV" | cut -d, -f5-11)"
  done
}

prefill() { # prefill <keys> <size>: every key 1..keys set once
  memtier "$WORKLOAD-$CUR-prefill" --ratio=1:0 --key-pattern=P:P --key-minimum=1 --key-maximum="$1" \
    --data-size="$2" --pipeline=64 -t 8 -c 4 --requests=allkeys
  log "$CUR prefilled $(dbsize) keys"
}

valrow() { # valrow <case> <run> <value> <unit>
  echo "$WORKLOAD,$CUR,$1,$2,,,,,,,,$3,$4" >>"$CSV"
  log "$CUR $1 run $2: $3 $4"
}

# --- workloads -----------------------------------------------------------------

getset() {
  local sizes=(${SIZES:-32 1024}) keyspaces=(${KEYSPACES:-$KEYS_SMALL $KEYS_LARGE})
  local ratios=(${RATIOS:-1:10 1:1}) pipelines=(${PIPELINES:-1 16}) conns=(${CONNS:-50 200 1000})
  local size keys ratio p n
  for size in "${sizes[@]}"; do for keys in "${keyspaces[@]}"; do
    # 1 KB values times 10M keys is ~13 GB per server: more than hizir has free.
    [[ $size -gt 100 && $keys -gt $KEYS_SMALL ]] && continue
    start_server "$CUR" "$DATA/$CUR"
    prefill "$keys" "$size"
    for ratio in "${ratios[@]}"; do for p in "${pipelines[@]}"; do for n in "${conns[@]}"; do
      measure "set:get=$ratio size=$size keys=$keys P=$p conns=$n" \
        --ratio="$ratio" --data-size="$size" --key-pattern=R:R --key-minimum=1 --key-maximum="$keys" \
        --pipeline="$p" $(client_layout "$n") --distinct-client-seed
    done; done; done
    stop_server
  done; done
}

rate() {
  # Each server's own unpipelined peak (GET:SET 10:1, 32 B, 1M keys, 200
  # connections), then fixed-rate runs at 50% and 80% of it.
  local n=200 peak frac per
  start_server "$CUR" "$DATA/$CUR"
  prefill "$KEYS_SMALL" 32
  local args=(--ratio=1:10 --data-size=32 --key-pattern=R:R --key-minimum=1 --key-maximum="$KEYS_SMALL"
    $(client_layout $n) --distinct-client-seed)
  memtier "rate-$CUR-peak" --test-time="$TIME" "${args[@]}"
  row "peak" 1 "rate-$CUR-peak"
  peak=$(tail -1 "$CSV" | cut -d, -f5)
  for frac in 50 80; do
    per=$(( (peak * frac / 100 + n - 1) / n ))
    measure "rate=${frac}% of peak ($((per * n)) ops/s)" "${args[@]}" --rate-limiting="$per"
  done
  stop_server
}

types() {
  local q='--command-key-pattern=R'
  local p sha
  for p in ${PIPELINES:-1 16}; do
    local base=(--key-prefix= --key-minimum=1 --key-maximum="$KEYS_SMALL" --data-size=32
      --pipeline="$p" $(client_layout 200) --distinct-client-seed)
    # Queue: LPUSH + RPOP on 1000 lists.
    start_server "$CUR" "$DATA/$CUR"
    measure "queue LPUSH+RPOP P=$p" "${base[@]}" --key-maximum=1000 \
      --command="LPUSH __key__ __data__" $q --command="RPOP __key__" $q
    stop_server
    # Hash: HSET + HGET, one field per key, 1M keys.
    start_server "$CUR" "$DATA/$CUR"
    measure "hash HSET+HGET P=$p" "${base[@]}" \
      --command="HSET __key__ f __data__" $q --command="HGET __key__ f" $q
    stop_server
    # Sorted set: one key growing to 1M members (a leaderboard), ZADD + ZRANGEBYSCORE.
    start_server "$CUR" "$DATA/$CUR"
    measure "zset ZADD+ZRANGEBYSCORE (1 key) P=$p" "${base[@]}" \
      --command="ZADD z __key__ __key__" $q --command="ZRANGEBYSCORE z __key__ +inf LIMIT 0 10" $q
    stop_server
    # Set: one key growing to 1M members, SADD + SISMEMBER.
    start_server "$CUR" "$DATA/$CUR"
    measure "set SADD+SISMEMBER (1 key) P=$p" "${base[@]}" \
      --command="SADD s __key__" $q --command="SISMEMBER s __key__" $q
    stop_server
    # MSET of 10 keys.
    start_server "$CUR" "$DATA/$CUR"
    local mset="MSET" i
    for i in $(seq 10); do mset+=" __key__ __data__"; done
    measure "MSET 10 keys P=$p" "${base[@]}" --command="$mset" $q
    stop_server
    # Rate limiter: EVALSHA doing INCR + EXPIRE.
    start_server "$CUR" "$DATA/$CUR"
    sha=$(cli script load "local v = redis.call('INCR', KEYS[1]) if v == 1 then redis.call('EXPIRE', KEYS[1], 60) end return v" | tr -d '\r')
    measure "EVALSHA INCR+EXPIRE P=$p" "${base[@]}" --command="EVALSHA $sha 1 __key__" $q
    stop_server
  done
}

multi() {
  # MULTI + 5 commands + EXEC per transaction. memtier sends the commands of
  # one connection in order, so each MULTI is followed by its own commands.
  # ops/s counts every command; the transaction rate is a seventh of it.
  local p q='--command-key-pattern=R'
  for p in ${PIPELINES:-1 16}; do
    start_server "$CUR" "$DATA/$CUR"
    measure "MULTI 5 cmds EXEC P=$p" --key-prefix= --key-minimum=1 --key-maximum="$KEYS_SMALL" \
      --data-size=32 --pipeline="$p" $(client_layout 200) --distinct-client-seed \
      --command="MULTI" --command="INCR __key__" $q --command="INCR __key__" $q \
      --command="SET __key__ __data__" $q --command="GET __key__" $q \
      --command="EXPIRE __key__ 60" $q --command="EXEC"
    # Check that transactions ran as transactions: EXEC calls, and no errors.
    local stats
    stats=$(cli info commandstats | tr -d '\r' | grep -E '^cmdstat_(exec|multi):' | tr '\n' ' ')
    log "$CUR P=$p $stats"
    echo "# $CUR P=$p $stats" >>"$OUT/$WORKLOAD.meta"
    stop_server
  done
}

memory() {
  local r rss0 um0
  for r in $(seq "$RUNS"); do
    start_server "$CUR" "$DATA/$CUR"
    rss0=$(rss_bytes); um0=$(used_memory)
    prefill "$KEYS_LARGE" 32
    valrow "strings 32 B rss" "$r" $(( ($(rss_bytes) - rss0) / $(dbsize) )) bytes/key
    valrow "strings 32 B used_memory" "$r" $(( ($(used_memory) - um0) / $(dbsize) )) bytes/key
    stop_server

    # The same with a TTL on every key (a cache): what the expiry index
    # costs.
    start_server "$CUR" "$DATA/$CUR"
    rss0=$(rss_bytes); um0=$(used_memory)
    memtier "memory-$CUR-ttl" --key-minimum=1 --key-maximum="$KEYS_LARGE" --data-size=32 \
      --command="SET __key__ __data__ EX 86400" --command-key-pattern=P --pipeline=64 -t 8 -c 4 \
      --requests=allkeys
    valrow "strings 32 B EX rss" "$r" $(( ($(rss_bytes) - rss0) / $(dbsize) )) bytes/key
    valrow "strings 32 B EX used_memory" "$r" $(( ($(used_memory) - um0) / $(dbsize) )) bytes/key
    stop_server

    start_server "$CUR" "$DATA/$CUR"
    rss0=$(rss_bytes); um0=$(used_memory)
    local h="HSET __key__" i
    for i in $(seq 0 9); do h+=" f$i __data__"; done
    memtier "memory-$CUR-hash" --key-minimum=1 --key-maximum="$KEYS_SMALL" --data-size=32 \
      --command="$h" --command-key-pattern=P --pipeline=64 -t 8 -c 4 --requests=allkeys
    valrow "hashes 10x32 B rss" "$r" $(( ($(rss_bytes) - rss0) / $(dbsize) )) bytes/key
    valrow "hashes 10x32 B used_memory" "$r" $(( ($(used_memory) - um0) / $(dbsize) )) bytes/key
    valrow "hashes keys loaded" "$r" "$(dbsize)" keys
    stop_server

    # Sets and sorted sets of 10 members of 32 B (the same names in every
    # key; each key still holds its own copy), and sets of 10 integers.
    local kind cmd
    for kind in sets intsets zsets; do
      start_server "$CUR" "$DATA/$CUR"
      rss0=$(rss_bytes); um0=$(used_memory)
      case $kind in
        sets) cmd="SADD __key__"; for i in $(seq 0 9); do cmd+=" member-$i-$(printf 'x%.0s' {1..23})"; done ;;
        intsets) cmd="SADD __key__"; for i in $(seq 0 9); do cmd+=" $((i * 1000 + 70000))"; done ;;
        zsets) cmd="ZADD __key__"; for i in $(seq 0 9); do cmd+=" $((i * 7)) member-$i-$(printf 'x%.0s' {1..23})"; done ;;
      esac
      memtier "memory-$CUR-$kind" --key-minimum=1 --key-maximum="$KEYS_SMALL" \
        --command="$cmd" --command-key-pattern=P --pipeline=64 -t 8 -c 4 --requests=allkeys
      valrow "$kind of 10 rss" "$r" $(( ($(rss_bytes) - rss0) / $(dbsize) )) bytes/key
      valrow "$kind of 10 used_memory" "$r" $(( ($(used_memory) - um0) / $(dbsize) )) bytes/key
      stop_server
    done
  done
}

aof() {
  if [[ $CUR == dragonfly ]]; then valrow "n/a: no AOF" 0 "" ""; return; fi
  local extra=(--appendonly yes --appendfsync everysec) p n
  for p in ${PIPELINES:-1 16}; do for n in ${CONNS:-50 200}; do
    rm -rf "${DATA:?}/${CUR:?}"
    start_server "$CUR" "$DATA/$CUR" "${extra[@]}"
    measure "SET AOF everysec size=32 P=$p conns=$n" --ratio=1:0 --data-size=32 --key-pattern=R:R \
      --key-minimum=1 --key-maximum="$KEYS_SMALL" --pipeline="$p" $(client_layout "$n") --distinct-client-seed
    stop_server
    rm -rf "${DATA:?}/${CUR:?}"
  done; done
}

startup() {
  # One RDB loaded by every server with a warm page cache; time from exec to
  # the first PONG, then the time SAVE takes to write it back. NameoKV writes it (RDB 11, memtier-filled, 100 B values):
  # Redis 8.12 writes RDB 17, which Valkey 9.2 and NameoKV can't read.
  local rdb="$DATA/startup-nameokv-$STARTUP_KEYS.rdb"
  if [[ ! -f $rdb ]]; then
    local keep=$CUR; CUR=gen
    start_server nameokv "$DATA/gen"
    prefill "$STARTUP_KEYS" 100
    cli save >/dev/null
    stop_server
    mv "$DATA/gen/dump.rdb" "$rdb"; rm -rf "$DATA/gen"; CUR=$keep
  fi
  echo "# startup RDB: $(head -c 9 "$rdb"), $(stat -c %s "$rdb") bytes" >>"$OUT/$WORKLOAD.meta"
  cat "$rdb" >/dev/null
  local r t0 extra
  case $CUR in
    dragonfly) extra=(--dbfilename=dump --nodf_snapshot_format) ;;
    *) extra=(--dbfilename dump.rdb) ;;
  esac
  for r in $(seq "$RUNS"); do
    rm -rf "${DATA:?}/${CUR:?}"; mkdir -p "$DATA/$CUR"; ln "$rdb" "$DATA/$CUR/dump.rdb"
    t0=$(date +%s.%N)
    if ! READY_TIMEOUT=900 start_server "$CUR" "$DATA/$CUR" "${extra[@]}"; then
      stop_server; valrow "load failed" "$r" "" ""; continue
    fi
    valrow "load $(( $(stat -c %s "$rdb") / 1000000 )) MB RDB with $STARTUP_KEYS keys" "$r" \
      "$(awk -v a="$t0" -v b="$(date +%s.%N)" 'BEGIN { printf "%.2f", b - a }')" seconds
    valrow "keys after load" "$r" "$(dbsize)" keys
    # Then SAVE the same data back (a temp file renamed over the hard
    # link, so the shared RDB stays as it is); fsync included.
    t0=$(date +%s.%N)
    cli save >/dev/null
    valrow "SAVE $STARTUP_KEYS keys" "$r" \
      "$(awk -v a="$t0" -v b="$(date +%s.%N)" 'BEGIN { printf "%.2f", b - a }')" seconds
    stop_server
  done
  rm -rf "${DATA:?}/${CUR:?}"
}

notify() {
  # Keyspace notifications: GET:SET 10:1 (32 B, 1M keys, 200 connections)
  # with notify-keyspace-events off, then KEA with one subscriber: to
  # expiry events only (a typical consumer; nothing expires here, so it
  # receives nothing), and to every event (each SET sends two messages).
  # NOTIFY_SUBS picks the cases; RATE (ops/s in all) runs at a fixed rate,
  # to compare servers at the same load. Servers before keyspace
  # notifications (NameoKV 0.1.1) get only `off`.
  if [[ $CUR == dragonfly ]]; then valrow "n/a: only Ex notifications" 0 "" ""; return; fi
  local p sub pattern sub_pid t0 lines
  local rate=()
  [[ -n ${RATE:-} ]] && rate=(--rate-limiting=$(( (RATE + 199) / 200 )))
  for p in ${PIPELINES:-1 16}; do for sub in ${NOTIFY_SUBS:-off expired all}; do
    if [[ $sub != off && $CUR == nameokv ]] && "$NAMEOKV_BIN" --version | grep -q ' 0\.1\.[01] '; then
      valrow "n/a: no keyspace notifications before 0.1.2" 0 "" ""; continue
    fi
    local extra=()
    [[ $sub == off ]] || extra=(--notify-keyspace-events KEA)
    start_server "$CUR" "$DATA/$CUR" "${extra[@]}"
    prefill "$KEYS_SMALL" 32
    sub_pid=
    if [[ $sub != off ]]; then
      pattern='__keyevent@*__:expired'
      [[ $sub == all ]] && pattern='__key*__:*'
      # redis-cli prints a message as four lines; only the count is kept.
      taskset -c "$CLIENT_CPUS" "$CLI" -p "$PORT" psubscribe "$pattern" \
        | wc -l >"$RAW/notify-$CUR-$sub-P$p.lines" &
      sub_pid=$!
      sleep 0.5
    fi
    t0=$(date +%s.%N)
    measure "set:get=1:10 notify=$sub P=$p${RATE:+ rate=$RATE}" --ratio=1:10 --data-size=32 --key-pattern=R:R \
      --key-minimum=1 --key-maximum="$KEYS_SMALL" --pipeline="$p" $(client_layout 200) --distinct-client-seed "${rate[@]}"
    if [[ -n $sub_pid ]]; then
      # Still subscribed after the run, or dropped as a slow subscriber?
      valrow "subscriber connected after notify=$sub P=$p" 1 "$(cli pubsub numpat | tr -d '\r')" patterns
    fi
    stop_server
    if [[ -n $sub_pid ]]; then
      wait "$sub_pid" 2>/dev/null || true
      lines=$(cat "$RAW/notify-$CUR-$sub-P$p.lines")
      valrow "messages received notify=$sub P=$p" 1 \
        "$(awk -v l="$lines" -v a="$t0" -v b="$(date +%s.%N)" 'BEGIN { printf "%.0f", (l - 3) / 4 / (b - a) }')" msgs/s
    fi
  done; done
}

case $WORKLOAD in
  getset|rate|types|multi|memory|aof|startup|notify) ;;
  *) echo "unknown workload $WORKLOAD" >&2; exit 1 ;;
esac

busy_check
set_governor
write_meta start
for CUR in "${SERVERS[@]}"; do
  log "== $WORKLOAD: $CUR"
  "$WORKLOAD"
done
write_meta end
log "done: $CSV"
