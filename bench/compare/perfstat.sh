#!/usr/bin/env bash
# Where a server spends its work under a memtier load, per request: cycles,
# instructions, context switches and system calls (perf stat), and which
# system calls (perf trace -s, in a second window: it slows the server, so
# use it for the mix, not the totals). perf comes from the builder image, so
# it also sees a server inside a container (garnet, keydb, kvrocks).
#
#   perfstat.sh <variant> <seconds> [memtier args...]
#   perfstat.sh garnet 10 --ratio=1:10 --pipeline=16 -t 10 -c 20
#
# Variants: nameokv nameokv-dev valkey-io8 garnet. Pinned like run.sh; 1M
# keys of 32 B prefilled. Output: $ROOT/profiles/stat-<variant>-<time>/.
set -euo pipefail
ROOT=${ROOT:-/opt/kvbench}
source "$ROOT/servers.env"
V=$1 SECS=$2; shift 2
SERVER_CPUS=${SERVER_CPUS:-0-7} CLIENT_CPUS=${CLIENT_CPUS:-8-15,24-31} PORT=${PORT:-6499} THREADS=${THREADS:-8}
OUT="$ROOT/profiles/stat-$V-$(date +%F-%H%M%S)"
mkdir -p "$OUT"
cli() { "$REDIS_DIR/bin/redis-cli" -p "$PORT" "$@"; }
common=(--port "$PORT" --bind 127.0.0.1)
case $V in
  nameokv|nameokv-dev)
    bin=$NAMEOKV_BIN; [[ $V == nameokv-dev ]] && bin=$NAMEOKV_DEV_BIN
    taskset -c "$SERVER_CPUS" "$bin" "${common[@]}" --protected-mode no --save "" --appendonly no >"$OUT/server.log" 2>&1 &
    PID=$!; STOP="kill $PID" ;;
  valkey-io8)
    taskset -c "$SERVER_CPUS" "$VALKEY_DIR/bin/valkey-server" "${common[@]}" --protected-mode no --save "" \
      --appendonly no --io-threads "$THREADS" >"$OUT/server.log" 2>&1 &
    PID=$!; STOP="kill $PID" ;;
  garnet)
    docker rm -f kvbench-server >/dev/null 2>&1 || true
    docker run -d --name kvbench-server --network host --cpuset-cpus "$SERVER_CPUS" "$GARNET_IMAGE" "${common[@]}" >/dev/null
    PID=$(docker inspect -f '{{.State.Pid}}' kvbench-server); STOP="docker rm -f kvbench-server" ;;
  *) echo "unknown variant $V" >&2; exit 1 ;;
esac
trap '$STOP >/dev/null 2>&1; wait 2>/dev/null || true' EXIT
for _ in $(seq 200); do [[ $(cli ping 2>/dev/null) == PONG ]] && break; sleep 0.05; done
echo "threads: $(ls /proc/$PID/task | wc -l)" >"$OUT/summary.txt"

mt() { docker run --rm --network host --cpuset-cpus "$CLIENT_CPUS" "$MEMTIER_IMAGE" \
  -s 127.0.0.1 -p "$PORT" --protocol=redis --hide-histogram "$@"; }
mt --ratio=1:0 --key-pattern=P:P --key-minimum=1 --key-maximum=1000000 --data-size=32 \
  --pipeline=64 -t 8 -c 4 --requests=allkeys >/dev/null 2>&1
perfd() { docker run --rm --privileged --pid=host -v "$OUT:/out" kvbench-builder "$@"; }

# Window 1: perf stat (low overhead) while memtier runs; ops from memtier's own total.
mt --test-time=$((SECS + 4)) --key-minimum=1 --key-maximum=1000000 --data-size=32 \
  --distinct-client-seed "$@" >"$OUT/memtier-stat.log" 2>&1 &
MT=$!
sleep 2
perfd perf stat -x, -o /out/stat.csv -p "$PID" \
  -e cycles,instructions,context-switches,cpu-migrations,raw_syscalls:sys_enter,task-clock -- sleep "$SECS" 2>/dev/null
wait $MT || true
# Window 2: syscall mix.
mt --test-time=$((SECS + 4)) --key-minimum=1 --key-maximum=1000000 --data-size=32 \
  --distinct-client-seed "$@" >"$OUT/memtier-trace.log" 2>&1 &
MT=$!
sleep 2
perfd bash -c "perf trace -s -p $PID -o /out/trace.txt -- sleep $SECS >/dev/null 2>&1; chown -R $(id -u):$(id -g) /out" || true
wait $MT || true

ops=$(awk '/^Totals/ {print $2}' "$OUT/memtier-stat.log")
python3 -I - "$OUT/stat.csv" "$ops" "$SECS" >>"$OUT/summary.txt" <<'PY'
import sys
path, ops, secs = sys.argv[1], float(sys.argv[2]), float(sys.argv[3])
n = ops * secs
print(f"ops/s (memtier): {ops:,.0f}")
for line in open(path):
    f = line.strip().split(",")
    if len(f) < 3 or not f[0].replace(".", "").isdigit():
        continue
    v, name = float(f[0]), f[2]
    if name == "task-clock":
        print(f"cores busy: {v / 1000 / secs:.2f}   CPU ns per request: {v * 1e6 / n:.0f}")
    else:
        print(f"{name} per request: {v / n:.3f}")
PY
# Top system calls by count, summed over threads.
python3 -I - "$OUT/trace.txt" >>"$OUT/summary.txt" <<'PY' || true
import re, sys, collections
c = collections.Counter()
for line in open(sys.argv[1]):
    m = re.match(r"\s+(\w+)\s+(\d+)\s+\d+\s", line)
    if m and m.group(1) not in ("syscall",):
        c[m.group(1)] += int(m.group(2))
tot = sum(c.values()) or 1
print("syscall mix (perf trace window):", ", ".join(f"{k} {v * 100 / tot:.0f}%" for k, v in c.most_common(6)))
PY
cat "$OUT/summary.txt"
echo "reports: $OUT"
