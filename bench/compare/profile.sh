#!/usr/bin/env bash
# Profiles one server under a memtier load with perf (from the builder image,
# so nothing is installed on the host) and writes reports to
# $ROOT/profiles/<variant>-<time>/: report-self.txt (self time by symbol),
# report-children.txt (inclusive), report-callers.txt (who calls the top
# symbols), report-dso.txt (self time by binary or vDSO, then symbol),
# memtier.log.
#
#   profile.sh <variant> <seconds> [memtier args...]
#   profile.sh nameokv-dev 10 --ratio=1:10 --pipeline=16 -t 10 -c 20
#   PRELOAD_SCRIPT='return 1' profile.sh nameokv-dev 10 --command='EVALSHA <sha> 0'
#
# Variants: nameokv nameokv-dev redis-io8 (pinned like run.sh: server on
# SERVER_CPUS, memtier on CLIENT_CPUS). The key space (1M keys, 32 B) is
# prefilled first.
set -euo pipefail
ROOT=${ROOT:-/opt/kvbench}
source "$ROOT/servers.env"
V=$1 SECS=$2; shift 2
SERVER_CPUS=${SERVER_CPUS:-0-7} CLIENT_CPUS=${CLIENT_CPUS:-8-15,24-31} PORT=${PORT:-6499}
OUT="$ROOT/profiles/$V-$(date +%F-%H%M%S)"
mkdir -p "$OUT"
case $V in
  nameokv) bin=$NAMEOKV_BIN; args=(--protected-mode no --save "" --appendonly no) ;;
  nameokv-dev) bin=$NAMEOKV_DEV_BIN; args=(--protected-mode no --save "" --appendonly no) ;;
  redis-io8) bin=$REDIS_DIR/bin/redis-server; args=(--protected-mode no --save "" --io-threads 8) ;;
  *) echo "unknown variant $V" >&2; exit 1 ;;
esac
taskset -c "$SERVER_CPUS" "$bin" --port "$PORT" --bind 127.0.0.1 "${args[@]}" >"$OUT/server.log" 2>&1 &
PID=$!
trap 'kill $PID 2>/dev/null; wait $PID 2>/dev/null || true' EXIT
for _ in $(seq 100); do [[ $("$REDIS_DIR/bin/redis-cli" -p "$PORT" ping 2>/dev/null) == PONG ]] && break; sleep 0.05; done
# A Lua script the load calls with EVALSHA (its SHA1 is the body's).
if [[ -n ${PRELOAD_SCRIPT:-} ]]; then
  echo "loaded script $("$REDIS_DIR/bin/redis-cli" -p "$PORT" script load "$PRELOAD_SCRIPT")"
fi
mt() { docker run --rm --network host --cpuset-cpus "$CLIENT_CPUS" "$MEMTIER_IMAGE" \
  -s 127.0.0.1 -p "$PORT" --protocol=redis --hide-histogram "$@"; }
mt --ratio=1:0 --key-pattern=P:P --key-minimum=1 --key-maximum=1000000 --data-size=32 \
  --pipeline=64 -t 8 -c 4 --requests=allkeys >/dev/null 2>&1
mt --test-time=$((SECS + 4)) --key-minimum=1 --key-maximum=1000000 --data-size=32 \
  --distinct-client-seed "$@" >"$OUT/memtier.log" 2>&1 &
MT=$!
sleep 2
t0=$(awk '{print $14 + $15}' "/proc/$PID/stat")
docker run --rm --privileged --pid=host -v "$ROOT:$ROOT" -v "$OUT:/out" kvbench-builder \
  perf record -q -F 999 -g -p "$PID" -o /out/perf.data -- sleep "$SECS" 2>/dev/null
t1=$(awk '{print $14 + $15}' "/proc/$PID/stat")
wait $MT || true
docker run --rm --privileged --pid=host -v "$ROOT:$ROOT" -v "$OUT:/out" kvbench-builder bash -c "
  perf report -i /out/perf.data --stdio --no-children --sort symbol --percent-limit 0.4 -g none 2>/dev/null \
    | grep -v '^$' > /out/report-self.txt
  perf report -i /out/perf.data --stdio --children --sort symbol --percent-limit 2 -g none 2>/dev/null \
    | grep -v '^$' > /out/report-children.txt
  perf report -i /out/perf.data --stdio --no-children --sort symbol --percent-limit 3 -g caller,0.5,callee,function,percent 2>/dev/null \
    | grep -v '^$' > /out/report-callers.txt
  perf report -i /out/perf.data --stdio --no-children --sort dso,symbol --percent-limit 0.4 -g none 2>/dev/null \
    | grep -v '^$' > /out/report-dso.txt
  perf annotate -i /out/perf.data --stdio --percent-limit 3 2>/dev/null > /out/report-annotate.txt
  rm /out/perf.data; chown -R $(id -u):$(id -g) /out"
echo "server CPU: $(( (t1 - t0) * 100 / $(getconf CLK_TCK) / SECS ))% of one core"
grep -E '^Totals' "$OUT/memtier.log" || tail -3 "$OUT/memtier.log"
echo "reports: $OUT"
