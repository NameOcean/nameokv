#!/usr/bin/env bash
# Benchmarks one or more servers the same way and prints Markdown tables
# (the numbers in docs/benchmarks.md come from here).
#
#   scripts/bench.sh name=/path/to/server [name=/path/to/server ...]
#
# Each server must take `--port N --save ""` (NameoKV and the reference
# server both do). Needs redis-benchmark and redis-cli on PATH. Each server
# runs alone, with persistence off, on port 6499.
set -euo pipefail

PORT=6499
N=${N:-1000000}          # requests per throughput test
KEYS=${KEYS:-1000000}    # key space for random keys
CLIENTS=${CLIENTS:-50}
THREADS=${THREADS:-4}     # benchmark client threads (one thread caps out first)
OUT=$(mktemp -d)

start() {
  "$1" --port $PORT --save "" >"$OUT/server.log" 2>&1 &
  PID=$!
  for _ in $(seq 100); do redis-cli -p $PORT ping >/dev/null 2>&1 && return; sleep 0.05; done
  echo "server $1 didn't start" >&2; cat "$OUT/server.log" >&2; exit 1
}

stop() {
  redis-cli -p $PORT shutdown nosave >/dev/null 2>&1 || kill $PID 2>/dev/null || true
  wait $PID 2>/dev/null || true
}

used_memory() {
  redis-cli -p $PORT info memory | tr -d '\r' | awk -F: '/^used_memory:/ {print $2}'
}

# bench <label> <pipeline> <tests>: one CSV row per test: label,test,rps,p50,p99,max
bench() {
  redis-benchmark -p $PORT -c $CLIENTS --threads $THREADS -n "$N" -r $KEYS -P "$2" -t "$3" --csv 2>/dev/null |
    tr -d '"' | awk -F, -v l="$1" -v p="$2" 'NR > 1 {
      printf "%s,%s%s,%s,%s,%s,%s\n", l, $1, (p > 1 ? " -P" p : ""), $2, $5, $7, $8 }'
}

for arg in "$@"; do
  name=${arg%%=*}; bin=${arg#*=}
  echo "== $name ($bin)" >&2

  start "$bin"
  redis-cli -p $PORT flushall >/dev/null
  bench "$name" 1 set,get,incr,lpush,rpop,sadd,hset,zadd,lrange_100,mset >>"$OUT/tput.csv"
  redis-cli -p $PORT flushall >/dev/null
  bench "$name" 16 set,get,incr,lpush,rpop,sadd,hset,zadd >>"$OUT/tput.csv"
  stop

  # Memory per key: 1M strings with short values, then 1M with 100 bytes.
  for size in 8 100; do
    start "$bin"
    m0=$(used_memory)
    redis-cli -p $PORT eval "local v = string.rep('x', $size)
      for i = 1, 1000000 do redis.call('set', 'key:' .. i, v) end return 1" 0 >/dev/null
    m1=$(used_memory)
    echo "$name,$size,$(( (m1 - m0) / 1000000 ))" >>"$OUT/mem.csv"
    stop
  done

  # Worst-case latency of a single client while the keyspace grows to 4M keys.
  start "$bin"
  redis-benchmark -p $PORT -c 1 -n 4000000 -r 1000000000 -t set --csv 2>/dev/null |
    tr -d '"' | awk -F, -v l="$name" 'NR > 1 { printf "%s,%s,%s,%s\n", l, $5, $7, $8 }' >>"$OUT/grow.csv"
  stop
done

echo
echo "### Throughput ($CLIENTS clients, $THREADS client threads, $N requests, random keys out of $KEYS)"
echo
echo "| Server | Test | Requests/s | p50 ms | p99 ms | max ms |"
echo "|---|---|---:|---:|---:|---:|"
sort -t, -k2,2 -s "$OUT/tput.csv" | awk -F, '{ printf "| %s | %s | %.0f | %s | %s | %s |\n", $1, $2, $3, $4, $5, $6 }'
echo
echo "### Memory per key (used_memory growth over 1M keys)"
echo
echo "| Server | Value size | Bytes per key |"
echo "|---|---:|---:|"
awk -F, '{ printf "| %s | %s B | %s |\n", $1, $2, $3 }' "$OUT/mem.csv"
echo
echo "### Latency while growing to 4M keys (1 client, SET)"
echo
echo "| Server | p50 ms | p99 ms | max ms |"
echo "|---|---:|---:|---:|"
awk -F, '{ printf "| %s | %s | %s | %s |\n", $1, $2, $3, $4 }' "$OUT/grow.csv"
rm -rf "$OUT"
