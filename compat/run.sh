#!/usr/bin/env bash
# compat/run.sh <suite>: start a NameoKV server on a free port, run one
# client suite against it, stop the server. Suites: redis-py, celery, rq,
# pyredisrpc, ioredis, node-redis, bullmq, go-redis, jedis, sidekiq, all.
#
#   NAMEOKV_BIN   server binary (default: target/release/nameokv-server,
#                 built if missing)
#   NAMEOKV_PORT  port (default 6390)
set -euo pipefail
cd "$(dirname "$0")"
ROOT=$(cd .. && pwd)
BIN=${NAMEOKV_BIN:-$ROOT/target/release/nameokv-server}
PORT=${NAMEOKV_PORT:-6390}
export NAMEOKV_PORT=$PORT NAMEOKV_URL=redis://127.0.0.1:$PORT

if [ ! -x "$BIN" ]; then
  (cd "$ROOT" && cargo build --release --bin nameokv-server)
fi

suite() {
  case "$1" in
    redis-py)   (cd python && python -m pytest -q test_redis_py.py) ;;
    celery)     (cd python && python celery_e2e.py) ;;
    rq)         (cd python && python rq_e2e.py) ;;
    pyredisrpc) (cd python && python pyredisrpc_e2e.py) ;;
    ioredis)    (cd node && node ioredis.mjs) ;;
    node-redis) (cd node && node node-redis.mjs) ;;
    bullmq)     (cd node && node bullmq.mjs) ;;
    go-redis)   (cd go && go test -count=1 ./...) ;;
    jedis)      (cd java && mvn -q -B test) ;;
    sidekiq)    (cd ruby && bundle exec ruby sidekiq_e2e.rb) ;;
    *) echo "unknown suite: $1" >&2; return 2 ;;
  esac
}

if (exec 3<>/dev/tcp/127.0.0.1/$PORT) 2>/dev/null; then
  echo "port $PORT is already in use; set NAMEOKV_PORT" >&2; exit 1
fi
DATA=$(mktemp -d)
"$BIN" --port "$PORT" --dir "$DATA" --save "" >"$DATA/server.log" 2>&1 &
SERVER=$!
trap 'kill $SERVER 2>/dev/null; wait $SERVER 2>/dev/null; rm -rf "$DATA"' EXIT
for _ in $(seq 100); do
  (exec 3<>/dev/tcp/127.0.0.1/$PORT) 2>/dev/null && break
  sleep 0.05
done
if ! kill -0 $SERVER 2>/dev/null; then
  echo "server failed to start:"; cat "$DATA/server.log"; exit 1
fi

if [ "$1" = all ]; then
  set -- redis-py celery rq pyredisrpc ioredis node-redis bullmq go-redis jedis sidekiq
fi
fail=0
for s in "$@"; do
  echo "== $s"
  if ! suite "$s"; then
    echo "FAILED: $s"; fail=1
  fi
  if ! kill -0 $SERVER 2>/dev/null; then
    echo "server died during $s:"; cat "$DATA/server.log"; exit 1
  fi
  # Each suite starts from an empty server.
  printf '*1\r\n$8\r\nFLUSHALL\r\n' | (exec 3<>/dev/tcp/127.0.0.1/$PORT; cat >&3; head -c 5 <&3 >/dev/null)
done
exit $fail
