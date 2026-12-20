#!/usr/bin/env bash
# Installs the servers and the load generator for the comparative benchmark
# into $ROOT (default /opt/kvbench), nothing system-wide:
#
#   $ROOT/redis-<v>/bin      redis-server, redis-cli, redis-benchmark (built from the tarball)
#   $ROOT/valkey-<v>/bin     valkey-server, valkey-cli, valkey-benchmark
#   $ROOT/dragonfly-<v>/bin  dragonfly (release binary)
#   $ROOT/sabledb-<sha>/bin  sabledb + server.ini (built from source in a rust container)
#   $ROOT/nameokv-<sha>/bin  nameokv-server (static musl release build)
#   memtier_benchmark        Docker image pinned by digest (run with --network host)
#   $ROOT/servers.env        the binary paths run.sh uses
#   $ROOT/manifest.txt       versions, commits, hashes, machine facts
#
# Run through `fab bench-setup`, which ships this directory and the NameoKV
# binary first. Safe to rerun: finished installs are kept.
#
#   setup.sh <nameokv-server binary> <nameokv commit>
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=${ROOT:-/opt/kvbench}
NAMEOKV_BIN=$1
NAMEOKV_COMMIT=$2
# shellcheck source=versions.env
source "$HERE/versions.env"

JOBS=$(nproc)
mkdir -p "$ROOT/src"

fetch() { # fetch <url> <sha256> <file>
  local f="$ROOT/src/$3"
  if [[ ! -f $f ]] || ! echo "$2  $f" | sha256sum -c --quiet - 2>/dev/null; then
    curl -fsSL --retry 3 -o "$f.part" "$1"
    echo "$2  $f.part" | sha256sum -c --quiet - || { echo "checksum mismatch: $1" >&2; rm -f "$f.part"; exit 1; }
    mv "$f.part" "$f"
  fi
}

build_redislike() { # build_redislike <name> <version> <url> <sha256>
  local name=$1 v=$2 dest="$ROOT/$1-$2"
  if [[ -x $dest/bin/$name-server ]]; then echo "$name $v: already installed"; return; fi
  fetch "$3" "$4" "$name-$v.tar.gz"
  rm -rf "$ROOT/src/$name-$v"
  tar -xzf "$ROOT/src/$name-$v.tar.gz" -C "$ROOT/src"
  # Core only (src/): no TLS, no modules (Redis 8.12's top-level make builds
  # them too), the default allocator (jemalloc, bundled).
  make -C "$ROOT/src/$name-$v/src" -j"$JOBS" >"$ROOT/src/$name-$v.build.log" 2>&1 ||
    { tail -30 "$ROOT/src/$name-$v.build.log" >&2; exit 1; }
  make -C "$ROOT/src/$name-$v/src" PREFIX="$dest" install >>"$ROOT/src/$name-$v.build.log" 2>&1
  echo "$name $v: installed in $dest"
}

build_redislike redis "$REDIS_VERSION" "$REDIS_URL" "$REDIS_SHA256"
build_redislike valkey "$VALKEY_VERSION" "$VALKEY_URL" "$VALKEY_SHA256"

DF="$ROOT/dragonfly-$DRAGONFLY_VERSION"
if [[ ! -x $DF/bin/dragonfly ]]; then
  fetch "$DRAGONFLY_URL" "$DRAGONFLY_SHA256" "dragonfly-$DRAGONFLY_VERSION.tar.gz"
  mkdir -p "$DF/bin"
  tar -xzf "$ROOT/src/dragonfly-$DRAGONFLY_VERSION.tar.gz" -C "$DF/bin" dragonfly-x86_64
  mv "$DF/bin/dragonfly-x86_64" "$DF/bin/dragonfly"
  echo "dragonfly $DRAGONFLY_VERSION: installed in $DF"
fi

SDB="$ROOT/sabledb-${SABLEDB_COMMIT:0:12}"
if [[ ! -x $SDB/bin/sabledb ]]; then
  fetch "$SABLEDB_URL" "$SABLEDB_SHA256" "sabledb-$SABLEDB_COMMIT.tar.gz"
  fetch "$SABLEDB_BENCH_URL" "$SABLEDB_BENCH_SHA256" "sabledb-benchmark-$SABLEDB_BENCH_COMMIT.tar.gz"
  src="$ROOT/src/sabledb-$SABLEDB_COMMIT"
  rm -rf "$src"
  tar -xzf "$ROOT/src/sabledb-$SABLEDB_COMMIT.tar.gz" -C "$ROOT/src"
  rm -rf "$src/submodules/benchmark"
  mkdir -p "$src/submodules/benchmark"
  tar -xzf "$ROOT/src/sabledb-benchmark-$SABLEDB_BENCH_COMMIT.tar.gz" -C "$src/submodules/benchmark" --strip-components=1
  # RocksDB's bindings need clang; the build stays in the container (and a cargo volume).
  docker volume create kvbench-cargo >/dev/null
  docker run --rm -v "$src:/src" -v kvbench-cargo:/usr/local/cargo/registry -w /src rust:1.94-bookworm bash -c \
    "apt-get update -qq && apt-get install -y -qq --no-install-recommends clang libclang-dev >/dev/null \
     && cargo build -q --release -p sabledb && chown -R $(id -u):$(id -g) /src" \
    >"$ROOT/src/sabledb-$SABLEDB_COMMIT.build.log" 2>&1 ||
    { tail -30 "$ROOT/src/sabledb-$SABLEDB_COMMIT.build.log" >&2; exit 1; }
  mkdir -p "$SDB/bin"
  install -m 755 "$src/target/release/sabledb" "$SDB/bin/sabledb"
  install -m 644 "$src/server.ini" "$SDB/bin/server.ini"
  echo "sabledb ${SABLEDB_COMMIT:0:12}: installed in $SDB"
fi

PK="$ROOT/pika-$PIKA_VERSION"
if [[ ! -x $PK/bin/pika ]]; then
  fetch "$PIKA_URL" "$PIKA_SHA256" "pika-$PIKA_VERSION.tar.gz"
  mkdir -p "$PK"
  tar -xzf "$ROOT/src/pika-$PIKA_VERSION.tar.gz" -C "$PK"
  echo "pika $PIKA_VERSION: installed in $PK"
fi
for img in "$KEYDB_IMAGE" "$KVROCKS_IMAGE" "$GARNET_IMAGE"; do docker pull -q "$img" >/dev/null; done

NK="$ROOT/nameokv-${NAMEOKV_COMMIT:0:12}"
mkdir -p "$NK/bin"
install -m 755 "$NAMEOKV_BIN" "$NK/bin/nameokv-server"
echo "nameokv ${NAMEOKV_COMMIT:0:12}: installed in $NK"

docker pull -q "$MEMTIER_IMAGE" >/dev/null
echo "memtier_benchmark: $(docker run --rm "$MEMTIER_IMAGE" --version | head -1)"

cat >"$ROOT/servers.env" <<EOF
REDIS_DIR=$ROOT/redis-$REDIS_VERSION
VALKEY_DIR=$ROOT/valkey-$VALKEY_VERSION
DRAGONFLY_BIN=$DF/bin/dragonfly
SABLEDB_BIN=$SDB/bin/sabledb
PIKA_BIN=$PK/bin/pika
KEYDB_IMAGE=$KEYDB_IMAGE
KVROCKS_IMAGE=$KVROCKS_IMAGE
GARNET_IMAGE=$GARNET_IMAGE
NAMEOKV_BIN=$NK/bin/nameokv-server
NAMEOKV_COMMIT=$NAMEOKV_COMMIT
MEMTIER_IMAGE=$MEMTIER_IMAGE
EOF

{
  echo "# kvbench manifest, written $(date -u +%FT%TZ)"
  echo "host: $(hostname)  kernel: $(uname -r)"
  echo "cpu: $(lscpu | sed -n 's/^Model name: *//p')  threads: $(nproc)  smt: $(cat /sys/devices/system/cpu/smt/control)"
  echo "memory: $(free -g | awk '/^Mem:/ {print $2}') GB  thp: $(cat /sys/kernel/mm/transparent_hugepage/enabled)"
  echo "redis: $("$ROOT/redis-$REDIS_VERSION/bin/redis-server" --version)  sha256 $REDIS_SHA256"
  echo "valkey: $("$ROOT/valkey-$VALKEY_VERSION/bin/valkey-server" --version)  sha256 $VALKEY_SHA256"
  echo "dragonfly: $("$DF/bin/dragonfly" --version 2>&1 | head -1 | sed 's/\x1b\[[0-9;]*m//g')  sha256 $DRAGONFLY_SHA256"
  echo "sabledb: commit $SABLEDB_COMMIT (benchmark submodule $SABLEDB_BENCH_COMMIT)  sha256 $(sha256sum "$SDB/bin/sabledb" | cut -d' ' -f1)"
  echo "pika: $PIKA_VERSION  sha256 $PIKA_SHA256"
  echo "keydb: $KEYDB_VERSION $KEYDB_IMAGE"
  echo "kvrocks: $KVROCKS_VERSION $KVROCKS_IMAGE"
  echo "garnet: $GARNET_VERSION $GARNET_IMAGE"
  echo "nameokv: $("$NK/bin/nameokv-server" --version 2>&1 | head -1)  commit $NAMEOKV_COMMIT  sha256 $(sha256sum "$NK/bin/nameokv-server" | cut -d' ' -f1)"
  echo "memtier: $MEMTIER_IMAGE"
} >"$ROOT/manifest.txt"
cat "$ROOT/manifest.txt"
