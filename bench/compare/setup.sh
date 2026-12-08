#!/usr/bin/env bash
# Installs the servers and the load generator for the comparative benchmark
# into $ROOT (default /opt/kvbench), nothing system-wide:
#
#   $ROOT/redis-<v>/bin      redis-server, redis-cli, redis-benchmark (built from the tarball)
#   $ROOT/valkey-<v>/bin     valkey-server, valkey-cli, valkey-benchmark
#   $ROOT/dragonfly-<v>/bin  dragonfly (release binary)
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
  echo "nameokv: $("$NK/bin/nameokv-server" --version 2>&1 | head -1)  commit $NAMEOKV_COMMIT  sha256 $(sha256sum "$NK/bin/nameokv-server" | cut -d' ' -f1)"
  echo "memtier: $MEMTIER_IMAGE"
} >"$ROOT/manifest.txt"
cat "$ROOT/manifest.txt"
