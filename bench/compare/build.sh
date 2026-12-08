#!/usr/bin/env bash
# Builds the NameoKV source in $ROOT/build/src (shipped by `fab bench-build`)
# in the builder image and installs it as the `nameokv-dev` variant.
# Frame pointers and line tables are on, for `profile.sh`.
#
#   build.sh <commit>
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=${ROOT:-/opt/kvbench}
COMMIT=$1
docker build -q -t kvbench-builder "$HERE/builder" >/dev/null
docker volume create kvbench-cargo >/dev/null
docker run --rm -v "$ROOT/build/src:/src" -v kvbench-cargo:/usr/local/cargo/registry \
  -v "$ROOT/build/target:/target" -w /src -e CARGO_TARGET_DIR=/target -e RUSTFLAGS="-C force-frame-pointers=yes" \
  -e CARGO_PROFILE_RELEASE_DEBUG=line-tables-only \
  kvbench-builder bash -c "cargo zigbuild -q --release --locked --target x86_64-unknown-linux-musl \
    --bin nameokv-server && chown -R $(id -u):$(id -g) /target"
dest="$ROOT/nameokv-dev/bin"
mkdir -p "$dest"
install -m 755 "$ROOT/build/target/x86_64-unknown-linux-musl/release/nameokv-server" "$dest/"
sed -i '/^NAMEOKV_DEV_/d' "$ROOT/servers.env"
echo "NAMEOKV_DEV_BIN=$dest/nameokv-server" >>"$ROOT/servers.env"
echo "NAMEOKV_DEV_COMMIT=$COMMIT" >>"$ROOT/servers.env"
echo "nameokv-dev: $("$dest/nameokv-server" --version)"
