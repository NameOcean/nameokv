#!/usr/bin/env bash
# Removes everything setup.sh installed: $ROOT (default /opt/kvbench, results
# included: fetch them first with `fab bench-fetch`) and the memtier image.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=${ROOT:-/opt/kvbench}
source "$HERE/versions.env"
docker rmi "$MEMTIER_IMAGE" >/dev/null 2>&1 || true
sudo rm -rf "$ROOT"
echo "removed $ROOT and the memtier image"
