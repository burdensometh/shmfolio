#!/bin/sh
# Live ring-rotation walkthrough for ShmFolio.
# Build the binary first (`go build -o ./shmfolio ./cmd/shmfolio`) or pass
# its path as $1, then run: sh scripts/rotate_live.sh [binary]
set -eu
binary=${1:-./shmfolio}
case "$binary" in
  /*) ;;
  *) binary="$PWD/$binary" ;;
esac
script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
exec python3 -B "$script_dir/rotate_live_check.py" "$binary"
