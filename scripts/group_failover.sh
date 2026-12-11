#!/bin/sh
# End-to-end consumer-group failover scenario. Usage: scripts/group_failover.sh [binary]
set -eu
binary=${1:-./shmfolio}
here=$(dirname "$0")
python3 -B "$here/group_scenario.py" "$binary"
