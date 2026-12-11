#!/bin/sh
set -eu
binary=${1:-./shmfolio}
root=$(mktemp -d)
socket="$root/control.sock"
writer=
finish() {
  if [ -n "$writer" ]; then
    kill "$writer" 2>/dev/null || true
    wait "$writer" 2>/dev/null || true
  fi
  rm -rf -- "$root"
}
trap finish EXIT HUP INT TERM
"$binary" serve -root "$root" -socket "$socket" -slots 4 >"$root/server.log" 2>&1 &
writer=$!
i=0
until "$binary" call -socket "$socket" -op ping >/dev/null 2>&1; do
  i=$((i + 1))
  if [ "$i" -ge 100 ] || ! kill -0 "$writer" 2>/dev/null; then
    cat "$root/server.log"
    exit 1
  fi
  sleep .025
done
"$binary" ingest -socket "$socket" -input examples/measurements.ndjson
"$binary" capture -socket "$socket" -subscriber smoke -next 1 -count 3 -ack > "$root/pages.json"
python3 -B - "$root/pages.json" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as stream:
    out = json.load(stream)
pages = out["pages"]
assert [(p["descriptor"]["sequence"], p["descriptor"]["channel"]) for p in pages] == [
    (1, "temperature"), (2, "vibration"), (3, "temperature")]
assert [s["reading"] for p in pages for s in p["samples"]] == [19.75, 20, 2.125, 3.25, 20.25]
assert out["loan"]["missing"] == 0
print("smoke mmap read: 3 pages, 5 samples")
PY
"$binary" call -socket "$socket" -op check

"$binary" audit -socket "$socket" -samples -attempts 1 >"$root/audit.json"
"$binary" memory -socket "$socket" -touch 2 >"$root/memory.json"
"$binary" archive record -socket "$socket" -output "$root/capture.sfa" >"$root/capture.json"
"$binary" archive summarize -input "$root/capture.sfa" -bucket 200us >"$root/summary.json"
"$binary" archive replay -input "$root/capture.sfa" -socket "$socket" -channel temperature -from 3 >"$root/replay.json"
"$binary" capture -socket "$socket" -next 4 -count 1 >"$root/replayed.json"
python3 -B - "$root" <<'PY'
import json
from pathlib import Path
import sys

root = Path(sys.argv[1])
def read(name):
    return json.loads((root / name).read_text())
assert read("audit.json")["verified"] == 3
assert read("memory.json")["touched_os_pages"] == 2
assert read("capture.json")["appended"] == 3
assert read("summary.json")["selected_samples"] == 5
assert read("replayed.json")["pages"][0]["samples"][0]["reading"] == 20.25
print("smoke capture and replay: archived 3 pages and replayed the selected page")
PY

# Restart the writer on the same root and confirm it adopts the synced ring,
# continues the sequence stream, and still delivers the original pages.
"$binary" call -socket "$socket" -op sync >/dev/null
kill "$writer" 2>/dev/null || true
wait "$writer" 2>/dev/null || true
writer=
"$binary" serve -root "$root" -socket "$socket" -slots 4 >>"$root/server.log" 2>&1 &
writer=$!
i=0
until "$binary" call -socket "$socket" -op ping >/dev/null 2>&1; do
  i=$((i + 1))
  if [ "$i" -ge 100 ] || ! kill -0 "$writer" 2>/dev/null; then
    cat "$root/server.log"
    exit 1
  fi
  sleep .025
done
"$binary" call -socket "$socket" -op retention >"$root/retention.json"
"$binary" emit -socket "$socket" -channel temperature -pages 1 -samples 1 >"$root/after.json"
"$binary" capture -socket "$socket" -subscriber restart -next 1 -count 8 >"$root/restart.json"
python3 -B - "$root" <<'PY'
import json
from pathlib import Path
import sys

root = Path(sys.argv[1])
def read(name):
    return json.loads((root / name).read_text())
retention = read("retention.json")["retention"]
assert retention["adopted"] is True, retention
assert retention["next_sequence"] == 5, retention
assert retention["oldest"] == 1 and retention["newest"] == 4, retention
assert retention["gaps"] == [], retention
after = read("after.json")["page"]
assert after["sequence"] == 5, after
pages = read("restart.json")
# Sequence 1 has now been recycled by the four-slot ring; 2..5 remain.
assert [p["descriptor"]["sequence"] for p in pages["pages"]] == [2, 3, 4, 5], pages
assert pages["loan"]["missing"] == 1 and not pages["loan"].get("gaps"), pages["loan"]
print("smoke restart: adopted generation, continued at sequence 5, delivered 2..5")
PY
