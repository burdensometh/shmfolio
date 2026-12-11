#!/bin/sh
# End-to-end acceptance for the fixed inspection snapshot view.
#
# The scenario mirrors the field problem: physical slots are read in several
# separate segment calls while the writer keeps rotating the ring. A snapshot
# must pin one read-only instant, every segment must verify the same frozen
# slot identities and checksums, the writer must never block, ordinary reader
# quotas must be untouched, and closing the view must release its resources.
set -eu

binary=${1:-./shmfolio}
root=$(mktemp -d)
socket="$root/ctl.sock"
writer=
churn=
finish() {
  if [ -n "$churn" ]; then kill "$churn" 2>/dev/null || true; wait "$churn" 2>/dev/null || true; fi
  if [ -n "$writer" ]; then
    kill "$writer" 2>/dev/null || true
    wait "$writer" 2>/dev/null || true
  fi
  rm -rf -- "$root"
}
trap finish EXIT HUP INT TERM

"$binary" serve -root "$root" -socket "$socket" -slots 6 >"$root/server.log" 2>&1 &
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

# Seed three pages into six slots: sequences 1..3 occupy physical slots 0..2.
"$binary" emit -socket "$socket" -channel temperature -pages 3 -samples 4 >"$root/seed.json"

open_json=$("$binary" snapshot open -socket "$socket" -label field-check)
printf '%s\n' "$open_json" > "$root/open.json"
ticket=$(python3 -B -c 'import json,sys; print(json.load(open(sys.argv[1]))["ticket"])' "$root/open.json")
[ -n "$ticket" ]

# A slow-ish continuous writer guarantees turnover overlaps the segment calls.
"$binary" emit -socket "$socket" -channel vibration -pages 80 -samples 2 -interval 10ms \
  >"$root/churn.json" 2>"$root/churn.err" &
churn=$!

# Read the fixed view in three separate CLI invocations ("分几次查看").
for f in 0 2 4; do
  sleep .05
  "$binary" snapshot segment -socket "$socket" -session "$ticket" -from "$f" -count 2 \
    >"$root/seg_$f.json"
done

wait "$churn"
churn=

"$binary" snapshot close -socket "$socket" -session "$ticket" >"$root/close.json"

python3 -B - "$root" <<'PY'
import json, pathlib, sys

root = pathlib.Path(sys.argv[1])
def load(name):
    return json.loads((root / name).read_text())

op = load("open.json")
assert op["total_slots"] == 6, op
assert op["head"] == 4, op  # next sequence after three seeded pages
assert op["generation"] and op["ticket"]
captured = op["captured_ns"]

slots = {}
ticket_seen = set()
gen_seen = set()
for f in (0, 2, 4):
    seg = load(f"seg_{f}.json")
    ticket_seen.add(seg["ticket"])
    gen_seen.add(seg["generation"])
    assert seg["captured_ns"] == captured, "segments describe different instants"
    assert seg["from"] == f and seg["returned"] == 2
    for slot in seg["slots"]:
        assert slot["slot"] not in slots, "duplicate slot across segments"
        slots[slot["slot"]] = slot
assert ticket_seen == {op["ticket"]}
assert gen_seen == {op["generation"]}
assert sorted(slots) == [0, 1, 2, 3, 4, 5]

# The frozen instant: slots 0..2 hold sequences 1..3 (temperature, 4 samples),
# slots 3..5 were still empty at capture. Churn afterwards must not leak into
# any segment.
for slot, seq in ((0, 1), (1, 2), (2, 3)):
    s = slots[slot]
    assert s["state"] == "present", (slot, s)
    assert s["sequence"] == seq, (slot, s["sequence"], seq)
    assert s["checksum_ok"] is True, (slot, s)
    assert s["checksum_stored"] == s["checksum_actual"], (slot, s)
    m = s["metadata"]
    assert m["channel"] == "temperature" and m["count"] == 4, (slot, m)
    assert m["generation"] == op["generation"]
for slot in (3, 4, 5):
    assert slots[slot]["state"] == "empty", (slot, slots[slot])

print("snapshot segments pinned to sequences 1..3; all checksums valid; empties stable")
PY

"$binary" call -socket "$socket" -op status -pretty >"$root/status.json"
python3 -B - "$root" <<'PY'
import json, pathlib, sys
root = pathlib.Path(sys.argv[1])
st = json.loads((root / "status.json").read_text())["status"]
# 3 seeded + 80 churned pages => writer head is 84.
assert st["next_sequence"] == 84, st["next_sequence"]
assert st["counters"]["blocked"] == 0, st["counters"]
# The snapshot is closed and no subscriber session was created by the check.
assert st["snapshots"] == [], st["snapshots"]
assert st["sessions"] == [], st["sessions"]
assert st["counters"]["snapshots_opened"] >= 1
assert st["counters"]["snapshots_closed"] >= 1
assert st["limits"]["snapshots"] >= 1
print("writer advanced to", st["next_sequence"], "with zero blocked; snapshot resources released; reader quotas untouched")
PY

# One-shot segmented walk during another churn burst: the aggregate report must
# be internally consistent and fully verified.
"$binary" emit -socket "$socket" -channel pressure -pages 40 -samples 3 -interval 5ms \
  >"$root/churn2.json" 2>&1 &
churn=$!
"$binary" snapshot -socket "$socket" -segment 3 -strict -pretty >"$root/walk.json"
wait "$churn"
churn=
python3 -B - "$root" <<'PY'
import json, pathlib, sys
root = pathlib.Path(sys.argv[1])
report = json.loads((root / "walk.json").read_text())
assert report["snapshot"]["total_slots"] == 6
assert report["checked_slots"] == 6, report
assert report["invalid"] == 0 and report["clean"] is True, report
assert len(report["segments"]) == 2, len(report["segments"])
assert report["present"] + report["empty"] == 6
for seg in report["segments"]:
    for s in seg["slots"]:
        if s["state"] == "present":
            assert s["checksum_ok"] is True, s
print("one-shot walk:", report["present"], "present,", report["empty"], "empty, all checksums valid")
PY

# Ordinary reader path still works within its own quota after the inspection.
"$binary" capture -socket "$socket" -subscriber field-reader -next 1 -count 2 -ack \
  >"$root/capture.json"
python3 -B - "$root" <<'PY'
import json, pathlib, sys
root = pathlib.Path(sys.argv[1])
delivery = json.loads((root / "capture.json").read_text())
pages = delivery["pages"]
assert len(pages) == 2, pages
for page in pages:
    assert page["descriptor"]["checksum"] != 0
    assert len(page["samples"]) > 0
print("ordinary reader decoded", len(pages), "pages after snapshot inspection")
PY

"$binary" call -socket "$socket" -op status >"$root/status2.json"
python3 -B - "$root" <<'PY'
import json, pathlib, sys
root = pathlib.Path(sys.argv[1])
st = json.loads((root / "status2.json").read_text())["status"]
# capture closes its session by default; no snapshots remain from the walk.
assert st["sessions"] == [], st["sessions"]
assert st["snapshots"] == [], st["snapshots"]
print("snapshot acceptance scenario passed")
PY
