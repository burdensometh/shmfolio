#!/usr/bin/env python3
"""End-to-end check for live shared-ring capacity rotation in ShmFolio.

Drives the real `shmfolio` binary over its Unix control socket and exercises
the issue narrative:

  1. publish one page into a small ring;
  2. a reader borrows that old page and keeps the loan while holding;
  3. rotating to a larger layout succeeds despite the outstanding pin;
  4. the writer continues publishing with continuous sequences in the new
     geometry and a freshly joined reader decodes the post-switch pages;
  5. the held old page is reread twice with identical original bytes;
  6. after the old reader returns, the old region file is reclaimed;
  7. a second rotation continues the sequence stream once more and `check`
     reports a clean, pin-free directory.

Run: python3 -B scripts/rotate_live_check.py /path/to/shmfolio
"""

import json
import os
import subprocess
import sys
import tempfile
import time

REGION_PREFIX = "region-"


def fnv32a(text: str) -> int:
    h = 2166136261
    for byte in text.encode("utf-8"):
        h ^= byte
        h = (h * 16777619) & 0xFFFFFFFF
    return h


def pattern_reading(channel: str, first: int, samples_per_page: int,
                    page_index: int, sample_index: int) -> float:
    n = first + page_index * samples_per_page + sample_index
    seed = fnv32a(channel)
    return float((n ^ seed) % 160000) / 64.0


class Scenario:
    def __init__(self, binary: str):
        self.binary = binary
        self.root = tempfile.mkdtemp(prefix="shm-rotate-live-")
        self.socket = os.path.join(self.root, "control.sock")
        self.server_log = open(os.path.join(self.root, "server.log"), "wb")
        self.server = None
        self.old_capture = None
        self.old_stdout = None
        self.old_stderr = None

    def log_path(self, name: str) -> str:
        return os.path.join(self.root, name)

    def run(self, args, timeout=30):
        return subprocess.run(
            [self.binary, *args], capture_output=True, text=True, timeout=timeout)

    def call(self, op: str, extra=(), expect_ok=True):
        proc = self.run(["call", "-socket", self.socket, "-op", op, *extra])
        if expect_ok and proc.returncode != 0:
            raise AssertionError(
                f"`call {op} {extra}` failed rc={proc.returncode}\n"
                f"stdout={proc.stdout}\nstderr={proc.stderr}")
        try:
            return json.loads(proc.stdout)
        except json.JSONDecodeError as exc:
            raise AssertionError(
                f"`call {op}` returned non-JSON: {proc.stdout!r} stderr={proc.stderr}") from exc

    def start_server(self):
        self.server = subprocess.Popen(
            [self.binary, "serve", "-root", self.root, "-socket", self.socket,
             "-slots", "2", "-slot-bytes", "4096",
             "-lease", "60s", "-session", "5m"],
            stdout=self.server_log, stderr=subprocess.STDOUT)
        deadline = time.time() + 10
        while time.time() < deadline:
            if self.server.poll() is not None:
                self.dump_logs("server exited early")
                raise AssertionError("writer server exited during startup")
            proc = self.run(["call", "-socket", self.socket, "-op", "ping"])
            if proc.returncode == 0:
                return
            time.sleep(0.05)
        self.dump_logs("ping never succeeded")
        raise AssertionError("writer control socket never became ready")

    def start_old_reader(self):
        self.old_stdout = open(self.log_path("old.json"), "wb")
        self.old_stderr = open(self.log_path("old.err"), "wb")
        self.old_capture = subprocess.Popen(
            [self.binary, "capture", "-socket", self.socket,
             "-subscriber", "old-reader", "-next", "1", "-count", "1",
             "-hold", "4s", "-reread"],
            stdout=self.old_stdout, stderr=self.old_stderr)

    def wait_for_pin(self, timeout=10):
        deadline = time.time() + timeout
        while time.time() < deadline:
            status = self.call("status")["status"]
            if status["pool"]["pinned_pages"] >= 1:
                return status
            if self.old_capture.poll() is not None:
                self.dump_logs("old capture exited before pin observed")
                raise AssertionError("old reader did not stay alive")
            time.sleep(0.05)
        self.dump_logs("pin never appeared")
        raise AssertionError("status never reported the borrowed old page")

    def wait_old_capture(self, timeout=20):
        try:
            rc = self.old_capture.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.old_capture.kill()
            self.dump_logs("old capture did not finish its hold/reread")
            raise AssertionError("old capture hung")
        if rc != 0:
            self.dump_logs(f"old capture exited rc={rc}")
            raise AssertionError(f"old capture failed with rc={rc}")

    def region_files(self):
        return sorted(
            name for name in os.listdir(self.root)
            if name.startswith(REGION_PREFIX) and name.endswith(".shm"))

    def dump_logs(self, message: str):
        sys.stderr.write(f"\n[rotate-live] {message}; root={self.root}\n")
        for name in ("server.log", "old.err"):
            path = self.log_path(name)
            if os.path.exists(path):
                with open(path, "rb") as handle:
                    sys.stderr.write(f"--- {name} ---\n{handle.read().decode('utf-8', 'replace')}\n")

    def cleanup(self, success: bool):
        if self.old_capture is not None and self.old_capture.poll() is None:
            self.old_capture.kill()
        for handle in (self.old_stdout, self.old_stderr, self.server_log):
            if handle is not None:
                handle.close()
        if self.server is not None:
            self.server.terminate()
            try:
                self.server.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.server.kill()
                self.server.wait()
        if success:
            import shutil
            shutil.rmtree(self.root, ignore_errors=True)
        else:
            sys.stderr.write(f"[rotate-live] preserving scenario root: {self.root}\n")


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: rotate_live_check.py /path/to/shmfolio", file=sys.stderr)
        return 2
    binary = sys.argv[1]
    if not os.path.isfile(binary) and not os.path.isabs(binary):
        binary = os.path.abspath(binary)
    scenario = Scenario(binary)
    try:
        scenario.start_server()

        # 1. One page in the initial 2-slot / 4 KiB ring.
        proc = scenario.run(["emit", "-socket", scenario.socket,
                             "-channel", "temperature", "-pages", "1",
                             "-samples", "1", "-first", "1000"])
        if proc.returncode != 0:
            raise AssertionError(f"initial emit failed: {proc.stderr}")
        first = json.loads(proc.stdout)["page"]
        assert first["sequence"] == 1 and first["generation"] == 1, first
        old_path = first["path"]
        assert os.path.exists(old_path)

        # 2. Old reader borrows sequence 1 and holds across the rotation.
        scenario.start_old_reader()
        scenario.wait_for_pin()

        # 3. Live rotation to an 8-slot / 8 KiB ring must succeed with a pin.
        rotated = scenario.call("rotate", ["-slots", "8", "-slot-bytes", "8192"])
        gen2 = rotated["generation"]
        assert gen2["id"] == 2, gen2
        assert gen2["layout"] == {"slots": 8, "slot_bytes": 8192}, gen2["layout"]
        assert os.path.exists(old_path), "old region vanished while loan active"
        status = scenario.call("status")["status"]
        retired = status.get("retired") or []
        assert len(retired) == 1 and retired[0]["generation"] == 1, retired
        assert status["generation"]["layout"]["slots"] == 8

        # 4. Publisher continues into the new geometry; sequences are contiguous.
        proc = scenario.run(["emit", "-socket", scenario.socket,
                             "-channel", "temperature", "-pages", "3",
                             "-samples", "1", "-first", "2000"])
        if proc.returncode != 0:
            raise AssertionError(f"post-rotate emit failed: {proc.stderr}")
        emitted = [json.loads(line)["page"]
                   for line in proc.stdout.splitlines() if line.strip()]
        assert [p["sequence"] for p in emitted] == [2, 3, 4], emitted
        for page in emitted:
            assert page["generation"] == 2, page
            assert page["layout"] == {"slots": 8, "slot_bytes": 8192}, page["layout"]
            assert page["path"] == gen2["path"], page

        # 5. A reader joining after the switch catches all three new pages and
        #    decodes their deterministic samples correctly.
        proc = scenario.run(["capture", "-socket", scenario.socket,
                              "-subscriber", "late-reader", "-next", "2",
                              "-count", "3"])
        if proc.returncode != 0:
            raise AssertionError(f"late capture failed: {proc.stderr}")
        delivery = json.loads(proc.stdout)
        late_pages = delivery["pages"]
        assert [p["descriptor"]["sequence"] for p in late_pages] == [2, 3, 4]
        for index, page in enumerate(late_pages):
            samples = page["samples"]
            assert len(samples) == 1, page
            n = 2000 + index
            assert samples[0]["time_ns"] == n * 1009, samples[0]
            expected = pattern_reading("temperature", 2000, 1, index, 0)
            assert abs(samples[0]["reading"] - expected) < 1e-9, (samples[0], expected)
            assert page["descriptor"]["checksum"] != 0

        # 6. The held old reader finishes its hold and reread; both deliveries
        #    must carry the identical original page.
        scenario.wait_old_capture()
        with open(scenario.log_path("old.json"), "r", encoding="utf-8") as handle:
            docs = [json.loads(line) for line in handle if line.strip()]
        assert len(docs) == 2, f"expected initial+reread deliveries, got {len(docs)}"
        old_delivery = docs[0]
        reread_delivery = docs[1]
        assert old_delivery["loan"]["token"] == reread_delivery["loan"]["token"]
        for doc in (old_delivery, reread_delivery):
            assert len(doc["pages"]) == 1, doc
            desc = doc["pages"][0]["descriptor"]
            assert desc["sequence"] == 1 and desc["generation"] == 1, desc
            assert desc["layout"] == {"slots": 2, "slot_bytes": 4096}, desc["layout"]
            sample = doc["pages"][0]["samples"][0]
            assert sample["time_ns"] == 1_009_000, sample
            expected = pattern_reading("temperature", 1000, 1, 0, 0)
            assert abs(sample["reading"] - expected) < 1e-9, (sample, expected)
        assert (old_delivery["pages"][0]["descriptor"]["checksum"]
                == reread_delivery["pages"][0]["descriptor"]["checksum"])
        assert old_delivery["pages"][0]["samples"] == reread_delivery["pages"][0]["samples"]

        # 7. Once the last old loan is returned (capture exits and closes), the
        #    generation-1 region is reclaimed.
        deadline = time.time() + 5
        while time.time() < deadline and os.path.exists(old_path):
            time.sleep(0.05)
        assert not os.path.exists(old_path), "old region survived its last loan"
        status = scenario.call("status")["status"]
        assert not (status.get("retired") or []), status.get("retired")
        assert status["counters"]["reclaimed_rings"] >= 1, status["counters"]

        # 8. A second rotation in the same process keeps the sequence stream.
        rotated2 = scenario.call("rotate", ["-slots", "16", "-slot-bytes", "4096"])
        gen3 = rotated2["generation"]
        assert gen3["id"] == 3 and gen3["layout"]["slots"] == 16, gen3
        proc = scenario.run(["emit", "-socket", scenario.socket,
                             "-channel", "temperature", "-pages", "1",
                             "-samples", "1", "-first", "3000"])
        if proc.returncode != 0:
            raise AssertionError(f"second post-rotate emit failed: {proc.stderr}")
        final_page = json.loads(proc.stdout)["page"]
        assert final_page["sequence"] == 5 and final_page["generation"] == 3, final_page

        # 9. Final status and logical/physical/pin consistency are clean.
        status = scenario.call("status")["status"]
        assert status["next_sequence"] == 6, status["next_sequence"]
        assert status["generation"]["id"] == 3
        assert status["generation"]["layout"]["slots"] == 16
        assert status["pool"]["capacity"] == 16
        assert status["counters"]["rotations"] == 2, status["counters"]
        check = scenario.call("check")["check"]
        assert check["pins"] == 0 and check.get("retired_generations", 0) == 0, check
        assert check["checked"] >= 1, check

        files = scenario.region_files()
        assert files == ["region-00000000000000000003.shm"], files

        print("rotate_live E2E OK: immediate resize under loans, continuous "
              "sequences across 2 rotations, post-switch reader caught up, "
              "old page reread stable, old region reclaimed after return")
        scenario.cleanup(success=True)
        return 0
    except Exception as exc:  # noqa: BLE001 - top-level scenario reporter
        sys.stderr.write(f"[rotate-live] FAIL: {exc}\n")
        scenario.dump_logs(str(exc))
        scenario.cleanup(success=False)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
