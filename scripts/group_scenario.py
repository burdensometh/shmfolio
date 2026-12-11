#!/usr/bin/env python3
"""End-to-end consumer-group scenario for ShmFolio.

Verifies the s08 requirement against the built CLI over the real Unix socket
and mapped pages:

  1. Two members join one group and split a batch into disjoint in-flight
     pages.
  2. One member acknowledges its batch; the other exits (close) with
     unacked pages; the survivor takes exactly those pages over.
  3. A separately opened independent subscription still reads the whole
     batch.
  4. Two real `shmfolio group` processes concurrently drain a later batch
     with no duplicate or missing sequence.
  5. A hard-crashed group member (abandon hook, no ack/close) is recovered
     by a survivor after the short claim lease expires.

Usage: python3 -B scripts/group_scenario.py [path-to-shmfolio-binary]
"""

import json
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def main() -> int:
    binary = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else Path("shmfolio").resolve()
    if not binary.is_file() or not os_access_x(binary):
        print(f"binary not found or not executable: {binary}", file=sys.stderr)
        return 2

    root = Path(tempfile.mkdtemp(prefix="shmfolio-group-"))
    socket = root / "ctl.sock"
    log_path = root / "server.log"
    log = open(log_path, "wb")
    server = None
    keep_root = False
    try:
        server = subprocess.Popen(
            [
                str(binary), "serve",
                "-root", str(root),
                "-socket", str(socket),
                "-slots", "16",
                "-lease", "500ms",
                "-session", "5s",
                "-sweep", "50ms",
            ],
            stdout=log,
            stderr=subprocess.STDOUT,
        )

        def run(args, stdin=None, timeout=30):
            return subprocess.run(
                [str(binary), *args],
                input=stdin,
                capture_output=True,
                text=True,
                timeout=timeout,
            )

        def wait_ready():
            deadline = time.time() + 8
            while time.time() < deadline:
                if server.poll() is not None:
                    dump_log()
                    raise AssertionError("server exited early")
                p = run(["call", "-socket", str(socket), "-op", "ping"], timeout=5)
                if p.returncode == 0:
                    return
                time.sleep(0.1)
            dump_log()
            raise AssertionError("server never became ready")

        def dump_log():
            try:
                log.flush()
                print(log_path.read_text(errors="replace")[-4000:], file=sys.stderr)
            except OSError:
                pass

        def call_json(request, timeout=15):
            p = run(
                ["call", "-socket", str(socket), "-json", "-"],
                stdin=json.dumps(request),
                timeout=timeout,
            )
            try:
                response = json.loads(p.stdout)
            except json.JSONDecodeError as exc:
                raise AssertionError(
                    f"bad JSON for {request.get('op')}: rc={p.returncode} "
                    f"stdout={p.stdout[:400]!r} stderr={p.stderr[:400]!r}"
                ) from exc
            if p.returncode != 0 or response.get("error"):
                raise AssertionError(
                    f"call {request.get('op')} failed: rc={p.returncode} "
                    f"error={response.get('error')} stderr={p.stderr[:400]}"
                )
            return response

        def call_op(op, timeout=15, **flags):
            args = ["call", "-socket", str(socket), "-op", op]
            for key, value in flags.items():
                args += [f"-{key.replace('_', '-')}", str(value)]
            p = run(args, timeout=timeout)
            try:
                response = json.loads(p.stdout)
            except json.JSONDecodeError as exc:
                raise AssertionError(
                    f"bad JSON for {op}: rc={p.returncode} stdout={p.stdout[:400]!r} "
                    f"stderr={p.stderr[:400]!r}"
                ) from exc
            if p.returncode != 0 or response.get("error"):
                raise AssertionError(
                    f"op {op} failed ({flags}): rc={p.returncode} "
                    f"error={response.get('error')} stderr={p.stderr[:400]}"
                )
            return response

        def publish(pages, samples):
            p = run(
                ["emit", "-socket", str(socket), "-channel", "temperature",
                 "-pages", str(pages), "-samples", str(samples), "-multi"],
                timeout=30,
            )
            if p.returncode != 0:
                raise AssertionError(f"emit failed: {p.stderr[:800]}")
            response = json.loads(p.stdout)
            return [page["sequence"] for page in response["publication"]["pages"]]

        def decode_stream(text):
            decoder = json.JSONDecoder()
            objects = []
            index = 0
            while index < len(text):
                while index < len(text) and text[index] in " \t\r\n":
                    index += 1
                if index >= len(text):
                    break
                obj, end = decoder.raw_decode(text, index)
                objects.append(obj)
                index = end
            return objects

        def delivery_sequences(objects):
            return [
                page["descriptor"]["sequence"]
                for delivery in objects
                for page in delivery.get("pages", [])
            ]

        def group_process(group, member, start, count, extra, timeout=30):
            return subprocess.Popen(
                [
                    str(binary), "group",
                    "-socket", str(socket),
                    "-group", group,
                    "-member", member,
                    "-next", str(start),
                    "-count", str(count),
                    "-interval", "20ms",
                    *extra,
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )

        wait_ready()

        # ---- Phase A: graceful exit takeover + independent subscription ----
        assert publish(4, 3) == [1, 2, 3, 4]

        join_a = call_json({"op": "group_join", "group": "samplers",
                            "subscriber": "member-a", "next": 1})
        ticket_a = join_a["position"]["session"]
        join_b = call_json({"op": "group_join", "group": "samplers",
                            "subscriber": "member-b", "next": 1})
        ticket_b = join_b["position"]["session"]
        assert join_b["group"]["name"] == "samplers"
        assert len(join_b["group"]["members"]) == 2

        loan_a = call_op("borrow", session=ticket_a, count=2)["loan"]
        loan_b = call_op("borrow", session=ticket_b, count=2)["loan"]
        seqs_a = [p["sequence"] for p in loan_a["pages"]]
        seqs_b = [p["sequence"] for p in loan_b["pages"]]
        assert seqs_a == [1, 2], seqs_a
        assert seqs_b == [3, 4], seqs_b
        assert not set(seqs_a) & set(seqs_b)

        # The group loan pins a real mapped page; decode it through `page`.
        page_proc = run(["page"], stdin=json.dumps(loan_a["pages"][0]), timeout=10)
        if page_proc.returncode != 0:
            raise AssertionError(f"page read failed: {page_proc.stderr[:400]}")
        decoded_page = json.loads(page_proc.stdout)
        assert decoded_page["descriptor"]["sequence"] == 1
        assert len(decoded_page["samples"]) == 3

        # B finishes its batch; A exits while its pages are still unacked.
        call_op("ack", session=ticket_b, through=4)
        call_op("return", session=ticket_b, token=loan_b["token"])
        call_op("close", session=ticket_a)

        takeover = call_op("borrow", session=ticket_b, count=4)["loan"]
        takeover_seqs = [p["sequence"] for p in takeover["pages"]]
        assert takeover_seqs == [1, 2], f"survivor takeover got {takeover_seqs}"
        call_op("ack", session=ticket_b, through=2)
        call_op("return", session=ticket_b, token=takeover["token"])

        # An independent subscription (different name) reads the whole batch.
        solo = call_json({"op": "open", "subscriber": "independent", "next": 1})
        ticket_solo = solo["position"]["session"]
        solo_loan = call_op("borrow", session=ticket_solo, count=8)["loan"]
        solo_seqs = [p["sequence"] for p in solo_loan["pages"]]
        assert solo_seqs == [1, 2, 3, 4], solo_seqs

        status = call_op("status")["status"]
        groups = {g["name"]: g for g in status["groups"]}
        samplers = groups["samplers"]
        assert samplers["acked_pages"] == 4, samplers
        assert samplers["redelivered_pages"] == 2, samplers
        assert samplers["in_flight_pages"] == 0, samplers
        assert any(s["subscriber"] == "independent" for s in status["sessions"])
        call_op("close", session=ticket_b)
        call_op("close", session=ticket_solo)
        print("phase A ok: disjoint split, close takeover of [1,2], independent read [1..4]")

        # ---- Phase B: two real member processes drain a live batch ----
        assert publish(8, 2) == [5, 6, 7, 8, 9, 10, 11, 12]
        worker1 = group_process("fleet", "worker-1", 5, 2,
                                ["-duration", "1500ms", "-ack"])
        worker2 = group_process("fleet", "worker-2", 5, 2,
                                ["-duration", "1500ms", "-ack"])
        out1, err1 = worker1.communicate(timeout=30)
        out2, err2 = worker2.communicate(timeout=30)
        if worker1.returncode != 0:
            raise AssertionError(f"worker1 rc={worker1.returncode}: {err1[-800:]}")
        if worker2.returncode != 0:
            raise AssertionError(f"worker2 rc={worker2.returncode}: {err2[-800:]}")
        fleet_seqs = delivery_sequences(decode_stream(out1)) + delivery_sequences(decode_stream(out2))
        assert sorted(fleet_seqs) == list(range(5, 13)), fleet_seqs
        assert len(fleet_seqs) == 8, f"duplicate deliveries: {fleet_seqs}"
        print(f"phase B ok: two group processes split pages 5..12 exactly once "
              f"({delivery_sequences(decode_stream(out1))} / {delivery_sequences(decode_stream(out2))})")

        # ---- Phase C: hard crash + lease-expiry takeover via the CLI ----
        assert publish(2, 1) == [13, 14]
        crash = run(
            ["group", "-socket", str(socket), "-group", "crashgroup",
             "-member", "crasher", "-next", "13", "-count", "2",
             "-interval", "20ms", "-abandon", "1"],
            timeout=20,
        )
        if crash.returncode != 0:
            raise AssertionError(f"crasher rc={crash.returncode}: {crash.stderr[-800:]}")
        crash_seqs = delivery_sequences(decode_stream(crash.stdout))
        assert crash_seqs == [13, 14], crash_seqs

        survivor = run(
            ["group", "-socket", str(socket), "-group", "crashgroup",
             "-member", "survivor", "-next", "13", "-count", "4",
             "-interval", "20ms", "-deliveries", "1", "-ack"],
            timeout=20,
        )
        if survivor.returncode != 0:
            raise AssertionError(f"survivor rc={survivor.returncode}: {survivor.stderr[-800:]}")
        survivor_seqs = delivery_sequences(decode_stream(survivor.stdout))
        assert survivor_seqs == [13, 14], f"crash takeover got {survivor_seqs}"

        status = call_op("status")["status"]
        crash_group = {g["name"]: g for g in status["groups"]}["crashgroup"]
        assert crash_group["acked_pages"] == 2, crash_group
        assert crash_group["redelivered_pages"] == 2, crash_group
        print("phase C ok: crashed member's unacked [13,14] recovered after lease expiry")

        print("GROUP SCENARIO PASSED")
        return 0
    except Exception as exc:
        keep_root = True
        print(f"GROUP SCENARIO FAILED: {exc}", file=sys.stderr)
        try:
            dump_log()
        except Exception:
            pass
        print(f"artifacts retained under {root}", file=sys.stderr)
        return 1
    finally:
        if server is not None and server.poll() is None:
            server.terminate()
            try:
                server.wait(timeout=5)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait(timeout=5)
        log.close()
        if not keep_root:
            shutil.rmtree(root, ignore_errors=True)


def os_access_x(path: Path) -> bool:
    import os
    return os.access(path, os.X_OK)


if __name__ == "__main__":
    sys.exit(main())
