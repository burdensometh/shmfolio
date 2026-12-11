# ShmFolio

A Linux measurement service that publishes immutable pages through an mmap ring. Independent local readers obtain lease-scoped descriptors over a Unix socket and decode the actual samples from read-only file mappings. The socket carries control messages and writer input. Readers receive page locations and metadata.

The repository uses Go 1.24 and the standard library. From an ordinary unprivileged Linux account, build a binary beside the source and start a writer in your own directory.

```sh
go build -o ./shmfolio ./cmd/shmfolio
root=$(mktemp -d)
sock="$root/ctl.sock"
./shmfolio serve -root "$root" -socket "$sock" -slots 4 &
writer=$!
trap 'kill "$writer" 2>/dev/null || true' EXIT
until ./shmfolio call -socket "$sock" -op ping >/dev/null 2>&1; do sleep .05; done
./shmfolio emit -socket "$sock" -channel temperature -pages 3 -samples 5
./shmfolio capture -socket "$sock" -subscriber readback -next 1 -count 3 -ack
./shmfolio call -socket "$sock" -op status -pretty
./shmfolio call -socket "$sock" -op check
```

The result of `capture` is the descriptor plus the decoded samples. Compare the channel, generation, sequence, checksum and sample values when debugging a read path. Reader commands can run in separate terminals. The writer root, socket and mapped file access are local to the same Unix account.

## Publish and look at the active ring

- `emit` creates deterministic input. `ingest -input examples/measurements.ndjson` sends stored inputs, one batch per line.
- `call -op status` shows the writer instance, current generation, physical layout, publication counters and live subscriber positions. `call -op inventory` shows the ordered descriptors still retained. The status head is the **next** sequence to assign.
- `call -op events -after 12 -kind publish` reads recent events after ID 12. The returned `next` can be used for a subsequent request even when filtering.
- `call -op residency` invokes Linux mincore over the active mapping and reports the resident OS-page count for each ring slot. Do this before `inspect` if you need an observation without touching page data.
- `inspect -from 1 -count 2` reads the actual physical headers. A slot can still contain bytes after its descriptor exits the logical inventory. Reads here can race slot replacement, so the current slot can be empty, changed or invalid. Explicit `-path` with matching `-slots` and `-slot-bytes` inspects a known region directly.
- `report -interval 500ms -intervals 3` compares consecutive status observations. Use a second terminal to write or read while collecting the observations.
- `exercise -writers 2 -readers 2 -pages 80 -count 2` produces actual synthetic data and reads it through separate subscriber sessions. A reader that falls behind sees missing pages. Its report includes completed pages, missing pages and whether it reached the writers' final position.
- `group -group NAME -member ID -next 1 -ack` runs one sampling process as a member of a shared consumer group; run two with the same `-group` to split pages, with unacked pages taken over when a member exits. `scripts/group_failover.sh` walks through the full scenario.

All these commands accept `-socket` for an explicit control path.

## Borrow and return

Run `capture -next 1 -count 1 -hold 4s -reread` to read and keep a page on loan. In a second terminal, run `call -op status` to find the pinned slot, then publish additional pages using `emit`. The first process can read the same immutable page again until its loan expires. More than one subscriber can hold the same page. Writers replace the oldest unpinned slot after finding no empty slot.

For deliberate step-by-step interaction, `call -op open -subscriber instrument -next 1` returns the subscriber ticket. Use it for `call -op borrow -session TICKET -count 2`. Copy an element of the returned `loan.pages` array as a JSON descriptor into `./shmfolio page` on stdin. Read while the loan is active. Give it back with `call -op return -session TICKET -token LOAN`. Use `call -op ack -session TICKET -through SEQUENCE` to confirm a delivered frontier. `call -op close -session TICKET` releases a session and its loans. Sending raw requests with `call -json -` also works.

The cursor moves when the pages are borrowed. Acknowledgment is a separate cumulative position. `open -session TICKET -subscriber instrument` resumes the live ticket. Borrowing can advance over overwritten or pruned pages and reports how many were absent. Use `follow -next 1` for live polling. A zero start position follows from the current head.

## Consumer groups (competing sampling processes)

Two sampling processes that open private sessions with the same subscriber name each keep their own cursor and therefore read the same pages. To consume one subscription cooperatively, join a named **consumer group**: every member process gets a distinct ticket but shares the group's dispatch and acknowledgment state.

```sh
# Terminal 1: member A (one sampling process)
./shmfolio group -socket "$sock" -group measurements -member sampler-a \
  -next 1 -count 2 -interval 20ms -ack -duration 30s > a.jsonl
# Terminal 2: member B joins the same group and receives the other pages
./shmfolio group -socket "$sock" -group measurements -member sampler-b \
  -next 1 -count 2 -interval 20ms -ack -duration 30s > b.jsonl
```

Each nonempty output line is the same `delivery` JSON as `capture`: the loan plus the decoded pages. The scheduler hands each retained, unacknowledged page to exactly one member; concurrent borrows from the same group return disjoint sequence ranges. After a batch is handled the member acknowledges its last sequence (claim-scoped) and returns the loan, so the pages are committed and never dispatched again.

Failover is built into claim ownership:

- A member that exits gracefully (`close`, which the `group` command sends on normal stop/SIGTERM) releases all its outstanding claims. Pages it had **not** acknowledged immediately return to the group pool and are borrowed by surviving members; pages already acknowledged stay committed.
- A hard crash (process killed without close) leaves the claims until the loan lease expires (`-lease` on `serve`); the periodic sweep then requeues the unacked pages the same way.
- `status` reports `groups[].members`, `in_flight_pages`, `acked_pages` and `redelivered_pages`; `events -kind group_redeliver` records each takeover.

The same flow is available over the raw protocol: `call -json -` with `{"op":"group_join","group":"measurements","subscriber":"sampler-a","next":1}` returns the member ticket, after which the usual `borrow`/`ack`/`return`/`close` operations apply. `open` also accepts a `group` field as a join shortcut, and `capture`/`follow` accept `-group NAME`.

A subscription opened without `-group` (for example `./shmfolio capture -subscriber audit -next 1 -count 64`) is a private, independent reader: its cursor is separate from every group, so it still reads the complete retained batch even while the group splits and acknowledges it. The end-to-end scenario in `scripts/group_failover.sh` exercises split delivery, graceful and lease-expiry takeover, and the independent subscription.

## Lifecycle and limits

- `call -op rotate -slots 12 -slot-bytes 8192` changes the active geometry after outstanding loans drain. A successful rotation retires the prior layout and preserves the next sequence in the current writer.
- `call -op prune -through 20` logically removes unpinned pages below 20. Held pages remain readable. A later prune can revisit the range once those loans have been returned.
- `call -op sync` flushes the active file and reports the writer's synchronized frontier. A new writer opens a fresh generation. Prior backing files can be read by explicit path while present.
- `emit -multi` uses the batch control operation, which reports the committed prefix on failure.
- The writer has a single instance lock per root. Use short private paths because Linux Unix sockets have a bounded pathname. Permissions for files and sockets assume one Unix account owns the processes.
- Page sizes are OS-page multiples. Limits on per-session loans, ring size, subscriber count, events and socket clients are reported or configurable. Loans and subscriber sessions have separate timeouts.

See [the protocol](PROTOCOL.md) for request and page details. Run `go test ./...` for tests. The native walkthrough in `scripts/smoke.sh` can reuse a built binary.

## Offline capture and reconciliation

`audit -samples` compares a logical inventory with real mapped pages, then obtains another inventory to identify concurrent changes. It can retry a changed view. It does not keep an inspection snapshot alive. `memory -touch 2` shows file-wide mincore residency alongside the observer's own RSS and PSS before and after touching the first two slots. Linux may count a shared file page as private while only one process has faulted it into its address space.

Use `archive record -socket PATH -output capture.sfa` to record the current retained window. Captures retain the original source instance, generation, sequence and per-page checksum. Repeat the command to pick up later pages from the same writer. The default sync mode writes each record before acknowledgment. Use `-recover-tail` after an interrupted append to discard an incomplete final frame. Complete records with failed checksums produce an error.

`archive list -input capture.sfa -samples` inspects the stored pages. `archive summarize -input capture.sfa -bucket 1ms` computes sensor and channel summaries in measurement-time buckets. `archive replay -input capture.sfa -socket PATH -channel temperature` sends selected stored samples to a running writer and emits receipts for their newly published sequences. Sequence, source instance, sensor, and time selectors also work for list and summarize.
