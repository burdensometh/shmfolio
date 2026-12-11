# Local control and mapped pages

Requests and responses are UTF-8 JSON objects separated by a newline. One connection supports a sequence of requests and ordered responses. A response includes `protocol: 1` and echoes the requested operation. Failure includes an error code and message. Operations using a subscriber ticket require an active registry entry. Loan tokens label a specific borrow and are valid for their original session only.

| Request op | Input | Result |
| --- | --- | --- |
| ping | None | Acknowledgment |
| status | None | Instance, active layout, pool, sessions and counters |
| inventory | None | Retained pages in sequence order |
| retention | None | Retained window, sequence frontier, synchronization point and known gaps |
| residency | None | OS-page residency for the current mapping |
| events | after, count, kind | Cursor-relative event window |
| check | None | Verify current logical directory, mapped data and outstanding pins |
| publish | batch | Visible descriptor |
| publish_many | batches | Committed prefix and optional failure |
| rotate | layout | New generation and layout after the old loans drain |
| prune | through | Descriptors removed with sequence below the supplied boundary |
| sync | None | Active generation and synchronized frontier |
| open | subscriber, next, optional session | New or resumed position |
| heartbeat | session | Position with refreshed idle deadline |
| borrow | session, count | Loan ticket, descriptors and reader position |
| return | session, token | Updated position |
| ack | session, through | Updated acknowledged frontier |
| close | session | Retire registry entry and release its outstanding loans |

A `batch` has a channel and a nonempty array of samples. A sample contains an integer nanosecond timestamp, finite numeric reading, unsigned sensor ID and optional flags. Timestamps within a page can be out of order.

Page descriptors contain the absolute local path, generation, logical sequence, physical slot, byte offset, layout, sample count and checksum. Consumers verify these fields against the mapped data. Layout is uniform within one generation. Files are little-endian in the supported Linux amd64 baseline. The first eight bytes are the publication sequence word. The rest of the 80-byte header includes the signature, version, counts, generation, sequence, payload length, checksum and commit and sample time bounds. Payload begins with UTF-8 channel bytes and is followed by fixed 24-byte records. Records use a 64-bit timestamp, 64-bit float, 32-bit sensor and 32-bit flags. Checksum uses Castagnoli CRC over the immutable header fields and payload.

The writer's directory controls readability. The same physical slot can carry different sequence identities over time. Only a current loan guarantees that a retained page stays stable during a read. An inspector using a direct region path can see publications that no longer exist in the logical directory. The physical reader checks the publication sequence before and after decoding, and compares it against the descriptor when supplied.

## Restart and recovery

A writer keeps a small `.writer.state` sidecar in its root recording the active generation, its geometry, the next sequence to assign, the synchronized boundary and any known gaps. On startup the writer reopens that generation instead of erasing it. Each slot is verified by its publication word, header and checksum; a page that still verifies is retained and appears in `inventory`, while a position that was assigned but is damaged, torn by an interrupted write, or absent is reported as a gap and is never reassigned. `retention` returns the retained window (`oldest`..`newest`), the next sequence, the synchronized boundary and the gap list. A `borrow` also reports, in `loan.gaps`, the known gaps between the reader's previous cursor and the pages it receives, alongside `loan.missing`.

Sequence numbers are global and monotonic for a writer: a restart continues from the recovered frontier, a `rotate` continues the same stream into the new generation, and `prune` records the deliberately removed boundary so it is not mistaken for damage. If the recorded region file is missing, the writer keeps the frontier, opens a fresh generation above every prior one, and reports the lost window as a gap. A `sync` makes the frontier durable; without it, pages already in the page cache survive a process crash, but a machine crash can lose the most recent unsynchronized tail, which recovers as a gap rather than a reissued sequence.
