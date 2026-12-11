# Local control and mapped pages

Requests and responses are UTF-8 JSON objects separated by a newline. One connection supports a sequence of requests and ordered responses. A response includes `protocol: 1` and echoes the requested operation. Failure includes an error code and message. Operations using a subscriber ticket require an active registry entry. Loan tokens label a specific borrow and are valid for their original session only.

| Request op | Input | Result |
| --- | --- | --- |
| ping | None | Acknowledgment |
| status | None | Instance, active layout, pool, sessions and counters |
| inventory | None | Retained pages in sequence order |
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

When every ring slot is pinned by an outstanding loan, a `publish` or `publish_many` request joins a server-side FIFO writer queue and blocks instead of racing for a slot. Slots are admitted in queue order as loans are returned, leases are reaped, or `prune` empties slots; sequence assignment follows admission order, so a later writer cannot take a just-returned slot ahead of a writer that waited longer. A canceled request (context cancellation or a closed client connection) is purged from the queue before admission and does not block later waiters; queue admission only selects slots with zero pins, so pages held by readers are never overwritten to make room. Borrow, return, status, events and all other operations continue to be served while writers wait. `status` reports a `publish_queue` object with `depth`, `enqueued`, `admitted` and `canceled`, and the event journal records `writer_queued` and `writer_canceled` events.
