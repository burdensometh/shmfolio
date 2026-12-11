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
| gaps | subscriber | Unconfirmed sequences no longer held by the ring |
| close | session | Retire the ticket and release its outstanding loans |

A subscriber name identifies a durable subscription; a session ticket is a
temporary mount on that subscription. The acknowledged frontier belongs to
the subscription, not the ticket. Opening without a ticket after the previous
ticket was closed or expired resumes at `acked + 1`, so confirmed pages are
never redelivered while pages that were only borrowed are sent again as long
as the ring still retains them. An explicit `next` may only move forward of
the acknowledged frontier. One subscriber has at most one active session:
resume the live ticket or close it before opening another. Each subscription
tracks its own frontier independently.

Borrow advances the session's read cursor over whatever the ring currently
retains. Sequences between the cursor and the first retained page (overwritten
by ring wrap, removed by prune, or lost in a rotation) are counted as
`missing`, skipped in order, and also exposed by `gaps` as inclusive
`from`/`through` ranges over the subscription's unconfirmed window
`[max(start, acked+1), head]`. `gaps` works from the subscriber name alone, so
it remains answerable after the reading session has expired. Position objects
carry the same `gaps` snapshot and the subscription's original `start`.

A `batch` has a channel and a nonempty array of samples. A sample contains an integer nanosecond timestamp, finite numeric reading, unsigned sensor ID and optional flags. Timestamps within a page can be out of order.

Page descriptors contain the absolute local path, generation, logical sequence, physical slot, byte offset, layout, sample count and checksum. Consumers verify these fields against the mapped data. Layout is uniform within one generation. Files are little-endian in the supported Linux amd64 baseline. The first eight bytes are the publication sequence word. The rest of the 80-byte header includes the signature, version, counts, generation, sequence, payload length, checksum and commit and sample time bounds. Payload begins with UTF-8 channel bytes and is followed by fixed 24-byte records. Records use a 64-bit timestamp, 64-bit float, 32-bit sensor and 32-bit flags. Checksum uses Castagnoli CRC over the immutable header fields and payload.

The writer's directory controls readability. The same physical slot can carry different sequence identities over time. Only a current loan guarantees that a retained page stays stable during a read. An inspector using a direct region path can see publications that no longer exist in the logical directory. The physical reader checks the publication sequence before and after decoding, and compares it against the descriptor when supplied.
