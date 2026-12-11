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
| open | subscriber, next, optional session, optional channel | New or resumed position; a nonempty channel binds the subscription to one channel |
| heartbeat | session | Position with refreshed idle deadline |
| borrow | session, count | Loan ticket, descriptors and reader position |
| return | session, token | Updated position |
| ack | session, through | Updated acknowledged frontier |
| close | session | Retire registry entry and release its outstanding loans |

A `batch` has a channel and a nonempty array of samples. A sample contains an integer nanosecond timestamp, finite numeric reading, unsigned sensor ID and optional flags. Timestamps within a page can be out of order.

An `open` request may carry `channel`. A session opened with a channel is filtered: each `borrow` scans the ordered logical directory from the session cursor, loans at most `count` pages whose descriptor channel equals the bound channel, and pins only those pages. Pages of other channels are crossed in sequence order; the cursor advances past them as usual, but they are neither included in the loan nor counted in `missing`. Sequence numbers absent from the directory (pruned or overwritten before the cursor reached them) still contribute to `missing`. A session opened without `channel` is a full subscription: every retained page is borrowed in sequence order with the original gap accounting. The channel binding is part of the ticket; resuming with a different nonempty channel is an error, and the opened position and loan envelope echo the effective `channel`. A filtered subscription and a separate full subscription may be open at the same time and each maintains its own cursor and pins.

Page descriptors contain the absolute local path, generation, logical sequence, physical slot, byte offset, layout, sample count and checksum. Consumers verify these fields against the mapped data. Layout is uniform within one generation. Files are little-endian in the supported Linux amd64 baseline. The first eight bytes are the publication sequence word. The rest of the 80-byte header includes the signature, version, counts, generation, sequence, payload length, checksum and commit and sample time bounds. Payload begins with UTF-8 channel bytes and is followed by fixed 24-byte records. Records use a 64-bit timestamp, 64-bit float, 32-bit sensor and 32-bit flags. Checksum uses Castagnoli CRC over the immutable header fields and payload.

The writer's directory controls readability. The same physical slot can carry different sequence identities over time. Only a current loan guarantees that a retained page stays stable during a read. An inspector using a direct region path can see publications that no longer exist in the logical directory. The physical reader checks the publication sequence before and after decoding, and compares it against the descriptor when supplied.
