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
| snapshot | label | Open a fixed read-only physical-ring view; returns its ticket, layout, captured generation and head |
| snapshot_segment | session or ticket, from/offset/cursor, count/size | Verify one segment of the frozen view: per-slot state, header metadata and stored/actual CRC |
| snapshot_close | session or ticket | Release the view and its frozen slot image |

A `batch` has a channel and a nonempty array of samples. A sample contains an integer nanosecond timestamp, finite numeric reading, unsigned sensor ID and optional flags. Timestamps within a page can be out of order.

Page descriptors contain the absolute local path, generation, logical sequence, physical slot, byte offset, layout, sample count and checksum. Consumers verify these fields against the mapped data. Layout is uniform within one generation. Files are little-endian in the supported Linux amd64 baseline. The first eight bytes are the publication sequence word. The rest of the 80-byte header includes the signature, version, counts, generation, sequence, payload length, checksum and commit and sample time bounds. Payload begins with UTF-8 channel bytes and is followed by fixed 24-byte records. Records use a 64-bit timestamp, 64-bit float, 32-bit sensor and 32-bit flags. Checksum uses Castagnoli CRC over the immutable header fields and payload.

The writer's directory controls readability. The same physical slot can carry different sequence identities over time. Only a current loan guarantees that a retained page stays stable during a read. An inspector using a direct region path can see publications that no longer exist in the logical directory. The physical reader checks the publication sequence before and after decoding, and compares it against the descriptor when supplied.

## Inspection snapshots

A plain sequence of `inspect`/physical reads can mix slots from different publication times because the writer turns the ring between requests. A `snapshot` open fixes one read-only view of the **whole physical ring**: the service copies every slot's bytes while holding the writer lock, so the image is one coherent instant even though later publications replace live slots. The open result carries a random ticket, the active instance and generation, the layout, the writer head (`next_sequence`) captured at open, and expiry timestamps.

`snapshot_segment` pages through that frozen image by zero-based slot range (`from`/`offset`/`cursor` plus `count`/`size`; count defaults to 16 and clamps at the ring end). Each returned slot reports `state` (`present`, `empty`, `invalid`), its frozen publication `sequence`, the parsed `metadata` header, and `checksum_stored`/`checksum_actual` with `checksum_ok`. Segment envelopes echo the same ticket, generation and `captured_ns`, and carry `next`/`done` cursors plus `present`/`empty`/`invalid`/`checksum_valid` tallies. Repeated segments and segments requested long after open verify exactly the same bytes.

Snapshots are an inspection resource separate from subscriber sessions: opening one creates no registry session, consumes neither the subscriber limit nor any per-session loan quota, and adds no directory pins. The writer therefore keeps allocating and advancing normally while a snapshot is open (a full ring turnover never returns `pinned` because of the view). Snapshot tickets have their own idle TTL (`-snapshot-ttl`, default two minutes; each segment refreshes it) and a concurrency limit (`-snapshots`, default 16); the periodic sweep expires abandoned views. `snapshot_close` deletes the ticket and drops the frozen image immediately; service shutdown releases all views. The `view`, `view_open`, `view_segment`, `view_close`, `snapshot_open`, `snapshot_next`, `snapshot_read`, `snapshot_check`, `snapshot_close`, `snapshot_release`, `inspect_segment`, `inspect_next` and `inspect_close` op spellings are accepted as aliases for the three actions. The CLI `shmfolio snapshot` runs the full segmented walk in one process (and has `open`, `segment`, `close` subcommands); `inspect -snapshot` uses the same flow.
