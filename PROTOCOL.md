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
| open | subscriber, next, optional session, optional group | New or resumed position; with `group` it joins that consumer group as a member |
| group_join | group, optional subscriber (member name), next | Member ticket plus a `group` snapshot of the shared subscription |
| heartbeat | session | Position with refreshed idle deadline |
| borrow | session, count | Loan ticket, descriptors and reader position |
| return | session, token | Updated position |
| ack | session, through | Updated acknowledged frontier |
| close | session | Retire registry entry and release its outstanding loans |

A `group_join` (or `open` carrying `group`) creates or joins a named consumer group. The returned `position.session` is an ordinary subscriber ticket: `borrow`, `ack`, `return`, `heartbeat` and `close` work unchanged, but the server routes group-member borrows through the group scheduler. Pages are dispatched to at most one member at a time; each loan is a claim pinned in the directory. An `ack` whose `through` lies in a member's outstanding claim commits that claim's sequences to the group; acknowledged sequences are skipped by every later dispatch. Returning or closing a member releases its claims: acknowledged claims are dropped, while unacknowledged claims return to the shared pool and are handed to other members (immediately on `close`/`return`, or when the loan lease expires after a crash). The group's `start` sequence applies only when the group is first created; joining an existing group does not rewind it. A plain `open` without `group` remains a private subscription with its own cursor and reads the full retained stream independently of any group. `status` includes a `groups` array with per-group members, active claims, in-flight and acknowledged page counts and redelivery totals; group events use kinds `group_join`, `group_borrow`, `group_ack` and `group_redeliver`.

A `batch` has a channel and a nonempty array of samples. A sample contains an integer nanosecond timestamp, finite numeric reading, unsigned sensor ID and optional flags. Timestamps within a page can be out of order.

Page descriptors contain the absolute local path, generation, logical sequence, physical slot, byte offset, layout, sample count and checksum. Consumers verify these fields against the mapped data. Layout is uniform within one generation. Files are little-endian in the supported Linux amd64 baseline. The first eight bytes are the publication sequence word. The rest of the 80-byte header includes the signature, version, counts, generation, sequence, payload length, checksum and commit and sample time bounds. Payload begins with UTF-8 channel bytes and is followed by fixed 24-byte records. Records use a 64-bit timestamp, 64-bit float, 32-bit sensor and 32-bit flags. Checksum uses Castagnoli CRC over the immutable header fields and payload.

The writer's directory controls readability. The same physical slot can carry different sequence identities over time. Only a current loan guarantees that a retained page stays stable during a read. An inspector using a direct region path can see publications that no longer exist in the logical directory. The physical reader checks the publication sequence before and after decoding, and compares it against the descriptor when supplied.
