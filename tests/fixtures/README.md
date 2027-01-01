# Frozen s3wal objects

The `v5/` fixture contains a complete log with its prefix stripped.
It uses fragment and snapshot bytes from
[`a7834e9`](https://github.com/cachix/s3wal/commit/a7834e9f4408e825f292dec085023697dfa99e06).
The captured receipt fields were independently encoded as checksummed
claim pages. The fixture has a v5 manifest and the equivalent compaction
checkpoint in `cursor/REGISTRY`. The test restores the objects unchanged into an
empty store. Keep the bytes fixed so changing both the reader and
the writer cannot hide a format change.

Both v5 root objects were encoded independently from the captured v4
fields with Python's big-endian `struct.pack` and `zlib.crc32`, following
the [binary layout](../../docs/DESIGN.md#binary-manifest). The other
objects retain their captured bytes.

The writer used the name `baseline` and both snapshot rollover thresholds
were 2. The capture used the following writes in order.

| Offsets | Operation | Payloads |
| --- | --- | --- |
| 1, 2 | Batch keyed by `retired` | `[0]`, `[1]` |
| 3 to 5 | Batch keyed by `batch` | `[]`, `[0, 255, 1]`, `b"wal"` |
| 6 | Write keyed by `single` | `[42]` |
| 7 to 11 | Five separate writes | One byte each, from 4 through 8 |

The collector advanced the intrinsic cursor to 3 and retired the first
fragment. A final `append_keyed` wrote `left` and `right`, both with payload
`[7]`, at 12 and 13. The capture stopped after the manifest write and before
either receipt was completed. Retrying in reverse order checks that recovery
can distinguish two identical records.

The retained log starts at fragment 2, spans nested snapshots and ends at
fragment 9. A full scrub covers 442 bytes in eight fragments.

## Frozen receipt archives

The `archive/` fixture has a 17-row packed page and a one-link
directory with a Bloom filter and no runs. The writer appended 16
independently keyed records in one call. Key `order-i` had the single
byte `i` for `i` from 0 through 15. The atomic batch `pair` then wrote
`[16]` and `[17]` at positions 17 and 18.

The writer compacted the 17 receipts, advanced the intrinsic cursor
to 19 and collected both fragments. The archive is the only remaining
record of those positions. The test restores the capture, retries the
keys, adds a new receipt and checks the compacted log after reopening.

## Frozen shared receipt

The `groups/` fixture was captured from `f820687` with writer ID
`baseline`. A single `append_keyed` submitted keys `group-0` through
`group-16` with the corresponding single-byte payloads 0 through 16.
The writer advanced the intrinsic cursor to 18 and collected the only
fragment before closing. Sixteen primary pages and one shared receipt
remain. No archive exists yet.

The 1,121 bytes of the S3WG v1 object were independently checked with
Python's `struct`, `hashlib` and `zlib`. The encoder test compares every
byte. The restore test retries records in reverse order, checks a
duplicate and a conflicting payload, compacts, reopens and appends.
