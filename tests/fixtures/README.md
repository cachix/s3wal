# Frozen s3wal objects

The files under `v2/` are the objects stored by
[`a7834e9`](https://github.com/cachix/s3wal/commit/a7834e9f4408e825f292dec085023697dfa99e06)
with the log prefix stripped. The test restores them into an empty in-memory
store. Keep the original bytes intact. Add a separate directory for each
future format so a writer and reader that change together cannot hide a
compatibility break.

The `registry-v1/` fixture encodes the same compaction checkpoint in
the shared registry with a fixed revision and no in-flight collection.
The storage-format test verifies the checkpoint against the frozen
`v2/cursor/compaction.json` before substituting the registry. All other
objects come directly from `v2/`. The GC recovery suite separately
checks that collection refuses a prefix with a legacy cursor object.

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
