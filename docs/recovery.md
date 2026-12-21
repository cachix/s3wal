# Recovery correctness

For one log prefix, a successful manifest update is the point at which
an append takes effect. A different writer can perform that update after
the uploader crashes. A caller that loses the reply may therefore have
published a record. The [caller contract](#caller-contract) describes
which outcomes permit a retry.

This specification covers appends, writer recovery, receipt compaction
and prefix collection on an initialized S3 log. It gives safety arguments
for the protocol and an [executable model](#bounded-model) for a subset
of its transitions. The model checks a finite state space. It cannot
establish correctness of the full implementation for arbitrary histories.

## Assumptions

- The store serializes conditional creates and ETag updates on each
  object, preserves acknowledged writes and provides read-after-write
  consistency. A failed precondition leaves that request unapplied.
  An earlier request whose reply was lost may still have succeeded.
- Clients can pause, crash, lose replies or retry. A timed-out PUT can
  arrive after a later GET. Crashing discards local state and leaves
  completed store operations in place.
- Writers follow the protocol. Upload IDs distinguish independent uploads
  and digests distinguish the inputs they cover. External deletion,
  rollback, prefix reuse and concurrent restore or destruction are
  outside the contract.
- Consumers register cursors before relying on retention. Cursor discovery
  must include those registrations. Consumers advance cursors monotonically
  after persisting their checkpoints. Concurrent registration cannot undo
  an existing collection decision.

## State and invariants

Write `H` for the sequence of all published fragments, including those
already collected. This is specification state only. The store keeps
the retained part and its boundaries. Each fragment has a number, an
upload identity and a nonempty half-open record range `[start, end)`.

| State | Meaning |
| --- | --- |
| `M = (first, next, low, high, root)` | Logical manifest view. Retained fragment numbers are `[first, next)`, retained positions are `[low, high)`, and `root` selects the receipt archive. |
| `F[s]` | Current object at fragment number `s`, possibly absent. |
| `R[k]` | Individual receipt for key `k`. Absent, pending with a proposed slot and upload identity, or complete with a position. |
| `A[k]` | Completed key, payload digest and position reachable through `root`, if present. |
| `G` | Saved collection plan and its ETag, if present. |

For a fresh log all four boundaries start at 1. The following must hold
after every successful store operation, including the last one before a
crash.

1. **Contiguous history.** Publication only extends `H`. Each new fragment
   begins at the preceding end and uses the next number. All four
   boundaries are monotone. Collection preserves `next` and `high`, even
   when it retires the entire log.
2. **Retained identity.** For every `first <= s < next`, the manifest
   resolves to the original published fragment and `F[s]` still holds it.
   Objects below `first` can be absent or recreated. They cannot rejoin
   the published history.
3. **One publication per key.** Within a prefix, a key identifies at most
   one published operation in all of `H`. For an atomic batch this is one
   ordered range. For independent keys it is one record per key. Equal
   payloads can belong to distinct keys.
4. **Receipt accuracy.** A completed receipt or archive entry refers to
   that operation's original position and payload digest. Until completion,
   a published key keeps its pending claim on the winning fragment. An
   archived result takes precedence over a recreated individual claim.
5. **Safe reclamation.** Deletions preserve everything reachable from the
   current manifest and all unresolved claims without an archived result.
   Readers holding older views can still encounter deleted objects.

## Publication and recovery

The [fragment create](../src/storage.rs) and [manifest update](../src/interfaces/s3/manifest_manager.rs)
are distinct conditional writes. The table describes successful state
changes. A stale conditional update requires reconciliation against the
current state.

| Transition | Required evidence | Effect |
| --- | --- | --- |
| Upload | `F[s]` absent at conditional create | Store the encoded fragment at `s`. Leave `H` unchanged. |
| Publish or recover | Current manifest ETag, `s = next`, valid fragment starting at `high` | Append the fragment to `H`, increment `next` and set `high = end`. |
| Roll over metadata | Durable snapshot covering adjacent references | Replace those references with the snapshot pointer in the same manifest update. Preserve their order and ranges. |
| Retire | Current manifest ETag and a valid plan covering complete leading fragments | Advance `first` and `low` together. Preserve the remaining suffix. |
| Reclaim | Published boundaries cover the exact deletion plan | Remove retired objects. Clear the plan only with its matching ETag. |

**Why two writers cannot publish different winners at one slot.** Before
retirement, a successful create excludes all other creates at that path.
Any writer can validate and publish that object. Once published, the
manifest has advanced and a stale publisher cannot replace it. A delayed
create after deletion can succeed physically, but its slot is now below
`first` and can never equal `next` again.

Opening a writer probes the next deterministic path. A valid orphan
can be published with the same conditional update. An invalid orphan
blocks recovery. A read-only open leaves it alone. After an ambiguous
ordinary upload, the writer compares the entire object including its
upload ID. A missing read alone cannot rule out late delivery. A repeated
create uses the same path and bytes.

The [collector](../src/writer.rs) installs replacement snapshots before
saving `G`. A saved plan alone cannot authorize deletion. On restart the
collector verifies the plan against the manifest, finishes committed
deletions or recomputes a stale unpublished plan. An interrupted cleanup
cannot clear a successor's plan because its ETag has changed.

## Keyed retries

The [keyed writer](../src/writer/once.rs) binds a key to its payload
digest. There are three separate decisions.

1. **Authorize an upload.** Conditionally create a pending receipt or
   reconcile the existing one. Check the archive generation after creation
   and consult a changed archive before uploading. An archived key returns
   its position for the same payload and conflicts for different bytes.
2. **Identify the winner.** If the proposed slot has already been
   published, read the object and then refresh the retention boundary.
   Only a still-retained, verified fragment can supply new evidence.
   A match authorizes completion. Only a different published winner
   authorizes moving the claim to a later slot. Both changes require
   the pending receipt's ETag.
3. **Preserve the result.** A writer with publication evidence can
   finish the receipt even after retirement. A retry lacking that
   evidence checks for a concurrent receipt change before reporting
   `IdempotencyExpired`. Expiry leaves the claim unresolved.

**Why moving a claim is safe.** The previous slot already has a different
published winner. No delayed request can displace it in `H`. The receipt
ETag lets only one competing move or completion succeed. For a
[shared fragment](../src/writer/once/batch.rs), recovery checks the group
upload ID and the individual upload IDs before moving the group. It
identifies each member by upload ID, index and payload. The writer must
save every required member update before uploading the proposed batch.
After a partial move, each key can recover independently.

[Compaction](../src/writer/once/archive.rs) publishes a new immutable
archive through a manifest ETag update before deleting individual
receipts. Future generations preserve existing answers. Cleanup excludes
reachable pages and publishes a fresh root before deleting candidates.
An uncertain root update cannot authorize cleanup.

## Caller contract

| Ordinary append outcome | What the caller knows |
| --- | --- |
| `Committed(p)` | Published starting at `p`. |
| `Contended(Durable)` | Publication confirmed. Do not resubmit. |
| `Contended(Retryable)` | Safe to retry, subject to any position requirement. |
| `Contended(Indeterminate)` | Publication is unresolved. Reopen for recovery and reconcile using an application operation ID. |

For [keyed retries](operations.md#retry-a-write-safely), reuse the key,
payload and batch boundaries. Independent keys can partially succeed.
Cancellation and a lost response do not imply rollback. A consumer must
coordinate its side effects and checkpoint separately.

Progress requires a responsive store, valid data and a writer that keeps
trying. Retry budgets can run out. Admission tickets do not guarantee
fairness. Neither eventual success under sustained contention nor recovery
of every expired receipt follows from these safety properties.

## Bounded model

[The Rust model](../tests/recovery_model.rs) enumerates reachable states
for two clients retrying one key, an ordinary competitor and two one-record
slots. It uses zero-based slots internally. Clients can restart at any
step. Upload, publication, retirement, deletion, archive publication and
receipt removal are separate transitions. A competitor can recreate a
retired object with the same payload and timestamp but a different upload
identity.

The model checks retained objects against history, uniqueness of the keyed
publication, preservation of its claim and accuracy of completed results.
It assumes atomic successful manifest updates and abstracts away failed
updates, snapshot layout, batch membership, cursor selection, archive
pages and scheduling. It checks safety only.

Two negative controls remove one check at a time **in the model only**.
The [implementation tests](../tests/s3/receipt_gc.rs) exercise the
corresponding races with both checks enabled.

| Missing check | Counterexample | Implementation test |
| --- | --- | --- |
| Archive after claim | A retry sees a free tail. Compaction archives the completed key and removes its receipt. A delayed claim recreates the receipt and publishes the key again. | `archived_key_cannot_claim_a_free_tail` |
| Retention after GET | A retry selects a published slot. Collection retires it and a late PUT recreates the path. Trusting that object can move a winning claim or complete a losing one. | `recreated_fragment_with_matching_setsum_cannot_displace_a_key` |

Run the [recovery checks](testing.md#check-the-recovery-model) alongside
the [I/O simulation](../tests/simulation.rs), [ambiguous upload tests](../tests/s3/ambiguity.rs)
and [collection restart tests](../tests/s3/gc_recovery.rs).
