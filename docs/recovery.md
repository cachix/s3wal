# Recovery correctness

For one log prefix, a successful manifest update is the point at which
an append takes effect. A different writer can perform that update after
the uploader crashes. A caller that loses the reply may therefore have
published a record. The [caller contract](#caller-contract) describes
which outcomes permit a retry.

This specification covers appends, writer recovery, receipt compaction
and prefix collection on an initialized S3 log. It gives safety arguments
for the protocol and [executable checks](#bounded-model) for two finite
sets of transitions. These checks cannot establish correctness of the
full implementation for arbitrary histories.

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
| `R[k]` | Logical receipt row for key `k`. Absent, pending with a proposed slot and upload identity, or complete with a position. |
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
   A batch receipt is deletable only after publication of every answer
   in the archive. Readers holding older views can still encounter
   deleted objects.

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

Different bytes at `F[s]` exclude the original upload only if the slot
has not been retired. Read `M` **after** observing the mismatch. If
`first <= s` and `low <= start`, monotonic retention proves the competing
object was still protected from deletion at the time of the comparison.
Otherwise a stale writer could have recreated the key after the original
upload was published and collected. Return `Indeterminate` in that case
or if the fresh manifest cannot be read.

The [collector](../src/writer.rs) installs replacement snapshots before
saving `G`. A saved plan alone cannot authorize deletion. On restart the
collector verifies the plan against the manifest, finishes committed
deletions or recomputes a stale unpublished plan. An interrupted cleanup
cannot clear a successor's plan because its ETag has changed.

## Keyed retries

The [keyed writer](../src/writer/once.rs) binds a key to its payload
digest. There are three separate decisions.

1. **Authorize an upload.** Conditionally create a pending receipt or
   reconcile the existing one. Normally the writer checks the archive
   generation and proposed slot in one manifest read after creation.
   [Some batches](#independently-keyed-batches) can use a read taken
   before creation. An archived key returns its position for the same
   payload and conflicts for different bytes.
2. **Identify the winner.** If the proposed slot has already been
   published, read the object and then refresh the retention boundary.
   Only a still-retained, verified fragment can supply new evidence.
   A match authorizes completion. Only a different published winner
   authorizes moving the claim to a later slot. Both changes require
   the exact pending row and its page's current ETag.
3. **Preserve the result.** A writer with publication evidence can
   finish the receipt even after retirement. A retry lacking that
   evidence checks for a concurrent receipt change before reporting
   `IdempotencyExpired`. Expiry leaves the claim unresolved.

**Why moving a claim is safe.** The previous slot already has a different
published winner. No delayed request can displace it in `H`. Two writers
can read the same claim, but only one can replace the same page version.
After a conflict the loser reloads the page. It can reapply its change
only if the original row still matches, including the upload identities
and member index. Unrelated row changes cannot authorize a move.

A full page must be sealed before a new key can descend. A sealed page
never admits a new row and its routing marker survives retirement.
Together these rules keep a live claim on one path. The bounded models
use logical rows. The [storage tests](../tests/s3/receipt_gc.rs) also
exercise conflicts between different keys sharing a page.

[Compaction](../src/writer/once/archive.rs) publishes a new immutable
archive through a manifest ETag update before removing the archived
rows by conditional page update. Future generations preserve existing
answers. Cleanup excludes reachable pages and publishes a fresh root
before deleting candidates.
An uncertain root update cannot authorize cleanup.

### Independently keyed batches

**When one manifest read suffices.** With more than 16 candidates the
writer reads the manifest before claiming. The handle serializes keyed
writes and groups each primary page once. Compaction must acquire the
same lock to cache a retired page and skips that step when the lock is
busy. Each cached primary used without a refresh therefore predates the
manifest read. If the writer uses no page reads and every first
conditional write inserts all its keys into the primary page, none of
those keys was live there at the read.

- A successful create proves the page never existed. Even empty pages
  survive retirement.
- A successful update uses the cached ETag of an unsealed page missing
  those keys. Sealing is permanent. Adding and then removing a key
  would increment the page's retirement counter, changing the bytes
  even on stores that compute the ETag from the contents.

The archive at that read already accounts for all earlier retirements.
The conditional fragment create still arbitrates a race for the slot,
and the manifest update still checks the publication boundary. If a
claim needs a page read, finds an existing key or descends to a child,
the writer rechecks the manifest before uploading new claims. This
includes a [refresh after waiting](DESIGN.md#retry-identity-and-receipts)
even when the first PUT succeeds. Compaction could have archived the
key and emptied the page between the manifest GET and the page GET.

For `append_keyed`, publishing a fragment makes all its records visible
together. The [writer](../src/writer/once/batch.rs) can complete the keys
by page or by one immutable batch receipt. A crash can leave a different
subset of keys pending at each stage.

| Stage | What a retry must respect |
| --- | --- |
| Claim | A pending member has an individual upload ID and a group upload ID with an index. A solo retry competes at the same slot. |
| Correct indices | Removing already completed keys shifts later indices. Persist each correction before uploading. A retry holding a provisional index must still match the original row under a page ETag check. |
| Move | Verify that neither the group nor any individual member won the old slot. Each member must accept its new group identity and index. A failed update prevents the group upload. |
| Complete | Resolve each key to its own record. A completed key can move into the archive while another key in the same fragment still needs publication evidence. |

**Shared completion.** Each primary must insert all its proposed rows
in one successful conditional write. A failed write followed by a
reload can still meet this condition. After a reload, the writer
rechecks the manifest, resolves any newly archived keys and abandons the
original group if any of its keys were archived. An unrelated archive
update preserves the group's membership. A peer taking the slot forces
the writer to reconcile or move the group.

If publication succeeds on the first attempt, each original member
index matches the record at that index in the fragment. The writer
can persist these answers together under the group upload ID,
even if a peer has already completed an individual member. The writer
acknowledges the group only after a successful create or an exact
readback. A pending row with a matching group answer represents a
completed logical receipt. A later page write may store the same
answer directly under the original ETag.

The compactor publishes the answers in the archive before deleting
the group or retiring the claim rows. Concurrent compactors can repeat
the same answers. A retry that missed completion before reading the
fragment must check the group again before reporting expiry, even if
the claim page is unchanged. If the group has disappeared, a subsequent
manifest read observes any archive publication that allowed its removal.
The [batch receipt tests](../tests/s3/receipt_gc/groups.rs) pause retries
and compactors across these transitions. The two-key model below
exercises the page completion path.

For example, suppose an unrelated writer wins slot 1. A solo retry moves
`a` to slot 2 and stops before uploading. The group moves `b` to slot 2
but loses the conditional update for `a`. Both receipts name slot 2, yet
only `b` identifies the proposed group. If the group uploaded anyway,
`a` could treat the published pair as an unrelated winner and move again.
Recovering each key separately prevents that duplicate.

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

### Single key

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

### Two independent keys

The [batch model](../tests/recovery_model/batch.rs) explores a separate
state space with three fragment slots, one group proposal at a time,
individual retries and an unrelated writer. The two keys have identical
payloads. A previously completed input shifts their provisional indices
from 1 and 2 to 0 and 1. The model can pause the group between any two
receipt updates, publish an orphan, retire a prefix and archive individual
results.

The expected position of each key comes from the history of published
uploads, expressed as a slot and record index. Each key must appear at
most once. Its pending receipt must still identify its winning upload,
and completed and archived receipts must point to its exact position.

The model also checks the same half-completed batch with and without a
publisher that retained proof of publication. After collection, a fresh
retry cannot resolve the pending member. A publisher with proof and the
matching ETag can still finish it. The implementation test
`half_completed_batch_survives_compaction_and_collection` exercises both
outcomes.

Three more negative controls change only the batch model.

| Missing check | Counterexample | Implementation test |
| --- | --- | --- |
| Individual upload IDs | A member wins alone and is published again after a group move. | `displaced_batch_never_moves_a_member_that_won_alone` |
| Every member update succeeded | A group publishes with only one matching receipt. The other member retries at a new position. | `partial_move_with_a_free_slot_requires_individual_recovery` |
| Exact claim and page ETag on completion | A provisional index still names a record with identical bytes, but it belongs to the other key. | `stale_member_index_cannot_complete_an_identical_neighbor` |

The batch model treats archival as a single transition and assumes
conditional creation and manifest publication. It omits archive page
updates, physical deletion, concurrent group proposals and retry timing.
The single-key and batch checks do not enumerate all combinations of their
respective transitions.

Run the [recovery checks](testing.md#check-the-recovery-model) alongside
the [randomized maintenance races](testing.md#stress-overlapping-batches-and-maintenance),
[I/O simulation](../tests/simulation.rs), [ambiguous upload tests](../tests/s3/ambiguity.rs)
and [collection restart tests](../tests/s3/gc_recovery.rs).
