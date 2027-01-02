//! Exercise batch receipts at publication and retirement boundaries.
use super::{collect, competing_writers, open, pos, replay, At, PREFIX};
use s3wal::low_level::Storage;
use s3wal::Error;

async fn objects(store: &Storage) -> Vec<String> {
    store
        .list_prefix(&format!("{PREFIX}/idempotency/groups"))
        .await
        .unwrap()
}

fn members() -> Vec<(String, Vec<u8>)> {
    (0..128).map(|i| (i.to_string(), vec![23])).collect()
}

#[tokio::test]
async fn neighbor_update_preserves_cached_batch_answers_on_reload() {
    let (_, store, owner, peer) = competing_writers().await;
    let at = owner.append_keyed(members()).await.unwrap();
    // Both neighbors and members 51 and 55 occupy primary 00.
    assert_eq!(peer.append_once("178", vec![1]).await.unwrap(), pos(129));
    let path = format!("{PREFIX}/idempotency/claims/00");
    let pending = store.get(&path).await.unwrap();
    assert_eq!(owner.append_once("245", vec![2]).await.unwrap(), pos(130));
    let updated = store.get(&path).await.unwrap();
    // The writer added one row but shortened two pending members.
    assert!(updated.len() < pending.len());
    let (body, _) = updated.split_last_chunk::<4>().unwrap();
    let page: serde_json::Value = serde_json::from_slice(body).unwrap();
    let rows = page["rows"].as_object().unwrap();
    assert_eq!(rows.len(), 4);
    assert!(rows.values().all(|row| row.get("committed").is_some()));
    assert_eq!(owner.compact_receipts().await.unwrap(), 130);
    let audit = open(&store, "cold").await;
    assert_eq!(audit.append_keyed(members()).await.unwrap(), at);
    assert_eq!(audit.append_once("178", vec![1]).await.unwrap(), pos(129));
    assert_eq!(audit.append_once("245", vec![2]).await.unwrap(), pos(130));
}

#[tokio::test]
async fn reloaded_primary_can_share_completion_after_unrelated_retirement() {
    use std::sync::atomic::Ordering::Relaxed;
    let (disk, counts) = crate::meter::metered(crate::support::store());
    let (gate, store, owner, peer) = super::competing_on(disk).await;
    // Both neighbors and members 51 and 55 use primary 00. Leave the
    // peer with a stale ETag, then change the archive during the reload.
    peer.append_once("178", vec![1]).await.unwrap();
    owner.append_once("245", vec![2]).await.unwrap();
    let batch = gate
        .hold(At::ReceiptConflict, peer.append_keyed(members()))
        .await;
    assert_eq!(owner.compact_receipts().await.unwrap(), 2);
    counts.manifest_gets.store(0, Relaxed);
    gate.resume.notify_one();
    let at = batch.await.unwrap();
    assert_eq!(counts.manifest_gets.load(Relaxed), 1);
    assert_eq!(at, (3..131).map(pos).collect::<Vec<_>>());
    assert_eq!(objects(&store).await.len(), 1);

    collect(&owner, 131).await;
    let audit = open(&store, "cold").await;
    assert_eq!(audit.append_keyed(members()).await.unwrap(), at);
    assert_eq!(audit.compact_receipts().await.unwrap(), 128);
    assert!(objects(&store).await.is_empty());
    let fresh = open(&store, "archived").await;
    assert_eq!(fresh.append_keyed(members()).await.unwrap(), at);
    assert_eq!(fresh.append_once("245", vec![2]).await.unwrap(), pos(2));
}

#[tokio::test]
async fn reload_rechecks_archived_members_before_publishing() {
    let (gate, store, owner, peer) = competing_writers().await;
    let at = owner.append_keyed(members()).await.unwrap();
    let retry = gate
        .hold(At::BeforeClaim, peer.append_keyed(members()))
        .await;
    assert_eq!(owner.compact_receipts().await.unwrap(), 128);
    gate.resume.notify_one();
    assert_eq!(retry.await.unwrap(), at);
    assert!(objects(&store).await.is_empty());
    assert_eq!(crate::receipts::live_receipts(&store, PREFIX).await, 0);
    assert_eq!(replay(&store, 1).await, [23; 128]);
}

#[tokio::test]
async fn losing_the_slot_during_reload_keeps_completion_on_pages() {
    let (gate, store, owner, peer) = competing_writers().await;
    owner.append_once("178", vec![1]).await.unwrap();
    let batch = gate
        .hold(At::ReceiptRead, peer.append_keyed(members()))
        .await;
    assert_eq!(owner.append(vec![2]).await.unwrap(), pos(2));
    gate.resume.notify_one();
    let at = batch.await.unwrap();
    assert_eq!(at, (3..131).map(pos).collect::<Vec<_>>());
    assert!(objects(&store).await.is_empty());
    collect(&owner, 131).await;
    assert_eq!(
        open(&store, "cold")
            .await
            .append_keyed(members())
            .await
            .unwrap(),
        at
    );
}

#[tokio::test]
async fn members_survive_collection_and_reversed_retry() {
    let (_, store, owner, peer) = competing_writers().await;
    let stale = open(&store, "stale").await;
    let at = owner.append_keyed(members()).await.unwrap();
    assert_eq!(objects(&store).await.len(), 1);
    collect(&owner, 129).await;
    assert_eq!(stale.append_once("7", vec![23]).await.unwrap(), pos(8));
    assert_eq!(peer.append_once("101", vec![23]).await.unwrap(), pos(102));
    let fresh = open(&store, "fresh").await;
    assert!(matches!(
        fresh.append_once("17", vec![24]).await,
        Err(Error::IdempotencyConflict)
    ));
    let mut records = members();
    records.reverse();
    let mut expected = at.clone();
    expected.reverse();
    assert_eq!(fresh.append_keyed(records).await.unwrap(), expected);
    let live = crate::receipts::live_receipts(&store, PREFIX).await;
    assert_eq!(fresh.compact_receipts().await.unwrap(), live);
    assert_eq!(crate::receipts::live_receipts(&store, PREFIX).await, 0);
    assert!(objects(&store).await.is_empty());
    assert_eq!(owner.append_keyed(members()).await.unwrap(), at);
    assert_eq!(
        open(&store, "tail").await.append(vec![42]).await.unwrap(),
        pos(129)
    );
    assert_eq!(replay(&store, 129).await, [42]);
}

#[tokio::test]
async fn collection_recovers_cancelled_shared_completions() {
    for point in [At::BeforeGroup, At::GroupStored] {
        use std::sync::atomic::Ordering::Relaxed;
        let (disk, counts) = crate::meter::metered(crate::support::store());
        let (gate, store, owner, peer) = super::competing_on(disk).await;
        drop(gate.hold(point, owner.append_keyed(members())).await);
        assert_eq!(peer.append_once("7", vec![23]).await.unwrap(), pos(8));
        counts.group_gets.store(0, Relaxed);
        counts.fragment_gets.store(0, Relaxed);
        collect(&owner, 129).await;
        assert_eq!(counts.group_gets.load(Relaxed), 1);
        assert_eq!(
            counts.fragment_gets.load(Relaxed),
            usize::from(matches!(point, At::BeforeGroup))
        );
        let fresh = open(&store, "cold").await;
        let result = fresh.append_once("53", vec![23]).await;
        assert_eq!(result.unwrap(), pos(54));
        assert_eq!(fresh.append(vec![99]).await.unwrap(), pos(129));
    }
}

#[tokio::test]
async fn retry_rechecks_completion_after_losing_the_fragment() {
    for compaction in [false, true] {
        let (gate, store, owner, peer) = competing_writers().await;
        let publish = gate
            .hold(At::BeforeGroup, owner.append_keyed(members()))
            .await;
        let retry = gate
            .hold(At::BeforeFragment, peer.append_once("7", vec![23]))
            .await;
        gate.resume.notify_one();
        assert_eq!(publish.await.unwrap()[7], pos(8));
        if compaction {
            drop(
                gate.hold(At::BeforeReceiptUpdate, owner.compact_receipts())
                    .await,
            );
            assert!(objects(&store).await.is_empty());
        }
        collect(&owner, 129).await;
        gate.resume.notify_one();
        let outcome = retry.await;
        assert_eq!(
            open(&store, "cold")
                .await
                .append_once("7", vec![23])
                .await
                .unwrap(),
            pos(8)
        );
        assert_eq!(outcome.unwrap(), pos(8));
    }
}

#[tokio::test]
async fn compaction_resumes_on_either_side_of_group_deletion() {
    for point in [At::Published, At::BeforeReceiptUpdate] {
        let (gate, store, owner, peer) = competing_writers().await;
        let at = owner.append_keyed(members()).await.unwrap();
        collect(&owner, 129).await;
        drop(gate.hold(point, owner.compact_receipts()).await);
        assert_eq!(peer.append_once("100", vec![23]).await.unwrap(), pos(101));
        let next = open(&store, "next").await;
        next.compact_receipts().await.unwrap();
        assert_eq!(next.append_keyed(members()).await.unwrap(), at);
        assert_eq!(crate::receipts::live_receipts(&store, PREFIX).await, 0);
        assert!(objects(&store).await.is_empty());
    }
}

#[tokio::test]
async fn overlapping_compactors_can_lose_the_group_before_or_after_reading_it() {
    for point in [At::BeforeGroupRead, At::GroupRead, At::BeforeManifest] {
        let (gate, store, owner, peer) = competing_writers().await;
        let positions = owner.append_keyed(members()).await.unwrap();
        collect(&owner, 129).await;
        let slow = gate.hold(point, owner.compact_receipts()).await;
        assert_eq!(peer.compact_receipts().await.unwrap(), 128);
        assert!(objects(&store).await.is_empty());
        gate.resume.notify_one();
        slow.await.unwrap();
        let recovered = open(&store, "recovered").await;
        assert_eq!(recovered.append_keyed(members()).await.unwrap(), positions);
        assert_eq!(recovered.compact_receipts().await.unwrap(), 0);
        assert_eq!(recovered.append(vec![42]).await.unwrap(), pos(129));
    }
}

#[tokio::test]
async fn group_validation_precedes_retry_and_retirement() {
    let (_, store, writer, peer) = competing_writers().await;
    writer.append_keyed(members()).await.unwrap();
    let path = objects(&store).await.pop().unwrap();
    let bytes = store.get(&path).await.unwrap();
    let mut broken = (*bytes).clone();
    broken[0] ^= 1;
    store
        .put_bytes(&path, broken, Default::default())
        .await
        .unwrap();
    assert!(matches!(
        peer.append_once("7", vec![23]).await,
        Err(Error::InvalidReceipt)
    ));
    assert!(matches!(
        writer.compact_receipts().await,
        Err(Error::InvalidReceipt)
    ));
    assert_eq!(crate::receipts::live_receipts(&store, PREFIX).await, 128);
    store
        .put_bytes(&path, (*bytes).clone(), Default::default())
        .await
        .unwrap();
    assert_eq!(writer.compact_receipts().await.unwrap(), 128);
    assert_eq!(peer.append_once("7", vec![23]).await.unwrap(), pos(8));
}

#[tokio::test]
async fn retirement_preserves_a_new_group_claimed_during_publication() {
    let (gate, store, owner, _) = competing_writers().await;
    let first = owner.append_keyed(members()).await.unwrap();
    let compact = gate
        .hold(At::BeforeManifest, owner.compact_receipts())
        .await;
    let more: Vec<_> = (128..256).map(|i| (i.to_string(), vec![24])).collect();
    let second = owner.append_keyed(more.clone()).await.unwrap();
    assert_eq!(objects(&store).await.len(), 2);
    gate.resume.notify_one();
    assert_eq!(compact.await.unwrap(), first.len());
    assert_eq!(objects(&store).await.len(), 1);
    assert_eq!(
        crate::receipts::live_receipts(&store, PREFIX).await,
        second.len()
    );
    collect(&owner, 257).await;
    let audit = open(&store, "audit").await;
    assert_eq!(audit.append_keyed(members()).await.unwrap(), first);
    assert_eq!(audit.append_keyed(more).await.unwrap(), second);
    assert_eq!(audit.compact_receipts().await.unwrap(), second.len());
    assert!(objects(&store).await.is_empty());
}

#[tokio::test]
async fn existing_member_forces_page_completion_with_corrected_indices() {
    let (_, store, owner, peer) = competing_writers().await;
    assert_eq!(owner.append_once("7", vec![23]).await.unwrap(), pos(1));
    let at = peer.append_keyed(members()).await.unwrap();
    let mut expected = (2..=128).map(pos).collect::<Vec<_>>();
    expected.insert(7, pos(1));
    assert_eq!(at, expected);
    assert!(objects(&store).await.is_empty());
    collect(&peer, 129).await;
    let audit = open(&store, "audit").await;
    assert_eq!(audit.append_keyed(members()).await.unwrap(), expected);
}

#[tokio::test]
async fn a_gap_between_verified_groups_requires_the_other_claim_pages() {
    use std::sync::atomic::Ordering::Relaxed;
    for gap in [false, true] {
        let (disk, counts) = crate::meter::metered(crate::support::store());
        let (gate, _) = super::measured(disk);
        // Both groups have members on primary 3f. Reopen before each write
        // so the collector must account for the entire retained range.
        let first = crate::handles::open(gate.clone(), PREFIX).await.unwrap();
        first.append_keyed(members()).await.unwrap();
        if gap {
            let solo = crate::handles::open(gate.clone(), PREFIX).await.unwrap();
            drop(
                gate.hold(At::Published, solo.append_once("gap", vec![42]))
                    .await,
            );
        }
        let second = crate::handles::open(gate.clone(), PREFIX).await.unwrap();
        second
            .append_keyed((128..256).map(|i| (i.to_string(), vec![23])).collect())
            .await
            .unwrap();
        let gc = crate::handles::open(gate.clone(), PREFIX).await.unwrap();
        counts.claim_gets.store(0, Relaxed);
        counts.group_gets.store(0, Relaxed);
        counts.fragment_gets.store(0, Relaxed);
        collect(&gc, 257 + u64::from(gap)).await;
        assert_eq!(counts.group_gets.load(Relaxed), 2);
        assert_eq!(counts.fragment_gets.load(Relaxed), usize::from(gap));
        let pages = counts.claim_gets.load(Relaxed);
        if gap {
            assert!(pages > 1);
            let fresh = crate::handles::open(gate, PREFIX).await.unwrap();
            assert_eq!(fresh.append_once("gap", vec![42]).await.unwrap(), pos(129));
        } else {
            assert_eq!(pages, 1);
        }
    }
}

// Reopen for each batch to put pending members of different uploads on
// the same pages. Cancel between publishing a fragment and storing its group.
async fn interleaved_gc(batches: usize, width: usize, crash: bool, rtt_ms: u16) -> (usize, usize) {
    use std::sync::atomic::Ordering::Relaxed;
    let requests = crate::requests::Requests::default();
    let (disk, counts) =
        crate::meter::metered(crate::support::store_with_connector(requests.clone()));
    let (gate, _) = super::measured(disk);
    let entries = |i: usize| {
        (i * width..(i + 1) * width)
            .map(|k| (k.to_string(), vec![k as u8; 4096]))
            .collect()
    };
    for i in 0..batches {
        let w = crate::handles::open(gate.clone(), PREFIX).await.unwrap();
        let write = w.append_keyed(entries(i));
        if crash {
            drop(gate.hold(At::BeforeGroup, write).await);
        } else {
            write.await.unwrap();
        }
    }
    let fresh = crate::handles::open(gate.clone(), PREFIX).await.unwrap();
    let reader = fresh.reader(Default::default()).await.unwrap();
    let cutoff = pos((batches * width + 1) as u64);
    assert_eq!(reader.next_position().await.unwrap(), cutoff);
    reader
        .update_intrinsic_cursor(cutoff, 1, "gc", false)
        .await
        .unwrap();
    for c in [
        &counts.group_gets,
        &counts.claim_gets,
        &counts.fragment_gets,
        &counts.manifest_gets,
    ] {
        c.store(0, Relaxed);
    }
    requests.rtt_ms.store(rtt_ms.into(), Relaxed);
    requests.take();
    let start = std::time::Instant::now();
    fresh
        .garbage_collect(&Default::default(), None)
        .await
        .unwrap();
    let us = start.elapsed().as_micros();
    let http = requests.take().iter().sum::<u64>();
    requests.rtt_ms.store(0, Relaxed);
    let groups = counts.group_gets.load(Relaxed);
    let fragments = counts.fragment_gets.load(Relaxed);
    eprintln!("interleaved batches={batches} width={width} crash={crash} rtt_ms={rtt_ms} pages={} groups={groups} fragments={fragments} manifests={} http={http} us={us}", counts.claim_gets.load(Relaxed),counts.manifest_gets.load(Relaxed));
    let audit = crate::handles::open(gate, PREFIX).await.unwrap();
    assert_eq!(
        audit
            .reader(Default::default())
            .await
            .unwrap()
            .oldest_position()
            .await
            .unwrap(),
        cutoff
    );
    for i in 0..batches {
        let actual = audit.append_keyed(entries(i)).await.unwrap();
        assert_eq!(
            actual,
            (i * width..(i + 1) * width)
                .map(|k| pos(k as u64 + 1))
                .collect::<Vec<_>>()
        );
    }
    assert_eq!(
        audit
            .reader(Default::default())
            .await
            .unwrap()
            .next_position()
            .await
            .unwrap(),
        cutoff
    );
    (groups, fragments)
}

#[tokio::test]
async fn interleaved_claims_reuse_verified_uploads() {
    assert_eq!(interleaved_gc(8, 32, false, 0).await, (8, 0));
    assert_eq!(interleaved_gc(4, 32, true, 0).await, (4, 4));
}

#[tokio::test]
#[ignore = "receipt GC benchmark with interrupted batches"]
async fn interleaved_gc_workloads() {
    let rtt_ms = crate::requests::Requests::configured_rtt_ms(
        std::env::var_os("S3WAL_TEST_ENDPOINT").is_some(),
    )
    .unwrap();
    for (n, width, crash) in [
        (16, 32, false),
        (2, 128, true),
        (4, 128, true),
        (16, 32, true),
    ] {
        interleaved_gc(n, width, crash, rtt_ms).await;
    }
}

#[tokio::test]
async fn eviction_rechecks_slots_and_preserves_every_member() {
    use std::sync::atomic::Ordering::Relaxed;
    let (disk, counts) =
        crate::meter::metered(std::sync::Arc::new(object_store::memory::InMemory::new()));
    let (gate, _) = super::measured(disk);
    let entries = |i: usize| {
        vec![
            ((2 * i).to_string(), vec![1]),
            ((2 * i + 1).to_string(), vec![1]),
        ]
    };
    // Enough interleaved pairs to force eviction. Equal payloads make
    // both the upload identity and the member index significant.
    for i in 0..48 {
        let w = crate::handles::open(gate.clone(), PREFIX).await.unwrap();
        drop(gate.hold(At::Published, w.append_keyed(entries(i))).await);
    }
    let fresh = crate::handles::open(gate.clone(), PREFIX).await.unwrap();
    counts.fragment_gets.store(0, Relaxed);
    collect(&fresh, 97).await;
    assert!(counts.fragment_gets.load(Relaxed) > 48);
    let audit = crate::handles::open(gate, PREFIX).await.unwrap();
    for i in 0..48 {
        let start = (2 * i + 1) as u64;
        assert_eq!(
            audit.append_keyed(entries(i)).await.unwrap(),
            [pos(start), pos(start + 1)]
        );
    }
}

#[tokio::test]
async fn writers_advance_the_tail_during_repair_of_interleaved_batches() {
    use crate::gc_recovery::{open_with_profile, SMALL_SNAPSHOTS};
    use s3wal::Profile;

    let (gate, store) = super::network();
    let entries = |batch: u64| {
        (batch * 32..batch * 32 + 32)
            .map(|id| (id.to_string(), vec![id as u8]))
            .collect()
    };
    for batch in 0..4 {
        let owner = open(&store, "interrupted").await;
        drop(
            gate.hold(At::BeforeGroup, owner.append_keyed(entries(batch)))
                .await,
        );
    }
    let gc = open(&store, "collector").await;
    super::advance_cursor(&gc, 129).await;
    let options = Default::default();
    let repair = gate
        .hold(At::BeforeReceiptUpdate, gc.garbage_collect(&options, None))
        .await;

    // Key 70 occupies primary 3f, the first page GC tries to update.
    // Help that member and change the manifest before resuming the stale CAS.
    let a = open_with_profile(&store, "a", Profile::MultiWriter, SMALL_SNAPSHOTS).await;
    let b = open_with_profile(&store, "b", Profile::MultiWriter, SMALL_SNAPSHOTS).await;
    assert_eq!(a.append_once("70", vec![70]).await.unwrap(), pos(71));
    let (left, right) = tokio::join!(a.append_keyed(entries(4)), b.append_keyed(entries(5)));
    let suffix: Vec<_> = left.unwrap().into_iter().chain(right.unwrap()).collect();
    gate.resume.notify_one();
    let repair = gate.hold(At::ReceiptConflict, repair).await;
    gate.resume.notify_one();
    match repair.await {
        Ok(()) => (),
        Err(
            Error::LogContentionFailure
            | Error::LogContentionRetry
            | Error::GarbageCollectionPrecondition(_),
        ) => {
            open(&store, "resume")
                .await
                .garbage_collect(&options, None)
                .await
                .unwrap();
        }
        Err(e) => panic!("unexpected collection failure: {e:?}"),
    }
    let live = replay(&store, 129).await;
    assert_eq!(live.len(), 64);
    for (i, at) in suffix.iter().enumerate() {
        assert_eq!(live[(*at - pos(129)) as usize], (128 + i) as u8);
    }

    let cleanup = open(&store, "cleanup").await;
    collect(&cleanup, 193).await;
    assert!(replay(&store, 193).await.is_empty());
    let audit = open(&store, "audit").await;
    let stable = audit.manifest_and_witness().await.unwrap();
    let mut actual = Vec::new();
    for batch in 0..6 {
        actual.extend(audit.append_keyed(entries(batch)).await.unwrap());
    }
    assert_eq!(actual, (1..129).map(pos).chain(suffix).collect::<Vec<_>>());
    assert_eq!(audit.manifest_and_witness().await.unwrap(), stable);
}
