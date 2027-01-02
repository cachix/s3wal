//! Control the predecessor's width and which claim pages it changes.
use super::{competing_on, open, pos, At, Gate, PREFIX};
use crate::gc_recovery::{open_with_profile, SMALL_SNAPSHOTS};
use aws_lc_rs::digest::{digest, SHA256};
use s3wal::low_level::S3LogWriter;
use s3wal::{Error, LogPosition, Profile};
use std::{collections::BTreeMap, future::Future, sync::atomic::Ordering::Relaxed};

fn primaries(batch: u8) -> Vec<(String, Vec<u8>)> {
    let mut keys = BTreeMap::new();
    for i in 0.. {
        let key = format!("{batch}-{i}");
        let shard = digest(&SHA256, key.as_bytes()).as_ref()[0] >> 2;
        keys.entry(shard).or_insert(key);
        if keys.len() == 64 {
            break;
        }
    }
    keys.into_values().map(|key| (key, vec![batch])).collect()
}

// Make the waiter see an older ticket. Return before it reads the new tail.
async fn behind<'a>(
    gate: &Gate,
    leader: &S3LogWriter,
    first: Vec<(String, Vec<u8>)>,
    waiter: &'a S3LogWriter,
    next: Vec<(String, Vec<u8>)>,
) -> impl Future<Output = Result<Vec<LogPosition>, Error>> + 'a {
    let first = gate
        .hold(At::BeforeCreate, leader.append_keyed(first))
        .await;
    let next = gate
        .hold(At::BeforeTicketHead, waiter.append_keyed(next))
        .await;
    gate.resume.notify_one();
    first.await.unwrap();
    gate.resume.notify_one();
    next
}

#[tokio::test]
async fn queued_writer_refreshes_stale_primaries_without_failed_puts() {
    let (disk, counts) = crate::meter::metered(crate::support::store());
    let (gate, store, _, waiter) = competing_on(disk).await;
    let leader = open_with_profile(&store, "leader", Profile::MultiWriter, SMALL_SNAPSHOTS).await;
    waiter.append_keyed(primaries(0)).await.unwrap();
    waiter.append_keyed(primaries(1)).await.unwrap();
    assert_eq!(counts.claim_gets.load(Relaxed), 0);

    // At the cutoff, refresh all 64 pages, including the 16 still current.
    let mut previous = primaries(2);
    previous.truncate(48);
    let next = behind(&gate, &leader, previous, &waiter, primaries(3)).await;
    counts.claim_gets.store(0, Relaxed);
    counts.claim_puts.store(0, Relaxed);
    counts.manifest_gets.store(0, Relaxed);
    let positions = next.await.unwrap();
    assert_eq!(positions, (177..241).map(pos).collect::<Vec<_>>());
    assert_eq!(counts.claim_gets.load(Relaxed), 64);
    assert_eq!(counts.claim_puts.load(Relaxed), 64);
    assert_eq!(counts.manifest_gets.load(Relaxed), 2);
    assert_eq!(
        store
            .list_prefix(&format!("{PREFIX}/idempotency/groups"))
            .await
            .unwrap()
            .len(),
        4
    );
    assert_eq!(waiter.compact_receipts().await.unwrap(), 240);
    let audit = open(&store, "audit").await;
    assert_eq!(audit.append_keyed(primaries(3)).await.unwrap(), positions);
}

#[tokio::test]
async fn a_short_predecessor_does_not_trigger_extra_reads() {
    let (disk, counts) = crate::meter::metered(crate::support::store());
    let (gate, store, _, waiter) = competing_on(disk).await;
    let leader = open_with_profile(&store, "leader", Profile::MultiWriter, SMALL_SNAPSHOTS).await;
    let mut first = primaries(0);
    // Just below the cutoff, the remaining 17 keys still form a wide batch.
    let second = first.split_off(47);
    let next = behind(&gate, &leader, first, &waiter, second).await;
    counts.manifest_gets.store(0, Relaxed);
    assert_eq!(next.await.unwrap()[0], pos(48));
    assert_eq!(counts.claim_gets.load(Relaxed), 0);
    assert_eq!(counts.manifest_gets.load(Relaxed), 1);
}

#[tokio::test]
async fn refresh_after_retirement_rechecks_the_archive_before_publication() {
    let (gate, store, _, waiter) = super::competing_writers().await;
    let leader = open_with_profile(&store, "leader", Profile::MultiWriter, SMALL_SNAPSHOTS).await;
    let next = behind(&gate, &leader, primaries(0), &waiter, primaries(0)).await;
    let retry = gate.hold(At::ManifestRead, next).await;
    // Every refreshed page is now empty. Even 64 successful first PUTs
    // cannot establish absence at the manifest read preceding compaction.
    assert_eq!(leader.compact_receipts().await.unwrap(), 64);
    gate.resume.notify_one();
    assert_eq!(retry.await.unwrap(), (1..65).map(pos).collect::<Vec<_>>());
    assert_eq!(crate::receipts::live_receipts(&store, PREFIX).await, 0);
    assert_eq!(leader.append(vec![42]).await.unwrap(), pos(65));
}
