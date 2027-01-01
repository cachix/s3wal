//! Wide batches can skip the ticket writes only while the same handle
//! owns the last publication and the queue is empty.
use super::{competing_writers, open, pos, At, PREFIX};
use crate::gc_recovery::{open_with_profile, SMALL_SNAPSHOTS};
use s3wal::Profile;
use std::sync::{atomic::Ordering::Relaxed, Arc};
use tokio::{sync::Barrier, time::Duration};

fn batch(id: u8) -> Vec<(String, Vec<u8>)> {
    (0..32).map(|i| (format!("{id}-{i}"), vec![id])).collect()
}

#[tokio::test]
async fn empty_queue_and_unchanged_tail_skip_only_ticket_writes() {
    let (gate, _, owner, peer) = competing_writers().await;
    peer.append_keyed(batch(0)).await.unwrap();
    assert_eq!(gate.ticket_puts.load(Relaxed), 1);
    // Neither the LIST nor the fresh manifest GET can finish alone.
    *gate.handoff.lock().unwrap() = Some(Arc::new(Barrier::new(2)));
    let at = tokio::time::timeout(Duration::from_secs(10), peer.append_keyed(batch(1)))
        .await
        .expect("serialized idle probe")
        .unwrap();
    assert_eq!(at[0], pos(33));
    assert!(gate.handoff.lock().unwrap().is_none());
    assert_eq!(gate.ticket_lists.load(Relaxed), 2);
    assert_eq!(gate.ticket_puts.load(Relaxed), 1);

    // An ordinary write changes the tail without leaving any ticket.
    assert_eq!(owner.append(vec![42]).await.unwrap(), pos(65));
    assert_eq!(peer.append_keyed(batch(2)).await.unwrap()[0], pos(66));
    assert_eq!(gate.ticket_puts.load(Relaxed), 2);
    assert_eq!(gate.ticket_lists.load(Relaxed), 4);
    gate.fail_next_ticket_list.store(true, Relaxed);
    assert_eq!(peer.append_keyed(batch(3)).await.unwrap()[0], pos(98));
    assert_eq!(gate.ticket_puts.load(Relaxed), 3);
    assert_eq!(gate.ticket_lists.load(Relaxed), 6);
}

#[tokio::test]
async fn returning_writer_queues_behind_a_visible_newcomer() {
    let (gate, store, _, peer) = competing_writers().await;
    peer.append_keyed(batch(0)).await.unwrap();
    let other = open_with_profile(&store, "other", Profile::MultiWriter, SMALL_SNAPSHOTS).await;
    let newcomer = gate
        .hold(At::BeforeCreate, other.append_keyed(batch(1)))
        .await;
    let returning = gate
        .hold(At::BeforeTicketHead, peer.append_keyed(batch(2)))
        .await;
    assert_eq!(
        store
            .list_prefix(&format!("{PREFIX}/admission"))
            .await
            .unwrap()
            .len(),
        2
    );
    // The optimistic manifest still ended at 33. Admission must discard it.
    gate.resume.notify_one();
    assert_eq!(newcomer.await.unwrap()[0], pos(33));
    gate.resume.notify_one();
    assert_eq!(returning.await.unwrap()[0], pos(65));
    assert_eq!(gate.ticket_puts.load(Relaxed), 3);
}

#[tokio::test]
async fn newcomer_after_empty_probe_can_win_and_force_a_ticketed_move() {
    let (gate, store, _, peer) = competing_writers().await;
    peer.append_keyed(batch(0)).await.unwrap();
    let other = open_with_profile(&store, "other", Profile::MultiWriter, SMALL_SNAPSHOTS).await;
    let returning = gate
        .hold(At::BeforeCreate, peer.append_keyed(batch(1)))
        .await;
    assert_eq!(gate.ticket_puts.load(Relaxed), 1);
    let winner = other.append_keyed(batch(2)).await.unwrap();
    assert_eq!(winner[0], pos(33));
    gate.resume.notify_one();
    let moved = returning.await.unwrap();
    assert_eq!(moved[0], pos(65));
    assert_eq!(gate.ticket_puts.load(Relaxed), 3);
    // A displaced batch cannot renew the idle hint.
    assert_eq!(peer.append_keyed(batch(3)).await.unwrap()[0], pos(97));
    assert_eq!(gate.ticket_puts.load(Relaxed), 4);
    assert_eq!(peer.compact_receipts().await.unwrap(), 128);
    let audit = open(&store, "audit").await;
    assert_eq!(audit.append_keyed(batch(1)).await.unwrap(), moved);
    assert_eq!(audit.append_keyed(batch(2)).await.unwrap(), winner);
}
