//! Real manifest updates and independently stalled ticket deletes.
use super::*;
use crate::{
    gc_recovery::{open, replay},
    receipt_gc::{queued_on, queued_pair},
};
use s3wal::low_level::Storage;
use s3wal::LogPosition;
use tokio::sync::oneshot;

// Hold only the owner's background task. The same client must remain
// free to delete an expired predecessor before releasing its own ticket.
async fn hold_cleanup(client: &Tickets) -> oneshot::Sender<()> {
    let (release, wait) = oneshot::channel();
    let mut pending = client.pending.lock().await;
    assert!(pending.task.is_none());
    assert!(pending.resume.replace(wait).is_none());
    release
}

#[derive(Clone, Copy)]
enum Resume {
    AfterMiss,
    AfterExpiry,
}

async fn overwritten_hint(resume: Resume) {
    let disk = crate::support::store();
    let raw = Arc::new(Storage::new(disk.clone()));
    let old = Arc::new(Tickets::new(disk.clone(), Mode::Paced));
    let (_, _, _, publisher) = queued_on(old.clone()).await;
    old.drain().await.unwrap();
    let middle = Arc::new(Tickets::new(disk.clone(), Mode::Paced));
    let (_, _, ordinary, passing) = queued_pair(middle.clone(), 3, ["third", "fourth"]).await;
    middle.drain().await.unwrap();
    let new = Arc::new(Tickets::new(disk.clone(), Mode::Paced));
    let (_, _, _, successor) = queued_pair(new.clone(), 5, ["fifth", "sixth"]).await;
    new.drain().await.unwrap();

    // Each queued writer lost a real slot. Hold the publisher's cleanup
    // while another writer clears the hint or replaces it with its own.
    let release_old = hold_cleanup(&old).await;
    assert_eq!(
        publisher.append_once("seventh", vec![7]).await.unwrap(),
        LogPosition::from_offset(7)
    );
    let first = hint(&*disk).await.unwrap().expect("unpublished ticket");
    let overwrite = match resume {
        Resume::AfterMiss => ordinary,
        Resume::AfterExpiry => passing,
    };
    assert_eq!(
        overwrite.append_once("eighth", vec![8]).await.unwrap(),
        LogPosition::from_offset(8)
    );
    middle.drain().await.unwrap();
    let replacement = hint(&*disk).await.unwrap();
    match resume {
        Resume::AfterMiss => assert_eq!(replacement, None),
        Resume::AfterExpiry => {
            assert_ne!(replacement.unwrap(), first);
            assert_eq!(middle.hints.visible.load(Relaxed), 1);
        }
    }
    assert_eq!(sweep(&*disk, Mode::Paced).await.unwrap(), 0);
    assert_eq!(disk.head(&first).await.unwrap().size, 0);

    let release_new = hold_cleanup(&new).await;
    let probes = new.hints.probes.load(Relaxed);
    let hits = new.hints.hits.load(Relaxed);
    let mut append = std::pin::pin!(successor.append_once("ninth", vec![9]));
    // A fourth lookup means the first three missed and the physical HEAD
    // still found the old ticket. Keep the append pending at this point.
    tokio::select! {
        result = &mut append => panic!("passed an unreleased predecessor: {result:?}"),
        _ = async {
            while new.hints.probes.load(Relaxed) < probes + 4 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        } => {}
    }
    let second = new.claim.lock().unwrap().as_ref().unwrap().path.clone();
    assert!(first < second);
    assert_eq!(disk.head(&first).await.unwrap().size, 0);
    assert_eq!(disk.head(&second).await.unwrap().size, 0);
    let position = match resume {
        Resume::AfterMiss => {
            release_old.send(()).unwrap();
            old.drain().await.unwrap();
            append.await.unwrap()
        }
        Resume::AfterExpiry => {
            // The successor must expire the old ticket itself. A duplicate
            // delete after publication must leave the new key alone.
            let position = append.await.unwrap();
            assert!(matches!(
                disk.head(&first).await,
                Err(Error::NotFound { .. })
            ));
            release_old.send(()).unwrap();
            old.drain().await.unwrap();
            position
        }
    };
    assert_eq!(position, LogPosition::from_offset(9));
    assert_eq!(new.hints.hits.load(Relaxed), hits);
    assert_eq!(disk.head(&second).await.unwrap().size, 0);
    assert_eq!(hint(&*disk).await.unwrap(), Some(second));
    release_new.send(()).unwrap();
    new.drain().await.unwrap();
    assert!(raw
        .list_prefix(&format!("{PREFIX}/admission"))
        .await
        .unwrap()
        .is_empty());
    let retry = open(&raw, "retry").await;
    for (id, name) in [(7, "seventh"), (8, "eighth"), (9, "ninth")] {
        assert_eq!(
            retry.append_once(name, vec![id]).await.unwrap(),
            LogPosition::from_offset(id.into())
        );
    }
    assert_eq!(replay(&raw, 1).await, [1, 2, 3, 4, 5, 6, 7, 8, 9]);
}

#[tokio::test]
async fn lost_hint_waits_for_the_delayed_delete() {
    tokio::time::timeout(Duration::from_secs(15), overwritten_hint(Resume::AfterMiss))
        .await
        .expect("stalled after delayed deletion");
}

#[tokio::test]
async fn lost_hint_expires_before_the_late_delete() {
    tokio::time::timeout(
        Duration::from_secs(15),
        overwritten_hint(Resume::AfterExpiry),
    )
    .await
    .expect("stalled waiting for ticket expiry");
}
