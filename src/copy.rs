use object_store::Attributes;

use crate::interfaces::s3::{manifest_manager::install_snapshot, ManifestReservation};
use crate::interfaces::{FragmentPointer, FragmentPublisher, ManifestManagerFactory};
use crate::{Error, Fragment, Limits, LogPosition, LogReaderTrait, Manifest};

const PAGE_FILES: u64 = 256;
const IN_FLIGHT_FILES: usize = 8;
const IN_FLIGHT_BYTES: u64 = 4 * 1024 * 1024;

/// Copy whole fragments overlapping the requested suffix from a fixed manifest.
///
/// Read at most 256 descriptors per page. Transfer up to eight fragments or
/// 4 MiB of encoded data at a time, allowing one larger fragment for progress.
/// The destination publishes only after all fragments and snapshots are durable.
///
/// A missing source manifest returns [Error::UninitializedLog] before any
/// destination writes. An initialized empty log can still be copied.
///
/// Use a fresh destination prefix and a publisher and factory from the same
/// call to [`crate::create_s3_factories`]. A nonempty copy reserves the
/// destination before uploading. If interrupted, check for a completed
/// manifest before retrying with a fresh prefix.
pub async fn copy<
    P: FragmentPointer,
    FP: FragmentPublisher<FragmentPointer = P>,
    MF: ManifestManagerFactory<FragmentPointer = P>,
>(
    reader: &dyn LogReaderTrait,
    offset: LogPosition,
    fragment_publisher: &FP,
    manifest_factory: MF,
    fragment_attributes: Option<Attributes>,
) -> Result<(), Error> {
    let reference = reader.manifest().await?.ok_or(Error::UninitializedLog)?;
    let tail = reference.next_write_timestamp();
    let mut from = offset.max(reference.oldest_timestamp());
    let mut manifest = Manifest::new_empty("copy task");
    if from >= tail {
        crate::interfaces::validate_log_target(
            manifest_factory.manifest_target(),
            fragment_publisher,
        )?;
        manifest.initial_offset = Some(tail);
        manifest.initial_seq_no = Some(
            reference
                .next_fragment_seq_no()
                .ok_or_else(|| Error::internal(file!(), line!()))?,
        );
        return manifest_factory.init_manifest(&manifest).await;
    }

    let limits = Limits {
        max_files: Some(PAGE_FILES),
        ..Limits::UNLIMITED
    };
    let policy = manifest_factory.snapshot_options();
    let mut reservation = None;
    while from < tail {
        let mut more = false;
        let page = reader
            .scan_with_cache(&reference, from, limits, &mut more)
            .await?;
        let first = page
            .first()
            .ok_or_else(|| Error::CorruptManifest("missing copy range".into()))?;
        let end = page.last().unwrap().limit;
        if first.start > from
            || first.limit <= from
            || end <= from
            || end > tail
            || more != (end < tail)
        {
            return Err(Error::CorruptManifest("incomplete copy range".into()));
        }
        if reservation.is_none() {
            manifest.initial_offset = Some(first.start);
            manifest.initial_seq_no = Some(first.seq_no);
            reservation =
                Some(ManifestReservation::reserve(&manifest_factory, fragment_publisher).await?);
        }

        // Each scan checks sequence numbers within its own page. Check
        // the join here, without rescanning the growing root per fragment.
        if !manifest.can_apply_fragment(first) {
            return Err(Error::CorruptManifest("noncontiguous copy".into()));
        }
        transfer_page(reader, fragment_publisher, &fragment_attributes, &page).await?;
        for fragment in page {
            manifest.apply_fragment(fragment);
        }
        while let Some(snapshot) = manifest.generate_snapshot(policy, "copy task") {
            install_snapshot(
                fragment_publisher.storage(),
                fragment_publisher.prefix(),
                Default::default(),
                &snapshot,
            )
            .await?;
            manifest.apply_snapshot(&snapshot)?;
        }
        from = end;
    }
    reservation
        .ok_or_else(|| Error::internal(file!(), line!()))?
        .publish(&manifest)
        .await
}

// Keep the read and its matching upload in the same future. A stalled
// destination therefore applies backpressure to the next source read.
async fn transfer_page<FP: FragmentPublisher>(
    reader: &dyn LogReaderTrait,
    fragment_publisher: &FP,
    fragment_attributes: &Option<Attributes>,
    mut remaining: &[Fragment],
) -> Result<(), Error> {
    while !remaining.is_empty() {
        let mut budget = IN_FLIGHT_BYTES;
        let count = remaining
            .iter()
            .take(IN_FLIGHT_FILES)
            .take_while(|f| {
                if let Some(next) = budget.checked_sub(f.num_bytes) {
                    budget = next;
                    true
                } else {
                    false
                }
            })
            .count()
            .max(1);
        let (batch, rest) = remaining.split_at(count);
        futures::future::try_join_all(batch.iter().map(|fragment| {
            let attributes = fragment_attributes.clone();
            async move {
                let pointer = FP::FragmentPointer::try_create(fragment.seq_no, fragment.start)
                    .ok_or_else(|| Error::internal(file!(), line!()))?;
                let (_, messages, _, ts) = reader.read_records(fragment).await?;
                let messages = messages.into_iter().map(|(_, data)| data).collect();
                fragment_publisher
                    .upload_fragment(&pointer, messages, attributes, ts)
                    .await
                    .map_err(ManifestReservation::upload_error)?;
                Ok::<_, Error>(())
            }
        }))
        .await?;
        remaining = rest;
    }
    Ok(())
}
