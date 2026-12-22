use object_store::Attributes;
use setsum::Setsum;

use crate::interfaces::s3::ManifestReservation;
use crate::interfaces::{FragmentPointer, FragmentPublisher, ManifestManagerFactory};
use crate::{Error, Limits, LogPosition, LogReaderTrait, Manifest};

/// Copy a log from one prefix to another.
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
    let mut short_read = false;
    let fragments = reader
        .scan_with_cache(&reference, offset, Limits::UNLIMITED, &mut short_read)
        .await?;
    if short_read {
        tracing::error!("short_read in unlimited copy");
        return Err(Error::internal(file!(), line!()));
    }
    if !fragments.is_empty() {
        let reservation =
            ManifestReservation::reserve(&manifest_factory, fragment_publisher).await?;
        let mut futures = vec![];
        for fragment in fragments.into_iter() {
            let pointer: P = P::try_create(fragment.seq_no, fragment.start)
                .ok_or_else(|| Error::internal(file!(), line!()))?;
            let fragment_attributes = fragment_attributes.clone();
            futures.push(async move {
                let (_, messages, _, ts) = match reader.read_records(&fragment).await {
                    Ok(x) => x,
                    Err(err) => return Err(err),
                };
                let messages = messages.into_iter().map(|(_, d)| d).collect::<Vec<_>>();
                fragment_publisher
                    .upload_fragment(&pointer, messages, fragment_attributes, ts)
                    .await
                    .map_err(ManifestReservation::upload_error)?;
                Ok(fragment)
            });
        }
        let fragments = futures::future::try_join_all(futures).await?;
        let setsum = fragments
            .iter()
            .map(|x| x.setsum)
            .fold(Setsum::default(), |x, y| x + y);
        let collected = Setsum::default();
        let acc_bytes = fragments.iter().map(|x| x.num_bytes).sum::<u64>();
        let initial_offset = fragments.iter().map(|f| f.start).min();
        let initial_seq_no = fragments.iter().map(|f| f.seq_no).min();
        let manifest = Manifest {
            gc_plan_digest: None,
            receipt_archive: None,
            setsum,
            collected,
            acc_bytes,
            writer: "copy task".to_string(),
            snapshots: vec![],
            fragments,
            initial_offset,
            initial_seq_no,
        };
        reservation.publish(&manifest).await?;
    } else {
        crate::interfaces::validate_log_target(
            manifest_factory.manifest_target(),
            fragment_publisher,
        )?;
        let setsum = Setsum::default();
        let collected = Setsum::default();
        let acc_bytes = 0;
        let manifest = Manifest {
            gc_plan_digest: None,
            receipt_archive: None,
            setsum,
            collected,
            acc_bytes,
            writer: "zero-copy task".to_string(),
            snapshots: vec![],
            fragments: vec![],
            initial_offset: Some(reference.next_write_timestamp()),
            initial_seq_no: reference.next_fragment_seq_no(),
        };
        if manifest.initial_offset.is_some() && manifest.initial_seq_no.is_none() {
            return Err(Error::internal(file!(), line!()));
        }
        manifest_factory.init_manifest(&manifest).await?;
    }
    Ok(())
}
