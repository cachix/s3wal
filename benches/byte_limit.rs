//! Run with cargo bench --locked --bench byte_limit. No object store required.
use s3wal::low_level::{scan_from_manifest, Fragment, FragmentSeqNo, Limits, Manifest, Setsum};
use s3wal::LogPosition;
use std::{hint::black_box, time::Instant};

fn main() {
    println!("fragments,retained,median_ns");
    for n in [1_000_u64, 4_000, 8_000, 16_000] {
        let mut manifest = Manifest::new_empty("byte-limit");
        for i in 1..=n {
            let seq_no = FragmentSeqNo::from_u64(i);
            manifest.apply_fragment(Fragment {
                seq_no,
                path: s3wal::low_level::unprefixed_fragment_path(seq_no),
                start: LogPosition::from_offset(i),
                limit: LogPosition::from_offset(i + 1),
                num_bytes: 1024,
                setsum: Setsum::default(),
            });
        }
        for keep in [1, n / 2, n - 1, n] {
            let limits = Limits {
                max_records: Some(n),
                max_bytes: Some(keep * 1024),
                ..Limits::UNLIMITED
            };
            let mut samples = [0; 11];
            for duration in &mut samples {
                let start = Instant::now();
                let result = scan_from_manifest(
                    black_box(&manifest),
                    LogPosition::from_offset(1),
                    black_box(limits),
                )
                .unwrap();
                *duration = start.elapsed().as_nanos();
                assert_eq!(result, manifest.fragments[..keep as usize]);
            }
            samples.sort_unstable();
            println!("{n},{keep},{}", samples[samples.len() / 2]);
        }
    }
}
