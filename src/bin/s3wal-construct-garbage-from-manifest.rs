use std::str::FromStr;

use s3wal::low_level::{FragmentSeqNo, Garbage};
use s3wal::LogPosition;

fn main() {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    if args.len() != 3 {
        eprintln!("USAGE: s3wal-construct-garbage-from-manifest MANIFEST FRAG_SEQ_NO OFFSET");
        std::process::exit(13);
    }
    let manifest_bytes = std::fs::read(&args[0]).unwrap();
    let manifest = s3wal::low_level::Manifest::decode(&manifest_bytes).unwrap();
    let seq_no = u64::from_str(&args[1]).unwrap();
    let offset = u64::from_str(&args[2]).unwrap();
    eprintln!("{manifest:#?}");
    eprintln!("seq_no: {seq_no:#?}");
    eprintln!("offset: {offset:#?}");
    let garbage = Garbage::bug_patch_construct_garbage_from_manifest(
        &manifest,
        FragmentSeqNo::from_u64(seq_no),
        LogPosition::from_offset(offset),
    );
    println!("{}", serde_json::to_string(&garbage).unwrap());
}
