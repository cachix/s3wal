"""Run Casita's existing publication cases in a disposable Cargo workspace."""

import argparse
import contextlib
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
S3WAL = HERE.parents[1]


def cut(text, start, end, replacement=""):
    i = text.index(start)
    return text[:i] + replacement + text[text.index(end, i) :]


def prepare(casita):
    suite = casita / "benchmarks/experiments/slatedb/src"
    if not all((suite / name).is_file() for name in ("publication.rs", "meter.rs")):
        raise SystemExit(f"Casita's wal3-publication suite is required under {suite}")
    Path("Cargo.toml").write_text(
        '[workspace]\nresolver = "3"\nmembers = ["crates/casita", "driver"]\n'
        'exclude = ["crates/s3wal"]\n'
    )
    shutil.copy(casita / "Cargo.lock", "Cargo.lock")
    shutil.copytree(
        casita / "crates/casita",
        "crates/casita",
        ignore=shutil.ignore_patterns("target"),
    )
    shutil.copytree(casita / "docs/src/content/docs", "docs/src/content/docs")
    for item in ["src", "benches", "tests"]:
        shutil.copytree(S3WAL / item, Path("crates/s3wal") / item)
    for item in ["Cargo.toml", "README.md"]:
        shutil.copy(S3WAL / item, "crates/s3wal")

    # Casita's shard and pin backends also use these two storage helpers.
    p = Path("crates/s3wal/src/storage.rs")
    s = p.read_text().replace("pub(crate) fn update(", "pub fn update(")
    p.write_text(
        s.replace("pub(crate) async fn delete_many(", "pub async fn delete_many(")
    )
    p = Path("crates/casita/Cargo.toml")
    s = cut(
        p.read_text(),
        "# Chroma's",
        "# Security floors",
        'wal3 = { package="s3wal", path="../s3wal", features=["test-support"], optional=true }\n',
    )
    for dep in ["chroma-storage", "chroma-config", "aws-sdk-s3", "aws-config"]:
        s = s.replace(f'  "dep:{dep}",\n', "")
    p.write_text(s)
    adapt_backend()

    dest = Path("driver/src")
    dest.mkdir(parents=True)
    shutil.copy(HERE / "Cargo.toml.in", "driver/Cargo.toml")
    shutil.copy(HERE / "main.rs", dest)
    adapt_suite(suite, dest)


def adapt_backend():
    # Keep the S3 branches. The mutable local backend only runs in Casita tests.
    root = Path("crates/casita/src")
    p = root / "experimental.rs"
    s = p.read_text().replace(
        'pub use chroma_config as wal3_config;\n#[cfg(feature = "s3")]\npub use chroma_storage as wal3_storage;',
        "pub use wal3::storage as wal3_storage;",
    )
    p.write_text(s)
    p = root / "metadata/wal3.rs"
    s = p.read_text()
    s = cut(
        s,
        "        use chroma_config::{",
        "        Self::open(Arc::new(storage),",
        """        let client = object_store::aws::AmazonS3Builder::from_env().with_bucket_name(bucket.into())
            .build().map_err(|error| MetadataError::Backend(error.to_string()))?;
        let storage = wal3::Storage::new(Arc::new(client));
""",
    )
    # Keep Casita's reader grace period between publication and deletion.
    s = cut(
        s,
        "            .map_err(wal3_error)?\n            .unwrap_or_default();\n            boxed_wal_future(self.writer.garbage_collect_phase2",
        "            let live = self.live_shard_paths(&reader).await?;",
        """            .map_err(wal3_error)?;
            if let Some(plan) = &gc_state {
                boxed_wal_future(self.writer.garbage_collect_phase2_update_manifest(&options, plan))
                    .await
                    .map_err(wal3_error)?;
            }
            tokio::time::sleep(reader_grace_period).await;
            if let Some(plan) = &gc_state {
                boxed_wal_future(self.writer.garbage_collect_phase3_delete_garbage(&options, plan))
                    .await
                    .map_err(wal3_error)?;
            }

""",
    )
    s = s.replace(".parse_parquet(", ".parse_records(")
    s = s.replace("options.throttle_fragment.", "options.test_fragment_throttle().")
    s = cut(
        s,
        "        if matches!(self.storage.as_ref(), chroma_storage::Storage::Local(_)) {",
        "\n    }",
        "        reader.verify(manifest).await.map_err(wal3_error)",
    )
    s = cut(
        s,
        "            // Local test storage is mutable in place",
        "            let reader = self.reader().await?;",
    )
    s = cut(
        s,
        "        let cached = if matches!(self.storage.as_ref(), chroma_storage::Storage::Local(_)) {",
        "        let loaded = match cached",
        """        let cached = self.checkpoint.lock().unwrap().clone()
            .filter(|cached| cached.state.revision == *expected);
""",
    )
    s = cut(
        s,
        "        wal3::Error::StorageError(ref storage)",
        "        wal3::Error::CorruptManifest(_)",
    )
    s = s.replace(
        "| wal3::Error::ScrubError(_)\n        | wal3::Error::ParquetError(_)",
        "| wal3::Error::ScrubError(_)",
    )
    s = s.replace("chroma_storage::Storage>", "wal3::Storage>")
    p.write_text(s)
    for file in ["metadata/pins/persistent.rs", "metadata/wal3_shard.rs"]:
        p = root / file
        s = p.read_text().replace("chroma_storage::", "wal3::storage::")
        s = (
            s.replace(", GetOptions::default().with_strong_consistency()", "")
            .replace(", GetOptions::default()", "")
            .replace("GetOptions, ", "")
        )
        s = (
            s.replace("PutMode::IfNotExist", "PutMode::Create")
            .replace("PutMode::IfMatch(etag.clone())", "etag.update()")
            .replace("PutMode::IfMatch(etag)", "etag.update()")
            .replace("PutMode::IfMatch)", "|tag| tag.update())")
        )
        s = s.replace("PutOptions::default().with_mode(", "PutOptions::from(")
        p.write_text(s)


def adapt_suite(src, dest):
    # Skip SlateDB migration and the RPC service. Keep fresh reopens, checkpoint,
    # pin, tree, conditional publication, retention and GC checks.
    s = (src / "publication.rs").read_text()
    s = (
        s.replace("use slatedb::Db;\n", "")
        .replace(
            "use tokio::io::{AsyncReadExt, AsyncWriteExt};",
            "use tokio::io::AsyncReadExt;",
        )
        .replace("use tokio::net::{TcpListener, TcpStream};\n", "")
    )
    s = cut(
        s,
        "use super::{",
        "type Repo =",
        "use super::{Result, meter};\ntype State = Wal3MetadataStore;\n",
    )
    s = s.replace("    slate: Arc<dyn slatedb::object_store::ObjectStore>,\n", "")
    s = cut(
        s,
        '        let slate = if engine == "slate" {',
        "        let payloads = ChunkedBlobStore::packed_with_catalog(",
        "        let state = wal;\n        let snapshot = initial;\n",
    )
    s = s.replace("repo.metadata().wal.", "repo.metadata().")
    s = cut(
        s,
        '        if case == "serial" && engine == "zero" {',
        '        Ok(\n            json!({"case":case',
    )
    s = s.replace(',\n            "offline_audit":case=="serial" && engine=="zero"', "")
    s = cut(s, "    async fn serve(", "pub async fn compare(", "}\n\n")
    if s.count('(engine == "zero").then_some(0),') != 2:
        raise ValueError(
            "Casita's interval controls changed. Update the adapter before measuring."
        )
    s = s.replace("        slate,\n", "").replace(
        '(engine == "zero").then_some(0),', "Some(engine.parse::<usize>()?),"
    )
    s = cut(
        s,
        "    for (case, mut engines) in [",
        "        let len = engines.len();",
        '    for case in ["burst","serial","reuse","grouped","race"] {\n        let mut engines = ["500", "5000", "20000", "100000"];\n',
    )
    s = s.replace(
        '                "service" => Box::pin(f.service(engine)).await?,\n', ""
    )
    (dest / "publication.rs").write_text(s)
    s = (src / "meter.rs").read_text()
    s = s.replace(
        "            let pin =",
        '            let fragment = path.ends_with(".s3wal");\n            let pin =',
    )
    s = s.replace(
        "            if manifest && put {",
        """            if manifest {
                    *counts.entry("manifest_requests").or_default() += 1;
                }
                if fragment {
                    *counts.entry("fragment_requests").or_default() += 1;
                    if put && response.status().is_success() {
                        *counts.entry("fragment_puts").or_default() += 1;
                    }
                }
                if manifest && put {""",
    )
    if "fragment_puts" not in s or "let fragment =" not in s:
        raise ValueError(
            "Casita's HTTP meter changed. Update the adapter before measuring."
        )
    (dest / "meter.rs").write_text(s)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("casita", type=Path)
    parser.add_argument("--rounds", default=4, type=int)
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("--rounds must be positive")
    casita = args.casita.resolve()
    target = Path(os.getenv("CARGO_TARGET_DIR", S3WAL / "target/casita")).resolve()
    with tempfile.TemporaryDirectory() as work, contextlib.chdir(work):
        prepare(casita)
        subprocess.run(
            [
                "cargo",
                "build",
                "--release",
                "-p",
                "casita-s3wal",
                "--target-dir",
                target,
            ],
            check=True,
        )
        subprocess.run(
            [
                "bash",
                HERE.parent / "rustfs.sh",
                target / "release/casita-s3wal",
                str(args.rounds),
            ],
            check=True,
        )


if __name__ == "__main__":
    main()
