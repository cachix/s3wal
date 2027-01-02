//! Built as a temporary Cargo example against each revision. This runs
//! the same audited soak as the S3 test, excluding unrelated test cases.
#![allow(dead_code)]

mod continuous;
mod pressure_api;
mod requests;
#[path = "client.rs"]
mod support;
mod writer_setup;

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    continuous::soak::keyed_writer_soak().await;
    println!("pressure_audit=ok");
}
