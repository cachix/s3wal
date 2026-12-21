//! Independent order per account. Keep routing stable across restarts.
//! Use a fresh namespace and an explicit cutover to change the shard count.
use aws_lc_rs::digest::{digest, SHA256};
use s3wal::{object_store::memory::InMemory, open, Error};
use std::sync::Arc;

const SHARDS: usize = 4;

fn shard(account: &str) -> usize {
    usize::from(digest(&SHA256, account.as_bytes()).as_ref()[0]) % SHARDS
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let store = Arc::new(InMemory::new());
    let mut logs = Vec::new();
    for index in 0..SHARDS {
        logs.push(open(store.clone(), &format!("orders/v1/{index}")).await?);
    }
    let append = |account: &'static str, order: u64| {
        let index = shard(account);
        let log = &logs[index];
        async move {
            let key = format!("{account}/{order}");
            let record = key.as_bytes().to_vec();
            let at = log.append_once(&key, record).await?;
            Ok::<_, Error>((index, at))
        }
    };
    let (a, b) = tokio::try_join!(append("alice", 1), append("bob", 1))?;
    assert_eq!(a, append("alice", 1).await?);
    let next = append("alice", 2).await?;
    assert_eq!(next.0, a.0);
    assert!(next.1 > a.1);
    println!("alice {a:?} then {next:?}, bob {b:?}");
    for log in logs {
        log.close().await?;
    }
    Ok(())
}
