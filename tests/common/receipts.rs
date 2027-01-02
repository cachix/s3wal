use s3wal::low_level::Storage;

// Count logical receipts separately from reusable page objects.
pub async fn live_receipts(store: &Storage, prefix: &str) -> usize {
    let mut count = 0;
    for path in store
        .list_prefix(&format!("{prefix}/idempotency/claims"))
        .await
        .unwrap()
    {
        let bytes = store.get(&path).await.unwrap();
        let (body, crc) = bytes.split_last_chunk::<4>().unwrap();
        assert_eq!(crc32fast::hash(body), u32::from_be_bytes(*crc));
        let page: serde_json::Value = serde_json::from_slice(body).unwrap();
        count += page["rows"].as_object().unwrap().len();
    }
    count
}
