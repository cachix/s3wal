use super::*;

fn key(i: usize) -> String {
    format!("{i:08x}{}", &hash(&i.to_be_bytes())[..56])
}

fn records(start: usize, n: usize) -> Entries {
    (start..start + n)
        .map(|i| {
            (
                key(i),
                (hash(b"value"), LogPosition::from_offset(i as u64 + 1)),
            )
        })
        .collect()
}

// Three separate pages exercise a base large enough to buffer runs without
// populating thousands of receipt rows.
async fn three_pages(store: &Storage) -> String {
    let mut merge = Merge::new(store, "log");
    let mut children = Children::new();
    for i in [100_000, 200_000, 300_000] {
        children.extend(merge.pages(records(i, 1)).await.unwrap());
    }
    merge
        .write_index(Index::tree(Directory { level: 0, children }))
        .await
        .unwrap()
}

async fn check(store: &Storage, root: &str, keys: &[usize]) {
    let cache = Archive::default();
    let tree = Tree::new(store, "log");
    for &i in keys {
        assert_eq!(
            cache
                .find(&tree, root.to_owned(), &key(i), &hash(b"value"))
                .await
                .unwrap(),
            Some(LogPosition::from_offset(i as u64 + 1))
        );
        assert!(matches!(
            cache
                .find(&tree, root.to_owned(), &key(i), &hash(b"other"))
                .await,
            Err(Error::IdempotencyConflict)
        ));
    }
}

#[tokio::test]
async fn packed_splits_match_ordered_maps_and_reject_conflicts_before_writing() {
    let store = Storage::in_memory();
    let mut merge = Merge::new(&store, "log");
    let mut all = records(0, PAGE * 2 + 1);
    for (i, (payload, _)) in all.values_mut().enumerate() {
        if i % 3 == 0 {
            *payload = format!("batch-v1:{payload}");
        }
    }
    let old: Entries = all
        .iter()
        .skip(1)
        .step_by(2)
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let link = merge.write_page(&old, PageKind::Base).await.unwrap();
    let mut incoming = all.clone();
    let overlap = key(3);
    incoming.retain(|k, _| !old.contains_key(k) || k == &overlap);
    for value in [
        (hash(b"value"), LogPosition::from_offset(4)),
        (format!("batch-v1:{}", hash(b"value")), LogPosition::MIN),
        (
            format!("batch-v1:{}", hash(b"different")),
            LogPosition::from_offset(4),
        ),
    ] {
        let mut bad = incoming.clone();
        bad.insert(key(3), value);
        let page = merge.tree.leaf(&link.id).await.unwrap();
        assert!(matches!(
            merge.rewrite_page(page, bad, PageKind::Base).await,
            Err(Error::InvalidReceipt)
        ));
        assert_eq!(merge.created.len(), 1);
    }
    let page = merge.tree.leaf(&link.id).await.unwrap();
    let children = merge
        .rewrite_page(page, incoming, PageKind::Base)
        .await
        .unwrap();
    let expected: Vec<_> = blocks(all, PAGE).collect();
    assert_eq!(children.len(), expected.len());
    for ((end, link), block) in children.into_iter().zip(expected) {
        assert_eq!(Some(&end), block.keys().next_back());
        assert!(block.keys().all(|key| link.possible(key)));
        assert_eq!(merge.page(&link.id).await.unwrap(), block);
    }
}

#[tokio::test]
async fn compaction_reuses_only_unchanged_directories_and_rereads_candidate_pages() {
    let store = Storage::in_memory();
    let cache = Archive::default();
    let mut seed = Merge::new(&store, "log");
    let mut leaves = Children::new();
    for i in 0..17 {
        leaves.extend(seed.pages(records(i, 1)).await.unwrap());
    }
    let children = seed.directories(0, leaves).await.unwrap();
    let dirs = children.len();
    let base = seed
        .write_index(Index::tree(Directory { level: 1, children }))
        .await
        .unwrap();
    // Both proposals verify the root and every duplicate. The second can
    // skip all the directories between them.
    for expected in [1 + dirs + 17, 1 + 17] {
        let mut merge = Merge::new(&store, "log");
        merge.cache = Some(&cache);
        assert_eq!(
            merge
                .build(Some(base.clone()), records(0, 17))
                .await
                .unwrap(),
            base
        );
        assert_eq!(merge.tree.reads.take().0, expected);
    }
    let mut append = Merge::new(&store, "log");
    let next = append.build(Some(base), records(17, 1)).await.unwrap();
    remove(&store, &append.obsolete).await.unwrap();
    let mut retry = Merge::new(&store, "log");
    retry.cache = Some(&cache);
    assert_eq!(
        retry
            .build(Some(next.clone()), records(0, 18))
            .await
            .unwrap(),
        next
    );
    // The last page now holds both 16 and 17. Only its parent changed.
    assert_eq!(retry.tree.reads.take().0, 1 + 1 + 17);
    let dir = retry.tree.directory(&next).await.unwrap();
    let last = retry
        .tree
        .directory(&dir.child(&key(17)).unwrap().id)
        .await
        .unwrap();
    let leaf = &last.child(&key(17)).unwrap().id;
    store
        .put_bytes(
            &format!("{}{leaf}", retry.tree.root),
            vec![0],
            Default::default(),
        )
        .await
        .unwrap();
    assert!(matches!(
        retry.build(Some(next), records(17, 1)).await,
        Err(Error::InvalidReceipt)
    ));
}

#[tokio::test]
async fn updating_one_branch_preserves_untouched_directories() {
    let store = Storage::in_memory();
    let mut old = Merge::new(&store, "log");
    // Four full directories of small packed pages. Append to the last
    // page so only the last directory is rewritten.
    let mut leaves = Children::new();
    for i in 0..32 {
        leaves.extend(old.pages(records(32 * i, 32)).await.unwrap());
    }
    let children = old.directories(0, leaves).await.unwrap();
    assert_eq!(children.len(), 4);
    let shared: Vec<_> = children
        .values()
        .take(3)
        .map(|link| link.id.clone())
        .collect();
    let root = old
        .write_index(Index::tree(Directory { level: 1, children }))
        .await
        .unwrap();
    let mut merge = Merge::new(&store, "log");
    let next = merge.build(Some(root), records(1024, 32)).await.unwrap();
    remove(&store, &merge.obsolete).await.unwrap();
    let dir = merge.tree.directory(&next).await.unwrap();
    assert_eq!(dir.level, 1);
    assert_eq!(dir.children.len(), 4);
    for (i, link) in dir.children.values().enumerate() {
        if i < shared.len() {
            assert_eq!(link.id, shared[i]);
        }
        let child = merge.tree.directory(&link.id).await.unwrap();
        assert_eq!(child.children.len(), LEAF_LINKS);
    }
    let last = merge
        .tree
        .directory(&dir.child(&key(1055)).unwrap().id)
        .await
        .unwrap();
    let Filter::Bloom { bits } = &last.child(&key(1055)).unwrap().filter else {
        panic!("expected a packed page");
    };
    assert_eq!(bits.len(), 64 * BASE_BITS / 8);
    check(&store, &next, &[0, 511, 512, 767, 768, 1023, 1024, 1055]).await;
}

#[test]
fn directory_bounds_depend_on_the_level() {
    for (level, limit) in [(0, 16), (1, 64)] {
        let mut dir = Directory {
            level,
            children: Children::new(),
        };
        for i in 0..=limit {
            let filter = if level == 0 {
                Filter::Bloom {
                    bits: vec![0; PAGE * BASE_BITS / 8],
                }
            } else {
                Filter::Route
            };
            dir.children.insert(key(i), Link { id: key(i), filter });
        }
        assert!(matches!(dir.validate(), Err(Error::InvalidReceipt)));
        dir.children.pop_last();
        dir.validate().unwrap();
        dir.children.first_entry().unwrap().get_mut().filter = Filter::Bloom {
            bits: vec![0; PAGE * BASE_BITS / 8 + 1],
        };
        assert!(matches!(dir.validate(), Err(Error::InvalidReceipt)));
        for size in [xor8::SIZE - 1, xor8::SIZE, xor8::SIZE + 1] {
            dir.children.first_entry().unwrap().get_mut().filter = Filter::Xor {
                xor8: vec![0; size],
            };
            assert_eq!(dir.validate().is_ok(), size == xor8::SIZE && level == 0);
        }
    }
}

#[tokio::test]
async fn runs_reuse_the_base_and_reject_conflicting_receipts() {
    let store = Storage::in_memory();
    let base = three_pages(&store).await;
    let mut merge = Merge::new(&store, "log");
    let root = merge
        .build(Some(base.clone()), records(3, 10))
        .await
        .unwrap();
    assert_eq!(merge.created.len(), 2);
    assert_eq!(merge.obsolete, [format!("{}{base}", merge.tree.root)]);
    // Only the root can contain buffered runs.
    assert!(matches!(
        merge.tree.directory(&root).await,
        Err(Error::InvalidReceipt)
    ));
    remove(&store, &merge.obsolete).await.unwrap();
    check(&store, &root, &[3, 12, 100_000, 300_000]).await;
    for i in [3, 100_000] {
        let mut duplicate = Merge::new(&store, "log");
        assert_eq!(
            duplicate
                .build(Some(root.clone()), records(i, 1))
                .await
                .unwrap(),
            root
        );
        assert!(duplicate.created.is_empty() && duplicate.obsolete.is_empty());
        for value in [
            (hash(b"wrong"), LogPosition::from_offset(i as u64 + 1)),
            (hash(b"value"), LogPosition::from_offset(99)),
        ] {
            let conflict = Entries::from([(key(i), value)]);
            assert!(matches!(
                duplicate.build(Some(root.clone()), conflict).await,
                Err(Error::InvalidReceipt)
            ));
        }
    }
    // A partial retry can overlap both the base and an existing run.
    let mut batch = records(12, 2);
    batch.extend(records(300_000, 1));
    let mut retry = Merge::new(&store, "log");
    let next = retry.build(Some(root), batch).await.unwrap();
    let index = retry.tree.index(&next).await.unwrap();
    let added = &index.runs.last().unwrap().directory;
    let link = added.child(&key(13)).unwrap();
    assert_eq!(retry.page(&link.id).await.unwrap(), records(13, 1));
    check(&store, &next, &[3, 12, 13, 300_000]).await;
}

#[tokio::test]
async fn partial_runs_reuse_the_checked_leaf_only_within_a_proposal() {
    for n in [8, 24] {
        let store = Storage::in_memory();
        let mut merge = Merge::new(&store, "log");
        let base = three_pages(&store).await;
        let id = merge.build(Some(base), records(0, n)).await.unwrap();
        let index = merge.tree.index(&id).await.unwrap();
        let leaf = &index.runs[0].directory.child(&key(0)).unwrap().id;
        let size = merge.tree.verified(leaf).await.unwrap().len();
        // The retry reads the existing page before combining
        // the two equal-sized runs. Absorption should reuse that GET.
        let mut retry = Merge::new(&store, "log");
        let next = retry.build(Some(id), records(n - 1, n + 1)).await.unwrap();
        assert_eq!(retry.checked.hits, 1);
        assert_eq!(retry.checked.saved, size);
        check(&store, &next, &[0, n - 1, n, 2 * n - 1]).await;

        // An identical submission checks a page without absorbing it.
        // A later proposal must still notice storage corruption.
        assert_eq!(
            retry
                .build(Some(next.clone()), records(0, 1))
                .await
                .unwrap(),
            next
        );
        let index = retry.tree.index(&next).await.unwrap();
        let leaf = &index.runs[0].directory.child(&key(0)).unwrap().id;
        store
            .put_bytes(
                &format!("{}{leaf}", retry.tree.root),
                vec![0],
                Default::default(),
            )
            .await
            .unwrap();
        assert!(matches!(
            retry.build(Some(next), records(0, 1)).await,
            Err(Error::InvalidReceipt)
        ));
    }
}

#[tokio::test]
async fn reject_malformed_run_metadata_before_lookup_or_sweep() {
    let store = Storage::in_memory();
    let base = three_pages(&store).await;
    let mut merge = Merge::new(&store, "log");
    let root = merge.build(Some(base), records(0, 4)).await.unwrap();
    let bytes = merge.tree.verified(&root).await.unwrap();
    let index = merge.tree.index(&root).await.unwrap();
    let plain = merge.write_index(Index::tree(index.base)).await.unwrap();
    // A base without runs ends with a zero run count.
    let at = merge.tree.verified(&plain).await.unwrap().len() - 1;
    assert_eq!(&bytes[at..at + 4], &[1, 0, 4, 0]);
    for header in [
        [0, 0, 4, 0],
        [1, 0, 0, 0],
        [1, 32, 0, 0],
        [1, 0, 4, 1],
        [1, 0, 4, 2],
        [255, 0, 4, 0],
    ] {
        let mut bad = bytes.to_vec();
        bad[at..at + 4].copy_from_slice(&header);
        let id = merge.put(bad).await.unwrap();
        assert!(matches!(
            merge.tree.index(&id).await,
            Err(Error::InvalidReceipt)
        ));
    }
    let mut duplicate = bytes.to_vec();
    duplicate[at] = 2;
    duplicate.extend_from_slice(&bytes[at + 1..]);
    let id = merge.put(duplicate).await.unwrap();
    assert!(matches!(
        merge.tree.index(&id).await,
        Err(Error::InvalidReceipt)
    ));
}

// Keep the base small but give each range several distinct leaf paths.
// The intervening keys end in f's so they don't collide with records().
async fn before_fold(store: &Storage) -> String {
    let mut merge = Merge::new(store, "log");
    let mut leaves = Children::new();
    for i in (0..FOLD_AT).step_by(GROUP / 4) {
        let k = format!("{i:08x}{}", "f".repeat(56));
        leaves.extend(
            merge
                .pages(Entries::from([(k, (hash(b"value"), LogPosition::MIN))]))
                .await
                .unwrap(),
        );
    }
    leaves.extend(merge.pages(records(100_000, 1)).await.unwrap());
    let children = merge.directories(0, leaves).await.unwrap();
    let mut root = merge
        .write_index(Index::tree(Directory { level: 1, children }))
        .await
        .unwrap();
    for start in (0..FOLD_AT - GROUP).step_by(GROUP) {
        let mut merge = Merge::new(store, "log");
        root = merge
            .build(Some(root), records(start, GROUP))
            .await
            .unwrap();
        remove(store, &merge.obsolete).await.unwrap();
    }
    root
}

#[tokio::test]
async fn idle_compactors_resume_ranges_after_cleanup() {
    let store = Storage::in_memory();
    let mut manifest = crate::Manifest::new_empty("test");
    manifest.receipt_archive = Some(before_fold(&store).await);
    store
        .put_bytes(
            &crate::manifest::manifest_path("log"),
            manifest.encode().unwrap(),
            PutMode::Create.into(),
        )
        .await
        .unwrap();
    let stale = Archive::default();
    let initial = stale.refresh(&store, "log").await.unwrap();
    assert_eq!(compact_receipts(&store, "log").await.unwrap(), 0);
    assert_eq!(stale.refresh(&store, "log").await.unwrap(), initial);

    publish(
        &store,
        "log",
        Change::Compact(&records(FOLD_AT - GROUP, GROUP), &Archive::default()),
    )
    .await
    .unwrap();
    let tree = Tree::new(&store, "log");
    let root = stale.refresh(&store, "log").await.unwrap().unwrap();
    let mut interrupted = Merge::new(&store, "log");
    // Both run pages and a base leaf in the same range are duplicates.
    // The fold also needs their parent directory.
    let mut retries = records(GROUP, 1);
    retries.extend(records(2 * GROUP - 1, 1));
    let middle = GROUP + GROUP / 4;
    retries.insert(
        format!("{middle:08x}{}", "f".repeat(56)),
        (hash(b"value"), LogPosition::MIN),
    );
    interrupted.build(Some(root), retries).await.unwrap();
    assert_eq!(interrupted.checked.hits, 4);
    // Abandon an entire step before its CAS. Cleanup rotates the root,
    // preserving the queue and fencing the unpublished replacement.
    assert_eq!(
        cleanup_receipt_archive(&store, "log").await.unwrap(),
        interrupted.created.len()
    );
    let mut previous = None;
    for step in 1..=FOLD_AT / GROUP {
        let id = Archive::default()
            .refresh(&store, "log")
            .await
            .unwrap()
            .unwrap();
        let index = tree.index(&id).await.unwrap();
        assert_eq!(index.runs.len(), FOLD_AT / GROUP - step);
        assert!(index.runs.iter().all(|r| r.pending));
        let boundary = step * GROUP;
        check(
            &store,
            &id,
            &[
                0,
                boundary - 1,
                boundary.min(FOLD_AT - 1),
                FOLD_AT - 1,
                100_000,
            ],
        )
        .await;
        assert_eq!(
            stale
                .lookup(&store, "log", &key(FOLD_AT - 1), &hash(b"value"))
                .await
                .unwrap(),
            Some(LogPosition::from_offset(FOLD_AT as u64))
        );
        assert_ne!(previous.as_ref(), Some(&id));
        previous = Some(id);
        assert_eq!(compact_receipts(&store, "log").await.unwrap(), 0);
    }
    assert_eq!(stale.refresh(&store, "log").await.unwrap(), previous);
    assert_eq!(cleanup_receipt_archive(&store, "log").await.unwrap(), 0);
}

#[tokio::test]
async fn staged_ranges_handle_partial_groups_conflicts_and_new_arrivals() {
    let store = Storage::in_memory();
    let tree = Tree::new(&store, "log");
    let root = before_fold(&store).await;
    let mut merge = Merge::new(&store, "log");
    let partial = merge
        .build(Some(root), records(FOLD_AT - GROUP, GROUP - 1))
        .await
        .unwrap();
    remove(&store, &merge.obsolete).await.unwrap();

    // Neither a retry from the base nor one from a run counts toward
    // the threshold. Conflicting positions must abort before publication.
    let mut merge = Merge::new(&store, "log");
    let mut repeated = records(100_000, 1);
    repeated.extend(records(12, 1));
    assert_eq!(
        merge.build(Some(partial.clone()), repeated).await.unwrap(),
        partial
    );
    let mut last = records(FOLD_AT - 1, GROUP);
    last.insert(key(100_000), (hash(b"value"), LogPosition::MIN));
    assert!(matches!(
        merge.build(Some(partial.clone()), last).await,
        Err(Error::InvalidReceipt)
    ));
    assert!(merge.created.is_empty());

    // A group that overshoots the threshold leaves seven full ranges.
    let mut current = merge
        .build(Some(partial), records(FOLD_AT - 1, GROUP))
        .await
        .unwrap();
    remove(&store, &merge.obsolete).await.unwrap();
    let first = GROUP * 2 - 1;
    check(
        &store,
        &current,
        &[0, first - 1, first, FOLD_AT + GROUP - 2, 100_000],
    )
    .await;
    for i in [0, first, FOLD_AT + GROUP - 2] {
        let mut conflict = records(i, 1);
        conflict.get_mut(&key(i)).unwrap().0 = hash(b"conflict");
        let mut retry = Merge::new(&store, "log");
        assert!(matches!(
            retry.build(Some(current.clone()), conflict).await,
            Err(Error::InvalidReceipt)
        ));
        assert!(retry.created.is_empty());
    }

    // One group comes in for each range folded, even when it contains
    // retries of keys from the base and the pending suffix.
    for step in 1..FOLD_AT / GROUP {
        let start = 110_000 + (step - 1) * GROUP;
        let mut new = records(start, GROUP - 2);
        new.extend(records(0, 1));
        new.extend(records(FOLD_AT + GROUP - 2, 1));
        let mut merge = Merge::new(&store, "log");
        current = merge.build(Some(current), new).await.unwrap();
        remove(&store, &merge.obsolete).await.unwrap();
        let index = tree.index(&current).await.unwrap();
        assert_eq!(index.runs.len(), FOLD_AT / GROUP - 1);
        assert_eq!(
            index.runs.iter().filter(|r| r.pending).count(),
            FOLD_AT / GROUP - 1 - step
        );
        check(
            &store,
            &current,
            &[
                first,
                FOLD_AT + GROUP - 2,
                100_000,
                110_000,
                start,
                start + GROUP - 3,
            ],
        )
        .await;
    }
}

#[tokio::test]
async fn sweep_rotates_a_layered_root_without_losing_shared_pages() {
    let store = Storage::in_memory();
    let path = crate::manifest::manifest_path("log");
    let mut manifest = crate::Manifest::new_empty("test");
    manifest.receipt_archive = Some(three_pages(&store).await);
    store
        .put_bytes(&path, manifest.encode().unwrap(), PutMode::Create.into())
        .await
        .unwrap();
    // Rotate a root with runs of two different sizes.
    publish(
        &store,
        "log",
        Change::Compact(&records(0, 32), &Archive::default()),
    )
    .await
    .unwrap();
    publish(
        &store,
        "log",
        Change::Compact(&records(32, 2), &Archive::default()),
    )
    .await
    .unwrap();
    let stale = Archive::default();
    let generation = stale.refresh(&store, "log").await.unwrap().unwrap();
    // A competing merge prepares two new objects but never commits them.
    let mut orphan = Merge::new(&store, "log");
    orphan
        .build(Some(generation.clone()), records(34, 1))
        .await
        .unwrap();
    assert_eq!(
        cleanup_receipt_archive(&store, "log").await.unwrap(),
        orphan.created.len()
    );
    assert_eq!(cleanup_receipt_archive(&store, "log").await.unwrap(), 0);
    // The old generation is gone. A cold read refreshes the root and retries.
    assert_eq!(
        stale
            .lookup(&store, "log", &key(9), &hash(b"value"))
            .await
            .unwrap(),
        Some(LogPosition::from_offset(10))
    );
    let current = stale.refresh(&store, "log").await.unwrap().unwrap();
    assert_ne!(generation, current);
    check(
        &store,
        &current,
        &[0, 31, 32, 33, 100_000, 200_000, 300_000],
    )
    .await;
    let index = orphan.tree.index(&current).await.unwrap();
    let id = &index.runs[0].directory.children.values().next().unwrap().id;
    store
        .put_bytes(
            &format!("{}{id}", orphan.tree.root),
            vec![0],
            Default::default(),
        )
        .await
        .unwrap();
    assert!(matches!(
        Archive::default()
            .find(&orphan.tree, current, &key(0), &hash(b"value"))
            .await,
        Err(Error::InvalidReceipt)
    ));
}

#[tokio::test]
async fn alternating_small_and_full_runs_fold_into_a_readable_tree() {
    let store = Storage::in_memory();
    let mut current = three_pages(&store).await;
    let mut start = 0;
    while start < FOLD_AT {
        for n in [1, PAGE] {
            let mut merge = Merge::new(&store, "log");
            current = merge.build(Some(current), records(start, n)).await.unwrap();
            remove(&store, &merge.obsolete).await.unwrap();
            start += n;
            let index = merge.tree.index(&current).await.unwrap();
            assert_eq!(index.runs.is_empty(), start >= FOLD_AT);
        }
    }
    check(
        &store,
        &current,
        &[
            0,
            1,
            PAGE,
            PAGE + 1,
            FOLD_AT - 1,
            start - 1,
            100_000,
            200_000,
            300_000,
        ],
    )
    .await;
}

#[tokio::test]
async fn stale_and_reopened_writers_recover_run_keys_after_collection() {
    let disk = Arc::new(object_store::memory::InMemory::new());
    let store = Storage::new(disk.clone());
    let log = crate::open(disk.clone(), "log")
        .await
        .unwrap()
        .into_low_level();
    let mut keys = ["first", "second", "third", "fourth"];
    keys.sort_by_key(|key| hash(key.as_bytes()));

    // Create an archive over real positions, leaving the hot copies
    // to model an interruption between publication and receipt retirement.
    let mut merge = Merge::new(&store, "log");
    let mut children = Children::new();
    for key in &keys[1..] {
        let at = log.append_once(key, vec![1]).await.unwrap();
        children.extend(
            merge
                .pages(Entries::from([(hash(key.as_bytes()), (hash(&[1]), at))]))
                .await
                .unwrap(),
        );
    }
    let root = merge
        .write_index(Index::tree(Directory { level: 0, children }))
        .await
        .unwrap();
    let (mut manifest, tag) =
        crate::interfaces::s3::manifest_load(&Default::default(), &store, "log")
            .await
            .unwrap()
            .unwrap();
    manifest.receipt_archive = Some(root);
    store
        .put_bytes(
            &crate::manifest::manifest_path("log"),
            manifest.encode().unwrap(),
            tag.update().into(),
        )
        .await
        .unwrap();
    assert_eq!(log.compact_receipts().await.unwrap(), 3);
    let stale = crate::open(disk.clone(), "log")
        .await
        .unwrap()
        .into_low_level();
    let at = log.append_once(keys[0], vec![2]).await.unwrap();
    assert_eq!(log.compact_receipts().await.unwrap(), 1);
    let root = Archive::default()
        .refresh(&store, "log")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(merge.tree.index(&root).await.unwrap().runs.len(), 1);

    let reader = log.reader(Default::default()).await.unwrap();
    reader
        .update_intrinsic_cursor(at + 1u64, 1, "reader", false)
        .await
        .unwrap()
        .unwrap();
    log.garbage_collect(&Default::default(), None)
        .await
        .unwrap();
    for writer in [
        stale,
        crate::open(disk.clone(), "log")
            .await
            .unwrap()
            .into_low_level(),
    ] {
        assert_eq!(writer.append_once(keys[0], vec![2]).await.unwrap(), at);
        assert!(matches!(
            writer.append_once(keys[0], vec![1]).await,
            Err(Error::IdempotencyConflict)
        ));
        assert_eq!(
            writer.append_once(keys[1], vec![1]).await.unwrap(),
            LogPosition::from_offset(1)
        );
        writer.close().await.unwrap();
    }
    assert_eq!(reader.next_position().await.unwrap(), at + 1u64);
    log.close().await.unwrap();
}

#[tokio::test]
async fn compact_runs_share_base_pages_until_a_fold() {
    let store = Storage::in_memory();
    let mut old = Merge::new(&store, "log");
    let base = three_pages(&store).await;
    // Keep the new run smaller so the size-based merge leaves both live.
    let first = old.build(Some(base), records(0, 512)).await.unwrap();
    let mut merge = Merge::new(&store, "log");
    let id = merge.build(Some(first), records(512, 256)).await.unwrap();
    let root = merge.tree.verified(&id).await.unwrap();
    assert!(root.starts_with(b"S3WD\x03"));
    assert_eq!(merge.tree.index(&id).await.unwrap().runs.len(), 2);
    remove(&store, &merge.obsolete).await.unwrap();
    check(&store, &id, &[0, 511, 512, 767, 100_000]).await;
    let mut duplicate = Merge::new(&store, "log");
    assert_eq!(
        duplicate
            .build(Some(id.clone()), records(0, 768))
            .await
            .unwrap(),
        id
    );
    assert!(duplicate.created.is_empty());
    let mut conflict = records(0, 768);
    conflict.get_mut(&key(767)).unwrap().1 = LogPosition::MIN;
    assert!(matches!(
        duplicate.build(Some(id.clone()), conflict).await,
        Err(Error::InvalidReceipt)
    ));

    let mut invalid = root.to_vec();
    invalid.push(0);
    let extra = merge.put(invalid).await.unwrap();
    assert!(matches!(
        merge.tree.index(&extra).await,
        Err(Error::InvalidReceipt)
    ));
    let mut unknown = root.to_vec();
    unknown[4] = 2;
    let wrong = merge.put(unknown).await.unwrap();
    assert!(matches!(
        merge.tree.index(&wrong).await,
        Err(Error::InvalidReceipt)
    ));

    let mut fold = Merge::new(&store, "log");
    let next = fold
        .build(Some(id), records(768, FOLD_AT - 768))
        .await
        .unwrap();
    remove(&store, &fold.obsolete).await.unwrap();
    assert!(fold.tree.index(&next).await.unwrap().runs.is_empty());
    check(
        &store,
        &next,
        &[0, 511, 512, 767, 768, FOLD_AT - 1, 100_000],
    )
    .await;
}

#[tokio::test]
async fn xor_runs_round_trip_next_to_bloom_runs_and_reject_mismatches() {
    let store = Storage::in_memory();
    let mut old = Merge::new(&store, "log");
    old.layout = Layout::Bloom;
    let base = old
        .build(Some(three_pages(&store).await), records(0, PAGE))
        .await
        .unwrap();
    let mut merge = Merge::new(&store, "log");
    let payload = hash(b"payload");
    let batch = distributed::entries(1_000_000, GROUP as u64, &payload);
    let id = merge.build(Some(base), batch.clone()).await.unwrap();
    let index = merge.tree.index(&id).await.unwrap();
    let runs = &index.runs;
    assert_eq!(runs.len(), 2);
    assert!(matches!(
        runs[1].directory.child(&key(0)).unwrap().filter,
        Filter::Bloom { .. }
    ));
    let dir = &runs[0].directory;
    assert!(dir
        .children
        .values()
        .all(|l| matches!(l.filter, Filter::Xor { .. })));
    assert!(batch
        .keys()
        .all(|key| dir.child(key).unwrap().possible(key)));
    let cache = Archive::default();
    for (&i, link) in [1_000_000, 1_008_191].iter().zip(dir.children.values()) {
        let k = distributed::key(i);
        assert_eq!(
            cache
                .find(&merge.tree, id.clone(), &k, &payload)
                .await
                .unwrap(),
            Some(LogPosition::from_offset(i + 1))
        );
        let page = merge.page(&link.id).await.unwrap();
        assert_eq!(page.len(), PAGE);
        assert!(page.keys().all(|k| link.possible(k)));
    }
    check(&store, &id, &[0, PAGE - 1, 200_000]).await;
    let mut retry = Merge::new(&store, "log");
    assert_eq!(
        retry.build(Some(id.clone()), batch.clone()).await.unwrap(),
        id
    );
    let mut bad = batch;
    bad.last_entry().unwrap().get_mut().1 = LogPosition::MIN;
    assert!(matches!(
        retry.build(Some(id), bad).await,
        Err(Error::InvalidReceipt)
    ));
    assert!(retry.created.is_empty());
}

#[tokio::test]
async fn colliding_xor_slots_fall_back_to_a_complete_bloom_filter() {
    let store = Storage::in_memory();
    let mut merge = Merge::new(&store, "log");
    // Unique keys with identical slot words and different fingerprints.
    let entries: Entries = (0..PAGE)
        .map(|i| {
            (
                format!("{i:08x}{:024x}{:02x}{:030x}", 0, i % 256, 0),
                (hash(b"x"), LogPosition::MIN),
            )
        })
        .collect();
    let (_, link) = merge
        .pages(entries.clone())
        .await
        .unwrap()
        .pop_first()
        .unwrap();
    assert!(matches!(link.filter, Filter::Bloom { .. }));
    assert!(entries.keys().all(|k| link.possible(k)));
}

#[tokio::test]
async fn a_late_conflict_in_batched_sibling_reads_prevents_publication() {
    let store = Storage::in_memory();
    let mut seed = Merge::new(&store, "log");
    let mut leaves = Children::new();
    let count = LEAF_LINKS * (runs::CHECK_READS + 1);
    for i in 0..count {
        leaves.extend(seed.pages(records(i, 1)).await.unwrap());
    }
    let children = seed.directories(0, leaves).await.unwrap();
    let base = seed
        .write_index(Index::tree(Directory { level: 1, children }))
        .await
        .unwrap();
    for serial_checks in [true, false] {
        let cache = Archive {
            serial_checks,
            ..Default::default()
        };
        let mut merge = Merge::new(&store, "log");
        merge.cache = Some(&cache);
        let mut entries = records(0, count + 1);
        entries.get_mut(&key(count - 1)).unwrap().0 = hash(b"wrong");
        assert!(matches!(
            merge.build(Some(base.clone()), entries).await,
            Err(Error::InvalidReceipt)
        ));
        assert_eq!(merge.tree.reads.take().0, 1 + count / LEAF_LINKS + count);
        assert!(merge.created.is_empty());
        assert!(merge.obsolete.is_empty());
        let next = merge
            .build(Some(base.clone()), records(0, count + 1))
            .await
            .unwrap();
        assert_eq!(merge.tree.reads.take().0, 1 + count);
        assert_eq!(merge.tree.index(&next).await.unwrap().runs.len(), 1);
        check(&store, &next, &[0, count - 1, count]).await;
    }
}

#[test]
fn digest_decoding_accepts_only_canonical_lowercase_hex() {
    for i in 0..=u8::MAX {
        let bytes = [i; 32];
        let key = hex::encode(bytes);
        assert!(valid_hash(&key));
        assert_eq!(decode_hex(&key), Some(bytes));
        assert_eq!(filter_word(&key, 7), u32::from_be_bytes([i; 4]));
    }
    let key = "a".repeat(64);
    for invalid in ["A", "F", "g", "/", ":", " ", "\0", "é"] {
        for start in 0..=64 - invalid.len() {
            let mut bad = key.clone();
            bad.replace_range(start..start + invalid.len(), invalid);
            assert!(!valid_hash(&bad));
            assert_eq!(decode_hex::<32>(&bad), None);
        }
    }
    for bad in [&key[..63], &format!("{key}0")] {
        assert!(!valid_hash(bad));
        assert_eq!(decode_hex::<32>(bad), None);
    }
}

#[tokio::test]
async fn loading_refills_a_group_without_reading_past_its_publication_boundary() {
    let store = Storage::in_memory();
    let mut manifest = crate::Manifest::new_empty("load");
    let mut merge = Merge::new(&store, "log");
    manifest.receipt_archive = Some(merge.build(None, records(0, 1)).await.unwrap());
    store
        .put_bytes(
            &crate::manifest::manifest_path("log"),
            manifest.encode().unwrap(),
            PutMode::Create.into(),
        )
        .await
        .unwrap();
    let hot = "log/idempotency/claims/";
    let cache = hot::Hot::default();
    let mut ids = Vec::new();
    let mut keys = Vec::new();
    // Exactly 64 full primary pages. The first page also spills one
    // extra key to its child. A missing page comes first in the scan.
    for shard in 0..64 {
        let start = keys.len();
        let size = hot::CAPACITY + usize::from(shard == 0);
        let mut rows = Vec::new();
        for n in 0..size {
            let hash_key = if shard == 0 && n == 0 {
                key(0)
            } else {
                format!("{:02x}{:062x}", shard * 4, n + 1)
            };
            let mut receipt = Receipt::pending(hash(b"other"), &manifest, 1).unwrap();
            receipt.position = LogPosition::from_offset(keys.len() as u64 + 1);
            keys.push(hash_key);
            rows.push(if shard == 0 && n < 2 {
                hot::Row::Pending(receipt)
            } else {
                hot::Row::Committed(receipt.payload, receipt.position)
            });
        }
        let proposed: Vec<_> = keys[start..]
            .iter()
            .map(String::as_str)
            .zip(&rows)
            .collect();
        let claimed = cache.claim(&store, "log", &proposed, false).await.unwrap();
        ids.push(claimed.pages[0].path.clone());
    }
    let child = format!("{hot}000");
    let archive = Archive::default();
    let mut paths = futures::stream::iter(
        std::iter::once(format!("{hot}003"))
            .chain(ids)
            .chain([child.clone()])
            .map(Ok),
    )
    .boxed();
    let first = load_group(
        &store,
        "log",
        hot,
        &archive,
        PAGE_CONCURRENCY,
        &mut paths,
        &Entries::new(),
    )
    .await
    .unwrap();
    assert!(first.more);
    assert_eq!(
        first
            .retire
            .iter()
            .map(|(_, keys)| keys.len())
            .sum::<usize>(),
        GROUP - 1
    );
    assert_eq!(first.entries.len(), GROUP - 2);
    assert!(!first.entries.contains_key(&keys[0]));
    assert!(!first.entries.contains_key(&keys[1]));
    let last = load_group(
        &store,
        "log",
        hot,
        &archive,
        PAGE_CONCURRENCY,
        &mut paths,
        &Entries::new(),
    )
    .await
    .unwrap();
    assert!(!last.more);
    assert_eq!(last.retire.len(), 1);
    assert_eq!(last.retire[0].0.path, child);
    assert_eq!(last.entries.len(), 1);
    assert_eq!(compact_receipts(&store, "log").await.unwrap(), GROUP);
    let primary = hot::Page::load(&store, &format!("{hot}00"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(primary.body.rows.len(), 1);
    assert!(primary.body.rows.contains_key(&keys[1]));
    assert_eq!(compact_receipts(&store, "log").await.unwrap(), 0);
    for i in [3, hot::CAPACITY, GROUP] {
        assert_eq!(
            Archive::default()
                .lookup(&store, "log", &keys[i], &hash(b"other"))
                .await
                .unwrap(),
            Some(LogPosition::from_offset(i as u64 + 1))
        );
    }
}

#[tokio::test]
async fn invalid_receipt_after_the_read_window_aborts_the_whole_group() {
    let store = Storage::in_memory();
    let manifest = crate::Manifest::new_empty("load");
    let path = crate::manifest::manifest_path("log");
    store
        .put_bytes(&path, manifest.encode().unwrap(), PutMode::Create.into())
        .await
        .unwrap();
    let receipt = hot::Row::Committed(hash(b"payload"), LogPosition::MIN);
    let hot = "log/idempotency/claims";
    let valid = PAGE_CONCURRENCY.get() + 2;
    let cache = hot::Hot::default();
    for i in 0..valid {
        let key = format!("{:02x}{:062x}", i * 4, i);
        cache
            .claim(&store, "log", &[(&key, &receipt)], false)
            .await
            .unwrap();
    }
    let last = format!("{hot}/{valid:02x}");
    store
        .put_bytes(&last, vec![1], PutMode::Create.into())
        .await
        .unwrap();
    let before = store.get(&path).await.unwrap();
    assert!(matches!(
        compact_receipts(&store, "log").await,
        Err(Error::InvalidReceipt)
    ));
    assert_eq!(store.get(&path).await.unwrap(), before);
    assert_eq!(store.list_prefix(hot).await.unwrap().len(), valid + 1);
    assert!(store
        .list_prefix("log/idempotency/archive")
        .await
        .unwrap()
        .is_empty());
}
