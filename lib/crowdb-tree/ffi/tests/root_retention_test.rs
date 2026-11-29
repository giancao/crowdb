// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
use crowdb_tree_ffi::{AsyncCrowdbtree, Config, Crowdbtree, PageStore, TreeTuningOptions};
use std::sync::Arc;

#[test]
fn tuning_defaults_retain_three_roots_for_one_hour() {
    let tuning = TreeTuningOptions::default();
    assert_eq!(tuning.min_retained_roots, 3);
    assert_eq!(tuning.root_retention_duration_ms, 3_600_000);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tuning_keeps_the_configured_roots_and_reports_the_oldest_retained_coverage() {
    let mut config = Config {
        page_store: Some(Arc::new(PageStore::open_mem(1).unwrap())),
        ..Default::default()
    };
    config.tuning.min_retained_roots = 2;
    config.tuning.root_retention_duration_ms = 0;
    let tree = Arc::new(Crowdbtree::open_async(&config).await.unwrap());
    assert_eq!(tree.oldest_retained_coverage(), None);
    for slot in 1..=3u64 {
        tree.apply_put(slot, b"key", slot.to_string().as_bytes()).unwrap();
        AsyncCrowdbtree::from_handle(tree.clone())
            .flush_with_persistent()
            .await
            .unwrap();
        assert_eq!(tree.durable_coverage(), slot);
        // The newest two roots stay; the older of them bounds WAL reclamation.
        assert_eq!(
            tree.oldest_retained_coverage(),
            Some(slot.saturating_sub(1).max(1))
        );
    }
    Arc::try_unwrap(tree)
        .unwrap()
        .begin_close()
        .unwrap()
        .wait()
        .await
        .unwrap();

    let reopened = Crowdbtree::open_async(&config).await.unwrap();
    assert_eq!(reopened.durable_coverage(), 3);
    assert_eq!(reopened.oldest_retained_coverage(), Some(2));
    assert_eq!(reopened.get(b"key").unwrap(), Some((3, b"3".to_vec())));
    reopened.begin_close().unwrap().wait().await.unwrap();
}

/// Nothing writes to the tree after its third root. The host's persistent
/// rounds go on, find nothing changed, and still let the two older roots go
/// once the duration has passed, so the WAL prefix they held can be reclaimed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn persistent_rounds_of_an_idle_tree_retire_the_roots_that_expire() {
    let mut config = Config {
        page_store: Some(Arc::new(PageStore::open_mem(1).unwrap())),
        ..Default::default()
    };
    config.tuning.min_retained_roots = 1;
    config.tuning.root_retention_duration_ms = 1_000;
    let tree = Arc::new(Crowdbtree::open_async(&config).await.unwrap());
    let rounds = AsyncCrowdbtree::from_handle(tree.clone());
    for slot in 1..=3u64 {
        tree.apply_put(slot, b"key", slot.to_string().as_bytes()).unwrap();
        rounds.flush_with_persistent().await.unwrap();
    }
    assert_eq!(tree.durable_coverage(), 3);

    // The duration is a second; poll the rounds rather than wait it out.
    let started = std::time::Instant::now();
    while tree.oldest_retained_coverage() != Some(3) {
        assert!(
            started.elapsed() < std::time::Duration::from_secs(20),
            "idle rounds left the expired roots in place: oldest coverage {:?}",
            tree.oldest_retained_coverage()
        );
        rounds.flush_with_persistent().await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(tree.durable_coverage(), 3);
    assert_eq!(tree.get(b"key").unwrap(), Some((3, b"3".to_vec())));
    drop(rounds);
    Arc::try_unwrap(tree)
        .unwrap()
        .begin_close()
        .unwrap()
        .wait()
        .await
        .unwrap();
}
