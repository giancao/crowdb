// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::*;

#[tokio::test]
async fn same_hash_admission_probes_other_pipelines_before_waiting() {
    let mut configured = policy();
    configured.min_pipelines = 2;
    configured.max_pipelines = 2;
    let (client, _, _) = client(configured);
    let mut first = client
        .prepare_shared_object_write_for_key(1024 * 1024, b"same")
        .await
        .unwrap();
    let mut second = tokio::time::timeout(
        Duration::from_secs(1),
        client.prepare_shared_object_write_for_key(1024 * 1024, b"same"),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(client.small_write_metrics().reserved_bytes, 2 * 1024 * 1024);
    let pending_client = client.clone();
    let pending = tokio::spawn(async move {
        pending_client
            .prepare_shared_object_write_for_key(1024 * 1024, b"same")
            .await
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!pending.is_finished());
    first.on_error().await.unwrap();
    let mut third = tokio::time::timeout(Duration::from_secs(1), pending)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    second.on_error().await.unwrap();
    third.on_error().await.unwrap();
    client.shutdown_small_writes().await.unwrap();
}

#[tokio::test]
async fn ordinary_batches_extend_the_visible_layout_only_when_needed() {
    let mut configured = policy();
    configured.small_strip_prefetch_count = 4;
    let (client, allocator, _) = client(configured);
    for index in 0..33 {
        let mut writer = client.prepare_small_write(MAX_SMALL).await.unwrap();
        writer.on_data(Bytes::from(vec![1; MAX_SMALL])).await.unwrap();
        let location = writer.finish_durable().await.unwrap().remove(0);
        assert_eq!(location.offset, index * 65536);
        assert_eq!(allocator.snapshot().1, usize::from(index >= 16));
        assert_eq!(allocator.snapshot().2, 0);
    }
    assert_eq!(allocator.reserve_calls.load(Ordering::Relaxed), 0);
    client.shutdown_small_writes().await.unwrap();
}

#[tokio::test]
async fn waiting_shared_admission_terminates_when_the_pool_closes() {
    let mut configured = policy();
    configured.min_pipelines = 1;
    configured.max_pipelines = 1;
    configured.memory_budget = 2 * 1024 * 1024;
    let (client, _, _) = client(configured);
    let mut held = client
        .prepare_shared_object_write_for_key(1024 * 1024, b"held")
        .await
        .unwrap();
    let waiting_client = client.clone();
    let waiting = tokio::spawn(async move {
        waiting_client
            .prepare_shared_object_write_for_key(1024 * 1024, b"waiting")
            .await
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!waiting.is_finished());
    client.shutdown_small_writes().await.unwrap();
    let result = tokio::time::timeout(Duration::from_secs(1), waiting)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(result, Err(IoError::Finished)));
    held.on_error().await.unwrap();
}

#[tokio::test]
async fn an_overlapping_append_layout_is_rejected_before_disk_io() {
    let allocator = Arc::new(MockAllocator {
        mismatched_refill_response: true,
        ..Default::default()
    });
    let disk = Arc::new(RecordingDiskWriter::default());
    let client =
        ChunkIoClient::from_parts_with_small_policy(allocator.clone(), disk.clone(), policy()).unwrap();
    for _ in 0..16 {
        let mut writer = client.prepare_small_write(MAX_SMALL).await.unwrap();
        writer.on_data(Bytes::from(vec![1; MAX_SMALL])).await.unwrap();
        writer.finish_durable().await.unwrap();
    }
    let completed_calls = disk.calls();
    let mut writer = client.prepare_small_write(MAX_SMALL).await.unwrap();
    writer.on_data(Bytes::from(vec![2; MAX_SMALL])).await.unwrap();
    assert!(writer.finish_durable().await.is_err());
    assert_eq!(disk.calls(), completed_calls);
    let _ = client.shutdown_small_writes().await;
}
