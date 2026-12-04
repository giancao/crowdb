// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::*;
use crowdb_protocol::chunkdb::rpc::Location;

#[tokio::test(start_paused = true)]
async fn failed_lease_renewal_leaves_the_chunk_to_the_finalizer() {
    let configured = policy();
    let renewal = configured.writer_lease / 2;
    let (client, allocator, _) = client(configured);
    let mut writer = client.prepare_small_write(16).await.unwrap();
    writer
        .on_data(Bytes::from_static(b"0123456789abcdef"))
        .await
        .unwrap();
    let location = writer.finish_durable().await.unwrap().remove(0);

    allocator.reject_writer.store(true, Ordering::Relaxed);
    tokio::time::advance(renewal).await;
    tokio::time::timeout(renewal, allocator.advance_entered.notified())
        .await
        .unwrap();
    let _ = client.shutdown_small_writes().await;
    let chunk = allocator
        .query_chunk(QueryChunkRequest {
            chunk_id: location.chunk_id,
        })
        .await
        .unwrap()
        .chunk
        .unwrap();
    assert_eq!(chunk.state, ChunkState::Active as i32);
}

#[tokio::test(start_paused = true)]
async fn lease_renewal_preserves_the_published_layout_without_exposing_a_cursor() {
    let mut configured = policy();
    configured.conversion_enabled = true;
    configured.memory_budget = 64 * 1024 * 1024;
    configured.chunk_capacity = 2 * 1024 * 1024;
    configured.small_strip_prefetch_count = 2;
    let renewal = configured.writer_lease / 2;
    let (client, allocator, disk) = client(configured);
    let mut writer = client.prepare_small_write(16).await.unwrap();
    let original = allocator
        .state
        .lock()
        .unwrap()
        .chunks
        .values()
        .next()
        .unwrap()
        .clone();
    assert!(original.capacity > 0);
    assert_eq!(original.acknowledged_cursor, 0);
    tokio::time::sleep(renewal + Duration::from_millis(1)).await;
    for _ in 0..1000 {
        if allocator.snapshot().2 > 0 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(
        allocator.snapshot().2 > 0,
        "the empty writer must renew before submission"
    );
    {
        let state = allocator.state.lock().unwrap();
        let published = state.chunks.values().next().unwrap();
        assert_eq!(published.capacity, original.capacity);
        assert_eq!(published.strips, original.strips);
        assert_eq!(published.acknowledged_cursor, 0);
    }
    writer
        .on_data(Bytes::from_static(b"0123456789abcdef"))
        .await
        .unwrap();
    let locations = writer.finish_durable().await.unwrap();
    assert_eq!(locations.len(), 1);
    assert_eq!(locations[0].offset, 0);
    for (_, _, image) in disk.writes.lock().unwrap().iter() {
        let frame = parse_frame(image, locations[0].chunk_id.unwrap()).unwrap();
        assert_eq!(frame.payload, b"0123456789abcdef");
    }
    assert_eq!(disk.calls(), 3);
    client.shutdown_small_writes().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn an_idle_prepared_replacement_still_writes_at_zero_after_renewal() {
    let mut configured = policy();
    configured.conversion_enabled = true;
    configured.memory_budget = 64 * 1024 * 1024;
    configured.chunk_capacity = 2 * 1024 * 1024;
    configured.small_strip_prefetch_count = 2;
    let renewal = configured.writer_lease / 2;
    let (client, allocator, _) = client(configured);
    let payload = Bytes::from(vec![0x5a; MAX_SMALL]);
    let mut writer = client.prepare_small_write(MAX_SMALL).await.unwrap();
    writer.on_data(payload.clone()).await.unwrap();
    let original = writer.finish_durable().await.unwrap()[0].chunk_id;
    for _ in 0..1000 {
        if allocator.snapshot().0 == 2 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(
        allocator.snapshot().0,
        2,
        "a replacement must be prepared before renewal"
    );
    let prepared = allocator
        .state
        .lock()
        .unwrap()
        .chunks
        .get(&(original.unwrap().high, 2))
        .unwrap()
        .clone();
    tokio::time::sleep(renewal + Duration::from_millis(1)).await;
    {
        let state = allocator.state.lock().unwrap();
        assert!(state.advances >= 2, "current and prepared chunks must both renew");
        let replacement = state.chunks.get(&(original.unwrap().high, 2)).unwrap();
        assert!(
            replacement.modify_ts > prepared.modify_ts,
            "the prepared replacement must renew"
        );
        assert_eq!(replacement.strips, prepared.strips);
        assert_eq!(replacement.acknowledged_cursor, 0);
    }
    for _ in 1..32 {
        let mut writer = client.prepare_small_write(MAX_SMALL).await.unwrap();
        writer.on_data(payload.clone()).await.unwrap();
        assert_eq!(writer.finish_durable().await.unwrap()[0].chunk_id, original);
    }
    let mut writer = client.prepare_small_write(16).await.unwrap();
    writer
        .on_data(Bytes::from_static(b"replacement-data"))
        .await
        .unwrap();
    let location = writer.finish_durable().await.unwrap().remove(0);
    assert_ne!(location.chunk_id, original);
    assert_eq!(location.offset, 0);
    client.shutdown_small_writes().await.unwrap();
}

async fn write_lease_test_object(client: &ChunkIoClient) -> Location {
    let mut writer = client.prepare_small_write(16).await.unwrap();
    writer
        .on_data(Bytes::from_static(b"0123456789abcdef"))
        .await
        .unwrap();
    writer.finish_durable().await.unwrap().remove(0)
}

#[tokio::test(start_paused = true)]
async fn pending_renewal_at_expiry_rotates_the_queued_write() {
    let configured = policy();
    let lease = configured.writer_lease;
    let (client, allocator, disk) = client(configured);
    let old = write_lease_test_object(&client).await;
    let old_writes = disk.calls();

    allocator
        .advance_delay_ms
        .store(lease.as_millis().try_into().unwrap(), Ordering::Relaxed);
    tokio::time::advance(lease / 2).await;
    allocator.advance_entered.notified().await;
    let mut queued = client.prepare_small_write(16).await.unwrap();
    queued
        .on_data(Bytes::from_static(b"0123456789abcdef"))
        .await
        .unwrap();
    let writing = tokio::spawn(async move { queued.finish_durable().await });
    tokio::task::yield_now().await;
    assert!(!writing.is_finished());
    assert_eq!(disk.calls(), old_writes);

    allocator.advance_delay_ms.store(0, Ordering::Relaxed);
    // Both the old timer and the delayed successful RPC can now be ready.
    tokio::time::advance(lease).await;
    let new = writing.await.unwrap().unwrap().remove(0);
    assert_ne!(old.chunk_id, new.chunk_id);
    assert_eq!(new.offset, 0);
    let id = new.chunk_id.unwrap();
    for (_, offset, image) in &disk.writes.lock().unwrap()[old_writes..] {
        assert_eq!(*offset, id.low * 4096 * 4096);
        assert_eq!(parse_frame(image, id).unwrap().payload, b"0123456789abcdef");
    }
    assert_eq!(disk.calls(), old_writes * 2);
    assert_eq!(allocator.snapshot().3, 0);
    client.shutdown_small_writes().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn transient_renewal_retries_within_the_old_grant_or_rotates_at_expiry() {
    for recovers in [true, false] {
        let configured = policy();
        let lease = configured.writer_lease;
        let (client, allocator, disk) = client(configured);
        let old = write_lease_test_object(&client).await;
        let writes = disk.calls();
        let advances = allocator.snapshot().2;
        allocator
            .transient_advances
            .store(if recovers { 1 } else { 100 }, Ordering::Relaxed);
        tokio::time::advance(lease / 2).await;
        allocator.advance_entered.notified().await;
        if recovers {
            tokio::time::timeout(lease / 2, async {
                while allocator.snapshot().2 == advances {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("renewal succeeds inside the original grant");
            tokio::time::advance(lease / 2).await;
        } else {
            tokio::time::advance(lease / 2).await;
            allocator.transient_advances.store(0, Ordering::Relaxed);
        }
        assert_eq!(disk.calls(), writes);
        let next = write_lease_test_object(&client).await;
        assert_eq!(next.chunk_id == old.chunk_id, recovers);
        if !recovers {
            assert_eq!(next.offset, 0);
            for (_, _, image) in &disk.writes.lock().unwrap()[writes..] {
                assert!(parse_frame(image, next.chunk_id.unwrap()).is_ok());
            }
        }
        client.shutdown_small_writes().await.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn a_lost_renewal_reply_requires_a_fresh_grant_before_the_old_deadline() {
    let configured = policy();
    let lease = configured.writer_lease;
    let (client, allocator, disk) = client(configured);
    let old = write_lease_test_object(&client).await;
    let advances = allocator.snapshot().2;
    let writes = disk.calls();
    allocator.lose_advance_reply.store(true, Ordering::Relaxed);
    tokio::time::advance(lease / 2).await;
    allocator.advance_entered.notified().await;

    // First apply loses its reply. Retrying its version conflicts, then the
    // writer reads the current version and submits a fresh renewal.
    tokio::time::timeout(lease / 2, async {
        while allocator.snapshot().2 < advances + 3 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("three renewal attempts inside the original window");
    tokio::time::advance(lease / 2).await;
    assert_eq!(disk.calls(), writes);
    assert_eq!(write_lease_test_object(&client).await.chunk_id, old.chunk_id);
    client.shutdown_small_writes().await.unwrap();
}

#[derive(Default)]
struct PausedIntent {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

#[async_trait]
impl crowdb_chunk_client::SmallWriteIntent for PausedIntent {
    async fn before_write(&self, _: &Location) -> Result<()> {
        self.entered.notify_one();
        self.release.notified().await;
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn expiry_during_an_intent_stops_the_old_batch_and_rotates_the_next_write() {
    let configured = policy();
    let lease = configured.writer_lease;
    let (client, _, disk) = client(configured);
    let old = write_lease_test_object(&client).await;
    let writes = disk.calls();
    let intent = Arc::new(PausedIntent::default());
    let mut pinned = client.prepare_small_write(16).await.unwrap();
    pinned
        .on_data(Bytes::from_static(b"0123456789abcdef"))
        .await
        .unwrap();
    let gate = Arc::clone(&intent);
    let pinned = tokio::spawn(async move { pinned.finish_durable_with_intent(gate).await });
    intent.entered.notified().await;
    tokio::time::advance(lease).await;
    intent.release.notify_one();
    assert!(pinned.await.unwrap().is_err());
    assert_eq!(disk.calls(), writes);
    let next = write_lease_test_object(&client).await;
    assert_ne!(next.chunk_id, old.chunk_id);
    assert_eq!(next.offset, 0);
    client.shutdown_small_writes().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_short_server_grant_controls_renewals_even_with_the_production_client_default() {
    let mut configured = policy();
    configured.writer_lease = SmallWritePolicy::new(ChunkType::S3Shared).writer_lease;
    let allocator = Arc::new(MockAllocator {
        grant_limit: Some(Duration::from_secs(4)),
        ..Default::default()
    });
    let disk = Arc::new(RecordingDiskWriter::default());
    let client = ChunkIoClient::from_parts_with_small_policy(allocator.clone(), disk, configured).unwrap();
    let old = write_lease_test_object(&client).await;
    for _ in 0..4 {
        let prior = allocator.snapshot().2;
        tokio::time::advance(Duration::from_secs(2)).await;
        tokio::time::timeout(Duration::from_millis(100), async {
            while allocator.snapshot().2 == prior {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
    }
    assert_eq!(write_lease_test_object(&client).await.chunk_id, old.chunk_id);
    client.shutdown_small_writes().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn an_expired_writer_cannot_start_io_on_a_delayed_repair_target() {
    let configured = policy();
    let lease = configured.writer_lease;
    let copies = usize::try_from(configured.mirror_copies).unwrap();
    let gate = Arc::new(tokio::sync::Notify::new());
    let allocator = Arc::new(MockAllocator {
        replacement_gate: Some(gate.clone()),
        ..Default::default()
    });
    let disk = Arc::new(RecordingDiskWriter::default());
    let client =
        ChunkIoClient::from_parts_with_small_policy(allocator.clone(), disk.clone(), configured).unwrap();
    let old = write_lease_test_object(&client).await;
    disk.fail.store(true, Ordering::Relaxed);
    let submitting = client.clone();
    let writing = tokio::spawn(async move { write_lease_test_object(&submitting).await });
    allocator.replacement_entered.notified().await;
    let original_attempts = disk.calls();
    tokio::time::advance(lease).await;
    disk.fail.store(false, Ordering::Relaxed);
    gate.notify_one();
    let next = writing.await.unwrap();
    assert_ne!(next.chunk_id, old.chunk_id);
    assert_eq!(disk.calls(), original_attempts + copies);
    assert_eq!(allocator.state.lock().unwrap().replacements, 0);
    client.shutdown_small_writes().await.unwrap();
}

#[tokio::test]
async fn parity_fsync_failure_rewrites_the_replacement_or_seals_the_idle_chunk() {
    const MIB: u64 = 1024 * 1024;
    for failure in [0, 20, u64::MAX] {
        let mut configured = policy();
        configured.memory_budget = 32 * usize::try_from(MIB).unwrap();
        configured.conversion_enabled = true;
        configured.writer_lease = Duration::from_secs(30);
        configured.chunk_capacity = 32 * MIB;
        let (client, allocator, disk) = client(configured);
        disk.fail_parity_disk.store(failure, Ordering::Relaxed);
        let mut id = None;
        for index in 0..128 {
            let mut writer = client.prepare_small_write(MAX_SMALL).await.unwrap();
            writer
                .on_data(Bytes::from(vec![u8::try_from(index).unwrap(); MAX_SMALL]))
                .await
                .unwrap();
            let written = writer.finish_durable().await.unwrap().remove(0);
            assert_eq!(written.offset, index * 65536);
            id = written.chunk_id;
            if index < 127 {
                let current = allocator
                    .query_chunk(QueryChunkRequest { chunk_id: id })
                    .await
                    .unwrap()
                    .chunk
                    .unwrap();
                assert_eq!(current.acknowledged_cursor, 0);
                assert_eq!(current.strips.len(), 8);
                assert_eq!(current.closed_strip_sequence, None);
            }
        }
        let chunk = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let chunk = allocator
                    .query_chunk(QueryChunkRequest { chunk_id: id })
                    .await
                    .unwrap()
                    .chunk
                    .unwrap();
                if chunk.acknowledged_cursor == 8 * MIB {
                    break chunk;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(allocator.snapshot().2, 0);
        if failure == u64::MAX {
            assert_eq!(chunk.state, ChunkState::Sealed as i32);
            assert!(chunk
                .strips
                .iter()
                .all(|strip| matches!(strip.strip, Some(Strip::MirrorStrip(_)))));
            let mut next = client.prepare_small_write(1).await.unwrap();
            next.on_data(Bytes::from_static(b"x")).await.unwrap();
            assert_ne!(next.finish_durable().await.unwrap()[0].chunk_id, id);
        } else {
            assert_eq!(chunk.state, ChunkState::Active as i32);
            let Some(Strip::EcStrip(ec)) = &chunk.strips[0].strip else {
                panic!("expected foreground EC")
            };
            let target = if failure == 0 { 20 } else { 120 };
            assert_eq!(ec.segments[8].disk_id.unwrap().high, target);
            let writes = disk.writes.lock().unwrap();
            let image: Vec<_> = writes
                .iter()
                .filter(|(disk, _, _)| *disk == target)
                .flat_map(|(_, _, data)| data.iter().copied())
                .collect();
            assert_eq!(image.len(), usize::try_from(MIB).unwrap());
            if failure == 20 {
                let old: Vec<_> = writes
                    .iter()
                    .filter(|(disk, _, _)| *disk == failure)
                    .flat_map(|(_, _, data)| data.iter().copied())
                    .collect();
                assert_eq!(image, old);
            }
        }
        client.shutdown_small_writes().await.unwrap();
    }
}
