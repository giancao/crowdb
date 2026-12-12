// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#[path = "dataset_payload_test/stream_faults.rs"]
mod stream_faults;

#[path = "common/dataset_composition.rs"]
mod composition;
#[path = "common/metadata.rs"]
mod metadata;
#[path = "common/write_storage.rs"]
mod write_storage;

use crowdb_access_dataset::{DatasetIdentity, DatasetUploads, NamespacePath, OperationId};
use crowdb_access_s3::metadata::TenantId;
use crowdb_protocol::frame::MAX_FRAME_BYTES;
use crowdb_sdk_native::{
    dataset::{BatchRequest, DatasetClient},
    s3::S3Client,
    OperationContext,
};
use md5::{Digest, Md5};
use std::{
    num::NonZeroU64,
    time::{Duration, Instant},
};

fn context(id: u64) -> OperationContext {
    OperationContext::new(
        NonZeroU64::new(id).unwrap(),
        Instant::now() + Duration::from_secs(10),
    )
}

#[tokio::test]
async fn framed_dataset_upload_and_s3_share_runtime_but_preserve_independent_authority() {
    let backend = write_storage::TestWriteStorage::new();
    let runtime = backend.runtime(metadata::client().await);
    let identity = DatasetIdentity::new(NamespacePath::root(), "payload").unwrap();
    let mut policy =
        crowdb_chunk_client::SmallWritePolicy::new(crowdb_protocol::chunkdb::rpc::ChunkType::DatasetShared);
    policy.writer_lease = std::time::Duration::from_secs(20);
    policy.conversion_enabled = false;
    policy.max_pipelines = 1;
    let dataset = DatasetClient::with_writer_policy(&runtime, identity.clone(), &policy).unwrap();
    let s3 = S3Client::new(runtime.clone(), TenantId::new(b"tenant".to_vec()).unwrap()).unwrap();
    s3.create_bucket(context(1), b"bucket").await.unwrap();
    dataset.create(context(2)).await.unwrap();
    let upload = OperationId::random();
    let digest: [u8; 16] = Md5::digest(b"retained").into();
    dataset
        .create_upload(context(3), upload, 8, 8, digest, u64::MAX)
        .await
        .unwrap();
    let buffer = runtime
        .allocate_producer(u32::try_from(MAX_FRAME_BYTES).unwrap())
        .unwrap()
        .initialize_framed(8, 0, |_, output| output.copy_from_slice(b"retained"))
        .unwrap();
    let views = buffer.payload_views();
    let pointer = views[0].as_ptr();
    dataset
        .upload_framed_part(context(4), upload, 0, buffer)
        .await
        .unwrap();
    assert!(
        backend.data.iter().any(|entry| {
            let bytes = entry.value();
            let start = bytes.as_ptr() as usize;
            (start..start + bytes.len()).contains(&(pointer as usize))
        }),
        "storage must retain the original framed producer allocation"
    );
    dataset.complete_upload(context(5), upload).await.unwrap();
    let location = DatasetUploads::location(&identity, upload).unwrap();
    let snapshot = composition::publish(&dataset, location.clone(), digest).await;
    dataset
        .control(context(60), |scope| async move {
            assert!(matches!(
                scope.uploads.abort(&location).await,
                Err(crowdb_access_dataset::UploadError::Conflict)
            ));
            Ok(())
        })
        .await
        .unwrap();
    let mut read = dataset
        .read_batch(
            context(7),
            BatchRequest {
                snapshot,
                sample_ids: vec![b"one".to_vec()],
                fields: vec!["value".into()],
            },
        )
        .await
        .unwrap();
    let held = read.body.next().await.unwrap().unwrap().buffer;
    assert_eq!(held.as_slice(), b"retained");
    assert!(read.body.next().await.unwrap().is_none());
    drop(dataset);
    assert!(s3.head_bucket(context(8), b"bucket").await.is_ok());
    runtime.shutdown().await.unwrap();
    assert_eq!(held.as_slice(), b"retained");
    assert_eq!(views[0].as_ref(), b"retained");
}

#[tokio::test]
async fn maximum_upload_part_keeps_every_producer_allocation_through_durable_write() {
    let backend = write_storage::TestWriteStorage::new();
    let runtime = backend.runtime(metadata::client().await);
    let identity = DatasetIdentity::new(NamespacePath::root(), "large-part").unwrap();
    let dataset = DatasetClient::new(&runtime, identity).unwrap();
    dataset.create(context(1)).await.unwrap();
    let data: Vec<u8> = (0..4 * 1024 * 1024)
        .map(|i| u8::try_from(i % 251).unwrap())
        .collect();
    let upload = OperationId::random();
    dataset
        .create_upload(
            context(2),
            upload,
            data.len() as u64,
            4 << 20,
            Md5::digest(&data).into(),
            u64::MAX,
        )
        .await
        .unwrap();
    let buffer = runtime.prepare_framed(&data).unwrap();
    let views = buffer.payload_views();
    dataset
        .upload_framed_part(context(3), upload, 0, buffer)
        .await
        .unwrap();
    for view in &views {
        assert!(
            backend.data.iter().any(|entry| {
                let bytes = entry.value();
                let start = bytes.as_ptr() as usize;
                (start..start + bytes.len()).contains(&(view.as_ptr() as usize))
            }),
            "every physical write must retain its original producer allocation"
        );
    }
    dataset.complete_upload(context(4), upload).await.unwrap();
    assert_eq!(views.concat(), data);
    runtime.shutdown().await.unwrap();
}

#[tokio::test]
async fn multipart_field_streams_a_short_last_part_and_preserves_held_buffers() {
    let backend = write_storage::TestWriteStorage::new();
    let runtime = backend.runtime(metadata::client().await);
    let identity = DatasetIdentity::new(NamespacePath::root(), "multipart").unwrap();
    let dataset = DatasetClient::new(&runtime, identity.clone()).unwrap();
    dataset.create(context(1)).await.unwrap();
    let upload = OperationId::random();
    let digest = Md5::digest(b"retained").into();
    // Pre-streaming sessions with small non-final parts remain readable and resumable.
    let legacy_key = DatasetUploads::location(&identity, upload).unwrap();
    dataset
        .control(context(2), |scope| async move {
            scope.uploads.create(&legacy_key, 8, 3, digest, u64::MAX).await?;
            Ok(())
        })
        .await
        .unwrap();
    for (index, part) in b"retained".chunks(3).enumerate() {
        let buffer = runtime.prepare_framed(part).unwrap();
        dataset
            .upload_framed_part(context(3), upload, u32::try_from(index).unwrap(), buffer)
            .await
            .unwrap();
    }
    dataset.complete_upload(context(4), upload).await.unwrap();
    let location = DatasetUploads::location(&identity, upload).unwrap();
    let snapshot = composition::publish(&dataset, location, digest).await;
    let mut read = dataset
        .read_batch(
            context(5),
            BatchRequest {
                snapshot,
                sample_ids: vec![b"one".to_vec()],
                fields: vec!["value".into()],
            },
        )
        .await
        .unwrap();
    let mut held = Vec::new();
    while let Some(part) = read.body.next().await.unwrap() {
        held.push(part.buffer);
    }
    assert!(read.body.is_complete());
    drop(read);
    runtime.shutdown().await.unwrap();
    assert_eq!(
        held.iter()
            .flat_map(|buffer| buffer.as_slice().iter().copied())
            .collect::<Vec<_>>(),
        b"retained"
    );
}

pub(crate) async fn wait_gate_or_exit<T: std::fmt::Debug>(
    gate: &metadata::TestMutationGate,
    task: &mut tokio::task::JoinHandle<T>,
    timeout: Duration,
    label: &str,
) {
    tokio::time::timeout(timeout, async {
        tokio::select! {
            permit = gate.entered.acquire() => permit.expect("gate semaphore closed").forget(),
            result = task => panic!("{label}: background task exited before reaching gate: {result:?}"),
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{label}: timed out waiting for mutation gate"));
}

#[tokio::test]
async fn retry_of_expired_part_intent_accepts_one_verified_live_mirror() {
    use bytes::Bytes;
    use crowdb_access_dataset::{
        ChunkKvDatasetStore, ChunkPayloadStorage, DatasetStore, UploadError, UploadPart,
    };
    use crowdb_chunk_client::{ChunkAllocator, ChunkIoClient, SmallWritePolicy};
    use crowdb_protocol::chunkdb::rpc::{ChunkType, QueryChunkRequest, Strip};
    use std::sync::{atomic::Ordering, Arc};
    let gate = Arc::new(metadata::TestMutationGate::default());
    let store = Arc::new(ChunkKvDatasetStore::new(
        metadata::client_with_gate(gate.clone()).await,
    ));
    let backend = write_storage::TestWriteStorage::new();
    let mut policy = SmallWritePolicy::new(ChunkType::DatasetShared);
    policy.conversion_enabled = false;
    policy.mirror_copies = 3;
    let chunks =
        ChunkIoClient::from_parts_with_small_policy(backend.clone(), backend.clone(), policy.clone())
            .unwrap();
    let uploads = DatasetUploads::new(store.clone(), Arc::new(ChunkPayloadStorage::new(chunks.clone())));
    let identity = DatasetIdentity::new(NamespacePath::root(), "retry").unwrap();
    let location = DatasetUploads::location(&identity, OperationId::random()).unwrap();
    let bytes = Bytes::from_static(b"durable data");
    uploads
        .create(
            &location,
            bytes.len() as u64,
            u32::try_from(bytes.len()).unwrap(),
            Md5::digest(&bytes).into(),
            1000,
        )
        .await
        .unwrap();
    gate.hold.store(true, Ordering::Release);
    let mut pending = tokio::spawn({
        let (uploads, location, bytes) = (uploads.clone(), location.clone(), bytes.clone());
        async move { uploads.put_part(&location, 0, bytes, 1).await }
    });
    // Admit Reserved and Intent. Halt the original request before Accepted is submitted.
    for step in 0..2 {
        wait_gate_or_exit(
            &gate,
            &mut pending,
            Duration::from_secs(10),
            &format!("admit step {step}"),
        )
        .await;
        gate.permits.add_permits(1);
    }
    wait_gate_or_exit(&gate, &mut pending, Duration::from_secs(10), "hold Accepted").await;
    pending.abort();
    let _ = pending.await;
    gate.hold.store(false, Ordering::Release);
    let mut key = location.clone();
    key.extend_from_slice(b"\0P\0\0\0\0");
    let entry: serde_json::Value =
        serde_json::from_slice(&store.get(&key).await.unwrap().unwrap().bytes).unwrap();
    assert_eq!(entry["state"], "Intent");
    let part: UploadPart = serde_json::from_value(entry["part"].clone()).unwrap();
    let query = QueryChunkRequest {
        chunk_id: part.locations[0].chunk_id,
    };
    let chunk = backend.query_chunk(query.clone()).await.unwrap().chunk.unwrap();
    assert_eq!(chunk.acknowledged_cursor, 0);
    let Some(Strip::MirrorStrip(mirror)) = &chunk.strips[0].strip else {
        panic!("expected mirrors")
    };
    for bad in &mirror.segments[..2] {
        let id = bad.disk_id.unwrap();
        let key = (id.high, id.low, 0);
        let previous = backend.data.get(&key).unwrap().value().clone();
        backend.data.insert(key, Bytes::from(vec![0; previous.len()]));
    }
    let calls = backend.writes.load(Ordering::Relaxed);
    let fresh_client =
        ChunkIoClient::from_parts_with_small_policy(backend.clone(), backend.clone(), policy).unwrap();
    let fresh = DatasetUploads::new(store, Arc::new(ChunkPayloadStorage::new(fresh_client.clone())));
    assert!(matches!(
        fresh.put_part(&location, 0, bytes.clone(), 2).await,
        Err(UploadError::Pending)
    ));
    assert_eq!(fresh.put_part(&location, 0, bytes, 200).await.unwrap(), part);
    assert_eq!(backend.writes.load(Ordering::Relaxed), calls);
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let chunk = backend.query_chunk(query.clone()).await.unwrap().chunk.unwrap();
            if chunk.strips[0].unavailable_segments.len() == 2 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    chunks.shutdown_small_writes().await.unwrap();
    fresh_client.shutdown_small_writes().await.unwrap();
}

#[tokio::test]
async fn direct_32_and_200_mib_stream_through_dataset_dedicated_and_rotate() {
    use bytes::Bytes;
    use crowdb_access_dataset::ChunkPayloadStorage;
    use crowdb_chunk_client::SmallWritePolicy;
    use crowdb_protocol::chunkdb::rpc::ChunkType;
    use futures::stream;
    let storage = write_storage::TestWriteStorage::new();
    let counts = std::sync::Arc::new(metadata::TestMutationGate::default());
    let runtime = storage.runtime(metadata::client_with_gate(counts.clone()).await);
    let identity = DatasetIdentity::new(NamespacePath::root(), "direct").unwrap();
    let shared = SmallWritePolicy::new(ChunkType::DatasetShared);
    let mut large = ChunkPayloadStorage::large_policy(8, 4, 1 << 20);
    let layout = std::sync::Arc::make_mut(&mut large.client);
    layout.large_mirror_copies = Some(1);
    layout.max_chunk_size = 16 << 20;
    let client = DatasetClient::with_write_policies(&runtime, identity.clone(), &shared, large, 0.9).unwrap();
    client.create(context(1)).await.unwrap();
    for (mib, declared) in [(32, true), (200, false)] {
        let chunk = Bytes::from(vec![u8::try_from(mib).unwrap(); 1 << 20]);
        let mut hash = Md5::new();
        for _ in 0..mib {
            hash.update(&chunk);
        }
        let expected: [u8; 16] = hash.finalize().into();
        let length = mib << 20;
        let id = OperationId::random();
        let ctx = OperationContext::new(
            NonZeroU64::new(2).unwrap(),
            Instant::now() + Duration::from_secs(180),
        );
        let before = (
            counts.reads.load(std::sync::atomic::Ordering::Relaxed),
            counts.writes.load(std::sync::atomic::Ordering::Relaxed),
            storage.writes.load(std::sync::atomic::Ordering::Relaxed),
        );
        let receipt = client
            .upload_direct(
                ctx,
                id,
                declared.then_some(length),
                Some(length / 2),
                declared.then_some(expected),
                stream::iter((0..mib).map(|_| Ok(chunk.clone()))),
                u64::MAX,
            )
            .await
            .unwrap();
        let reads = counts.reads.load(std::sync::atomic::Ordering::Relaxed) - before.0;
        let mutations = counts.writes.load(std::sync::atomic::Ordering::Relaxed) - before.1;
        let writes = storage.writes.load(std::sync::atomic::Ordering::Relaxed) - before.2;
        println!("Dataset direct {mib} MiB: metadata point reads={reads} mutations={mutations} disk writes={writes}");
        assert_eq!(receipt.length, length);
        assert_eq!(receipt.md5, expected);
        assert_eq!(receipt.parts.len(), 1);
        let locs = &receipt.parts[0].locations;
        assert!(locs.len() > 1);
        assert!(locs.iter().all(|loc| loc.chunk_id.unwrap().high >> 56
            == ChunkType::DatasetDedicated as u64
            && loc.padding_length == 0));
        let location = DatasetUploads::location(&identity, id).unwrap();
        client
            .control(
                OperationContext::new(
                    NonZeroU64::new(3).unwrap(),
                    Instant::now() + Duration::from_secs(180),
                ),
                |scope| async move {
                    let mut read = scope.uploads.read_part_stream(&location, 0).await?;
                    while read.next().await?.is_some() {}
                    assert_eq!(read.verified_digest(), Some((length, expected)));
                    Ok(())
                },
            )
            .await
            .unwrap();
    }
    runtime.shutdown().await.unwrap();
}

#[tokio::test]
async fn active_ec_selects_the_writer_at_the_byte_boundary() {
    use bytes::Bytes;
    use crowdb_access_dataset::ChunkPayloadStorage;
    use crowdb_chunk_client::{ChunkAllocator, SmallWritePolicy};
    use crowdb_protocol::chunkdb::rpc::{ChunkType, QueryChunkRequest, Strip};
    for (data, parity, threshold) in [(8, 4, 7_549_748_usize), (4, 2, 3_774_874), (4, 1, 3_774_874)] {
        let storage = write_storage::TestWriteStorage::new();
        let runtime = storage.runtime(metadata::client().await);
        let identity = DatasetIdentity::new(NamespacePath::root(), "boundary").unwrap();
        let mut shared = SmallWritePolicy::new(ChunkType::DatasetShared);
        shared.conversion_enabled = false;
        shared.max_batch_bytes = shared.object_limit;
        let large = ChunkPayloadStorage::large_policy(data, parity, 1 << 20);
        let client = DatasetClient::with_write_policies(&runtime, identity, &shared, large, 0.9).unwrap();
        client.create(context(1)).await.unwrap();
        for size in [threshold - 1, threshold, threshold + 1, 5 << 20] {
            let bytes = Bytes::from(vec![0x62; size]);
            let receipts = client
                .upload_direct(
                    context(2),
                    OperationId::random(),
                    Some(size as u64),
                    None,
                    None,
                    futures::stream::once(async move { Ok(bytes) }),
                    u64::MAX,
                )
                .await
                .unwrap();
            let chunk = storage
                .query_chunk(QueryChunkRequest {
                    chunk_id: receipts.parts[0].locations[0].chunk_id,
                })
                .await
                .unwrap()
                .chunk
                .unwrap();
            if size < threshold {
                assert_eq!(chunk.chunk_type, ChunkType::DatasetShared as i32);
            } else {
                assert_eq!(chunk.chunk_type, ChunkType::DatasetDedicated as i32);
                let Some(Strip::EcStrip(layout)) = &chunk.strips[0].strip else {
                    panic!("expected EC")
                };
                assert_eq!(
                    (layout.data_num as usize, layout.code_num as usize),
                    (data, parity)
                );
            }
        }
        runtime.shutdown().await.unwrap();
    }
}
