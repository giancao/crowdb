// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::{metadata, write_storage};
use bytes::Bytes;
use crowdb_access_dataset::{
    ChunkKvDatasetStore, ChunkPayloadStorage, DatasetIdentity, DatasetUploads, NamespacePath, OperationId,
    UploadError, UploadState,
};
use crowdb_chunk_client::{ChunkIoClient, SmallWritePolicy};
use crowdb_protocol::chunkdb::rpc::ChunkType;
use futures::{stream, StreamExt};
use std::sync::{atomic::Ordering, Arc};
use std::time::Duration;

#[tokio::test]
async fn interrupted_dedicated_writes_replay_from_the_durable_receipt() {
    let gate = Arc::new(metadata::TestMutationGate::default());
    let loss = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let kv = metadata::client_with_loss_and_gate(loss.clone(), gate.clone()).await;
    let storage = write_storage::TestWriteStorage::new();
    let small = SmallWritePolicy::new(ChunkType::DatasetShared);
    let chunks =
        ChunkIoClient::from_parts_with_small_policy(storage.clone(), storage.clone(), small).unwrap();
    let uploads = uploads_with_rotation(kv, &chunks);
    let identity = DatasetIdentity::new(NamespacePath::root(), "faults").unwrap();
    for stage in ["disk", "rotated", "sealed", "reply"] {
        let live_before = storage.live_dedicated(ChunkType::DatasetDedicated);
        let key = DatasetUploads::location(&identity, OperationId::random()).unwrap();
        let page = Bytes::from(vec![0x55; 1 << 20]);
        let stopped = Arc::new(tokio::sync::Notify::new());
        storage.block_write.store(stage == "disk", Ordering::Release);
        gate.hold
            .store(matches!(stage, "sealed" | "reply"), Ordering::Release);
        let input = stream::iter((0..6).map({
            let page = page.clone();
            move |_| Ok(page.clone())
        }));
        let input = input.chain(stream::once({
            let stop = stopped.clone();
            async move {
                if stage == "rotated" {
                    stop.notify_one();
                    std::future::pending::<()>().await;
                }
                Ok(Bytes::new())
            }
        }));
        let request = tokio::spawn({
            let uploads = uploads.clone();
            let key = key.clone();
            async move {
                uploads
                    .put_direct_stream(&key, Some(6 << 20), None, None, input, 1, 100)
                    .await
            }
        });
        tokio::time::timeout(Duration::from_secs(10), async {
            match stage {
                "disk" => storage.write_started.notified().await,
                "rotated" => stopped.notified().await,
                _ => gate.entered.acquire().await.unwrap().forget(),
            }
        })
        .await
        .unwrap();
        if stage == "reply" {
            // Allow session creation, reservation and acceptance, then lose the completion reply.
            for _ in 0..3 {
                gate.permits.add_permits(1);
                gate.entered.acquire().await.unwrap().forget();
            }
            loss.store(true, Ordering::Release);
            gate.permits.add_permits(1);
            assert_eq!(request.await.unwrap().unwrap().state, UploadState::Complete);
            loss.store(false, Ordering::Release);
        } else {
            request.abort();
            let _ = request.await;
            assert!(matches!(uploads.get(&key).await, Err(UploadError::NotFound)));
        }
        gate.hold.store(false, Ordering::Release);
        storage.block_write.store(false, Ordering::Release);
        storage.write_allowed.notify_waiters();
        if stage != "reply" {
            tokio::time::timeout(Duration::from_secs(10), async {
                while storage.live_dedicated(ChunkType::DatasetDedicated) != live_before {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("cancelled request retained private allocations");
        }
        let before = storage.writes.load(Ordering::Relaxed);
        let received = uploads
            .put_direct_stream(
                &key,
                Some(6 << 20),
                None,
                None,
                stream::iter((0..6).map(|_| Ok(page.clone()))),
                2,
                100,
            )
            .await
            .unwrap();
        assert_eq!(received.state, UploadState::Complete);
        assert!(received.parts[0].locations.len() >= 3);
        if stage == "reply" {
            assert_eq!(storage.writes.load(Ordering::Relaxed), before);
        }
    }
    verify_delete_failure(&uploads, &identity, &storage).await;
    chunks.shutdown_small_writes().await.unwrap();
}

async fn verify_delete_failure(
    uploads: &DatasetUploads,
    identity: &DatasetIdentity,
    storage: &write_storage::TestWriteStorage,
) {
    let key = DatasetUploads::location(identity, OperationId::random()).unwrap();
    let before = storage.live_dedicated(ChunkType::DatasetDedicated);
    let deletes = storage.deletes.load(Ordering::Acquire);
    let page = Bytes::from(vec![0x33; 1 << 20]);
    let input = stream::iter((0..6).map(|_| Ok(page.clone()))).chain(stream::once(async {
        storage.fail_one_delete.store(true, Ordering::Release);
        Err(UploadError::Invalid)
    }));
    assert!(uploads
        .put_direct_stream(&key, None, None, None, input, 1, 100)
        .await
        .is_err());
    assert!(matches!(uploads.get(&key).await, Err(UploadError::NotFound)));
    assert!(storage.deletes.load(Ordering::Acquire) >= deletes + 3);
    assert_eq!(storage.live_dedicated(ChunkType::DatasetDedicated), before + 1);
}

fn uploads_with_rotation(
    kv: Arc<crowdb_chunk_kv_client::ChunkKvClient>,
    chunks: &ChunkIoClient,
) -> DatasetUploads {
    let mut large = ChunkPayloadStorage::large_policy(4, 2, 1 << 20);
    let layout = Arc::make_mut(&mut large.client);
    layout.large_mirror_copies = Some(1);
    layout.max_chunk_size = 2 << 20;
    DatasetUploads::new(
        Arc::new(ChunkKvDatasetStore::new(kv)),
        Arc::new(ChunkPayloadStorage::with_policy(chunks.clone(), large, 0.9)),
    )
}
