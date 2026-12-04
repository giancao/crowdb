// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use crowdb_access_dataset::{
    CasOutcome, ChunkKvDatasetStore, ChunkPayloadStorage, DatasetIdentity, DatasetStore, DatasetUploads,
    NamespacePath, OperationId, StoreError, StoredValue, UploadError, UploadState,
};
use crowdb_chunk_client::{ChunkAllocator, ChunkIoClient, ChunkIoClientConfig, IoError, SmallWritePolicy};
use crowdb_chunk_kv_client::{
    ChunkKvClient, ChunkKvRpcTransport, ClientConfig, Group0ChunkKvRangeCatalogSource,
};
use crowdb_protocol::chunkdb::rpc::{
    AllocateChunkRequest, AllocateChunkResponse, AppendChunkRequest, AppendChunkResponse, ChunkType,
    DeleteChunkRequest, DeleteChunkResponse, QueryChunkRequest, QueryChunkResponse, SealChunkRequest,
    SealChunkResponse,
};
use futures::{stream, StreamExt};

use crate::common::upload_http::{expect_live, live};

struct DeleteFailure {
    inner: Arc<dyn ChunkAllocator>,
    fail_next: AtomicBool,
}

#[async_trait]
impl ChunkAllocator for DeleteFailure {
    async fn allocate_chunk(
        &self,
        request: AllocateChunkRequest,
    ) -> crowdb_chunk_client::Result<AllocateChunkResponse> {
        self.inner.allocate_chunk(request).await
    }

    async fn append_chunk(
        &self,
        request: AppendChunkRequest,
    ) -> crowdb_chunk_client::Result<AppendChunkResponse> {
        self.inner.append_chunk(request).await
    }

    async fn seal_chunk(&self, request: SealChunkRequest) -> crowdb_chunk_client::Result<SealChunkResponse> {
        self.inner.seal_chunk(request).await
    }

    async fn query_chunk(
        &self,
        request: QueryChunkRequest,
    ) -> crowdb_chunk_client::Result<QueryChunkResponse> {
        self.inner.query_chunk(request).await
    }

    async fn delete_chunk(
        &self,
        request: DeleteChunkRequest,
    ) -> crowdb_chunk_client::Result<DeleteChunkResponse> {
        if self.fail_next.swap(false, Ordering::AcqRel) {
            return Err(IoError::Internal("injected failed deletion".into()));
        }
        self.inner.delete_chunk(request).await
    }
}

struct LostCompletion {
    inner: Arc<ChunkKvDatasetStore>,
    key: Vec<u8>,
    hide_readback: bool,
    applied: AtomicBool,
}

#[async_trait]
impl DatasetStore for LostCompletion {
    async fn get(&self, key: &[u8]) -> Result<Option<StoredValue>, StoreError> {
        if self.hide_readback && key == self.key && self.applied.load(Ordering::Acquire) {
            return Err(StoreError::Failure("injected unavailable authority".into()));
        }
        self.inner.get(key).await
    }

    async fn compare_exchange(
        &self,
        key: &[u8],
        expected: Option<&[u8]>,
        value: &[u8],
    ) -> Result<CasOutcome, StoreError> {
        let outcome = self.inner.compare_exchange(key, expected, value).await?;
        if key == self.key && expected.is_some() && matches!(outcome, CasOutcome::Applied(_)) {
            self.applied.store(true, Ordering::Release);
            return Err(StoreError::Failure("injected lost completion reply".into()));
        }
        Ok(outcome)
    }
}

async fn clients() -> (
    Arc<ChunkKvDatasetStore>,
    Arc<ChunkPayloadStorage>,
    Arc<DeleteFailure>,
) {
    let addresses = crate::common::management::addresses(13);
    let seeds: Vec<_> = addresses[..3]
        .iter()
        .map(|ip| crate::common::management::origin(ip))
        .collect();
    let config = ClientConfig::default();
    let source = Arc::new(Group0ChunkKvRangeCatalogSource::from_shared(Arc::new(
        crowdb_paxos_kv_client::PaxosKvClient::new(crowdb_paxos_kv_client::ClientConfig::new(seeds.clone())),
    )));
    let transport = Arc::new(ChunkKvRpcTransport::new(config.max_owner_connections, 1, 2));
    let client = Arc::new(ChunkKvClient::new(config, source, transport).unwrap());
    client.refresh_catalog().await.unwrap();
    let small = SmallWritePolicy::new(ChunkType::DatasetShared);
    let connection = ChunkIoClient::connect(ChunkIoClientConfig {
        management_seeds: seeds,
        diskio_connections_per_endpoint: 1,
        diskio_rpc_workers: 1,
        small_write: small.clone(),
    })
    .await
    .unwrap();
    let (inner, disks) = connection.storage_parts();
    let allocator = Arc::new(DeleteFailure {
        inner,
        fail_next: AtomicBool::new(false),
    });
    let chunks = ChunkIoClient::from_parts_with_small_policy(allocator.clone(), disks, small).unwrap();
    let mut policy = ChunkPayloadStorage::large_policy(4, 2, 1 << 20);
    Arc::make_mut(&mut policy.client).max_chunk_size = 8 << 20;
    (
        Arc::new(ChunkKvDatasetStore::new(client)),
        Arc::new(ChunkPayloadStorage::with_policy(chunks, policy, 0.9)),
        allocator,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires file-backed ChunkDB, DiskIO, Chunk-KV and Dataset HTTP"]
async fn lost_receipt_and_failed_delete_preserve_only_reachable_or_unreclaimed_chunks() {
    let (store, payloads, allocator) = clients().await;
    let uploads = DatasetUploads::new(store.clone(), payloads.clone());
    let identity = DatasetIdentity::new(NamespacePath::root(), "faults").unwrap();
    let root = format!(
        "{}/api/dataset/v2/namespaces/dataset-ns/datasets/faults",
        super::endpoint()
    );
    let http = reqwest::Client::new();
    assert_eq!(
        http.put(&root)
            .bearer_auth("token")
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let kind = ChunkType::DatasetDedicated;
    let page = Bytes::from(vec![0x7b; 1 << 20]);
    for hidden in [false, true] {
        let id = OperationId::random();
        let key = DatasetUploads::location(&identity, id).unwrap();
        let fault = Arc::new(LostCompletion {
            inner: store.clone(),
            key: key.clone(),
            hide_readback: hidden,
            applied: AtomicBool::new(false),
        });
        let attempt = DatasetUploads::new(fault.clone(), payloads.clone());
        let input = || stream::iter((0..20).map(|_| Ok(page.clone())));
        let result = attempt
            .put_direct_stream(&key, None, None, None, input(), 1, u64::MAX)
            .await;
        assert!(fault.applied.load(Ordering::Acquire));
        assert_eq!(result.is_err(), hidden);
        let before = live(kind).await;
        let winner = uploads
            .put_direct_stream(&key, None, None, None, input(), 2, u64::MAX)
            .await
            .unwrap();
        assert_eq!(winner.state, UploadState::Complete);
        assert!(winner.parts[0].locations.len() >= 3);
        expect_live(kind, &before).await;
        let mut reader = uploads.read_part_stream(&key, 0).await.unwrap();
        let mut total = 0;
        while let Some(bytes) = reader.next().await.unwrap() {
            assert!(bytes.iter().all(|b| *b == 0x7b));
            total += bytes.len();
        }
        assert_eq!(total, 20 << 20);
        assert_eq!(
            http.get(format!("{root}/uploads/{id}"))
                .bearer_auth("token")
                .send()
                .await
                .unwrap()
                .status(),
            200
        );
    }

    let before = live(kind).await;
    let id = OperationId::random();
    let key = DatasetUploads::location(&identity, id).unwrap();
    let input = stream::iter((0..20).map(|_| Ok(page.clone()))).chain(stream::once(async {
        allocator.fail_next.store(true, Ordering::Release);
        Err(UploadError::Invalid)
    }));
    assert!(uploads
        .put_direct_stream(&key, None, None, None, input, 1, u64::MAX)
        .await
        .is_err());
    assert!(!allocator.fail_next.load(Ordering::Acquire));
    let after = live(kind).await;
    assert!(before.is_subset(&after));
    assert_eq!(after.difference(&before).count(), 1);
    assert_eq!(
        http.get(format!("{root}/uploads/{id}"))
            .bearer_auth("token")
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
}
