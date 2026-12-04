// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use std::sync::{atomic::Ordering, Arc};

use bytes::Bytes;
use crowdb_chunkdb::{
    conversion::io::ConversionDiskIo,
    finalize::FinalizeChunkTaskHandler,
    routing::{default_binding_table, BindingCache},
    task::{TaskHandler, TaskOutcome, TaskStore},
};
use crowdb_protocol::{
    chunk_stream::StreamName,
    chunk_task::{ChunkTaskValue, TASK_KIND_FINALIZE_CHUNK},
    chunkdb::rpc::{Chunk, ChunkType, Strip, StripType},
    frame::encode_append_group_views,
};

use super::{
    cluster::{seed_hardware, ChunkdbHarness, DiskdbServer, KvCluster, DATA_GROUP_ID, STORE_ID},
    diskio_stub::TestDiskio,
};

pub struct TestFinalization {
    pub harness: ChunkdbHarness,
    pub io: Arc<ConversionDiskIo>,
    pub chunk: Chunk,
    pub task: ChunkTaskValue,
    diskio: Vec<TestDiskio>,
    _diskdb: DiskdbServer,
    cluster: KvCluster,
}

impl TestFinalization {
    pub async fn start(chunk_type: ChunkType) -> Self {
        Self::start_with_strips(chunk_type, 1).await
    }

    pub async fn start_with_strips(chunk_type: ChunkType, strip_count: u32) -> Self {
        Self::start_configured(chunk_type, strip_count, None).await
    }

    /// One strip, with a lifecycle handler that waits `window` for the writes
    /// of a writer that lost its authority.
    pub async fn start_with_stale_write_window(chunk_type: ChunkType, window: std::time::Duration) -> Self {
        Self::start_configured(chunk_type, 1, Some(window)).await
    }

    async fn start_configured(
        chunk_type: ChunkType,
        strip_count: u32,
        window: Option<std::time::Duration>,
    ) -> Self {
        let cluster = KvCluster::start_pinned().await;
        let hardware = cluster.make_hardware_client();
        seed_hardware(&hardware).await;
        let diskdb = DiskdbServer::start(&cluster).await;
        let service = cluster.make_service_registry_client();
        let mut diskio = Vec::new();
        for index in 0..4 {
            diskio
                .push(TestDiskio::start(&service, 9000 + index, 100 + index, 10 + index, 1000 + index).await);
        }
        let harness = match window {
            Some(window) => {
                ChunkdbHarness::start_with_reuse_delays(&cluster, std::time::Duration::from_secs(30), window)
                    .await
            }
            None => ChunkdbHarness::start(&cluster).await,
        };
        let io = Arc::new(ConversionDiskIo::connect(&service, &hardware).await.unwrap());
        let chunk = harness
            .handler
            .allocate_chunk_owned(
                None,
                1024,
                strip_count,
                StripType::Mirror,
                0,
                0,
                3,
                chunk_type,
                19,
                60_000,
                if matches!(chunk_type, ChunkType::Stream | ChunkType::Wal) {
                    StreamName::generate().chunk_owner_key()
                } else {
                    Vec::new()
                },
                chunk_type.bitmap_unit_bytes(),
            )
            .await
            .unwrap();
        let id = chunk.id.unwrap();
        let bindings = BindingCache::new();
        bindings
            .replace(default_binding_table(STORE_ID, DATA_GROUP_ID))
            .unwrap();
        let tasks = TaskStore::new(cluster.make_crowdb_client(), bindings);
        let mut task = tasks
            .get(&id, TASK_KIND_FINALIZE_CHUNK, &id)
            .await
            .unwrap()
            .unwrap();
        task.eligible_at_ms = 0;
        Self {
            harness,
            io,
            chunk,
            task,
            diskio,
            _diskdb: diskdb,
            cluster,
        }
    }

    /// Replaces the lifecycle handler with a fresh one over the same stores,
    /// which is what a restarted `ChunkDB` has.
    pub async fn restart(&mut self) {
        self.harness = ChunkdbHarness::start(&self.cluster).await;
    }

    /// A task store over the same KV groups as the lifecycle handler.
    pub fn tasks(&self) -> Arc<TaskStore> {
        let bindings = BindingCache::new();
        bindings
            .replace(default_binding_table(STORE_ID, DATA_GROUP_ID))
            .unwrap();
        Arc::new(TaskStore::new(self.cluster.make_crowdb_client(), bindings))
    }

    pub fn reject_drains(&self, reject: bool) {
        for diskio in &self.diskio {
            diskio.control.reject_drains.store(reject, Ordering::Relaxed);
        }
    }

    pub fn io_counts(&self) -> (usize, usize) {
        self.diskio.iter().fold((0, 0), |(drains, reads), diskio| {
            (
                drains + diskio.control.drain_calls.load(Ordering::Relaxed),
                reads + diskio.control.read_calls.load(Ordering::Relaxed),
            )
        })
    }

    pub fn group(&self, offset: u64, payload: &[u8]) -> Vec<u8> {
        encode_append_group_views(
            self.chunk.id.unwrap(),
            offset,
            &Bytes::copy_from_slice(payload),
            1,
        )
        .unwrap()
        .concat()
    }

    pub async fn write(&self, replica: usize, bytes: Vec<u8>) {
        self.write_strip(0, replica, bytes).await;
    }

    /// Writes `bytes` at the start of one replica of the given strip.
    pub async fn write_strip(&self, strip: usize, replica: usize, bytes: Vec<u8>) {
        let strip = &self.chunk.strips[strip];
        let Some(Strip::MirrorStrip(mirror)) = &strip.strip else {
            panic!("expected mirrors")
        };
        self.io
            .write_segment(
                &mirror.segments[replica],
                u64::from(strip.unit_kb) * 1024,
                Bytes::from(bytes),
            )
            .await
            .unwrap();
    }

    pub async fn checkpoint(&mut self, cursor: u64) {
        self.chunk = self
            .harness
            .handler
            .advance_chunk_write(
                &self.chunk.id.unwrap(),
                19,
                self.chunk.modify_ts,
                cursor,
                None,
                60_000,
            )
            .await
            .unwrap();
    }

    pub async fn run(&self) -> TaskOutcome {
        FinalizeChunkTaskHandler::new(Arc::clone(&self.harness.handler), Arc::clone(&self.io))
            .with_repair(Arc::new(crowdb_chunkdb::repair::RepairCoordinator::new(
                Arc::clone(&self.harness.handler),
                self.tasks(),
            )))
            .execute(&self.task)
            .await
    }

    pub async fn current(&self) -> Chunk {
        self.harness
            .handler
            .query_chunk(&self.chunk.id.unwrap())
            .await
            .unwrap()
    }
}
