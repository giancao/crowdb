// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use arc_swap::ArcSwap;
use async_trait::async_trait;
use bytes::Bytes;
use crossbeam_skiplist::SkipMap;
use crowdb_chunk_client::{ChunkAllocator, ChunkIoClient, DiskWriter, Result};
use crowdb_chunk_kv_client::{ChunkKvClient, ChunkKvRpcTransport, ChunkKvRpcTransportConfig};
use crowdb_paxos_kv_client::{ClientConfig, PaxosKvClient};
use crowdb_protocol::chunkdb::rpc::*;
use crowdb_protocol::common::{ChunkId, DiskId};
use crowdb_protocol::diskdb::rpc::Segment;
use crowdb_rpc_ffi::{ProducerBufferAllocator, RpcServer};
use crowdb_sdk_native::runtime::RuntimeClients;
use crowdb_sdk_native::{ClientRuntime, RuntimeLimits};

type TestDiskAddress = (u64, u64, u64);

pub struct TestWriteStorage {
    chunks: SkipMap<(u64, u64), ArcSwap<Chunk>>,
    pub data: SkipMap<TestDiskAddress, Bytes>,
    pub writes: AtomicUsize,
    pub deletes: AtomicUsize,
    pub shutdowns: AtomicUsize,
    pub pause_shutdown: AtomicBool,
    pub shutdown_entered: tokio::sync::Notify,
    pub shutdown_resume: tokio::sync::Notify,
    pub fail_write: AtomicBool,
    pub fail_one_delete: AtomicBool,
    pub block_write: AtomicBool,
    pub write_started: tokio::sync::Notify,
    pub write_allowed: tokio::sync::Notify,
    producer: ProducerBufferAllocator,
    allocations: AtomicUsize,
}

impl TestWriteStorage {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            chunks: SkipMap::new(),
            data: SkipMap::new(),
            writes: AtomicUsize::new(0),
            deletes: AtomicUsize::new(0),
            shutdowns: AtomicUsize::new(0),
            pause_shutdown: AtomicBool::new(false),
            shutdown_entered: tokio::sync::Notify::new(),
            shutdown_resume: tokio::sync::Notify::new(),
            fail_write: AtomicBool::new(false),
            fail_one_delete: AtomicBool::new(false),
            block_write: AtomicBool::new(false),
            write_started: tokio::sync::Notify::new(),
            write_allowed: tokio::sync::Notify::new(),
            producer: ProducerBufferAllocator::new(Arc::new(RpcServer::new(None)), false),
            allocations: AtomicUsize::new(0),
        })
    }

    #[allow(dead_code)] // Shared by several independent SDK test binaries.
    pub fn live_dedicated(&self, kind: ChunkType) -> usize {
        self.chunks
            .iter()
            .filter(|entry| {
                let chunk = entry.value().load();
                chunk.chunk_type == kind as i32 && chunk.state != ChunkState::Deleted as i32
            })
            .count()
    }

    fn chunk(&self, id: ChunkId) -> Chunk {
        self.chunks
            .get(&(id.high, id.low))
            .unwrap()
            .value()
            .load_full()
            .as_ref()
            .clone()
    }

    fn update(&self, id: ChunkId, mutate: impl Fn(&mut Chunk)) -> Chunk {
        let entry = self.chunks.get(&(id.high, id.low)).unwrap();
        entry.value().rcu(|previous| {
            let mut next = previous.as_ref().clone();
            mutate(&mut next);
            next.modify_ts += 1;
            next
        });
        self.chunk(id)
    }

    pub fn runtime(self: &Arc<Self>, metadata: Arc<ChunkKvClient>) -> ClientRuntime {
        self.attach_runtime(metadata, true)
    }

    #[allow(dead_code)] // Used by shutdown ownership tests.
    pub fn runtime_borrowed(self: &Arc<Self>, metadata: Arc<ChunkKvClient>) -> ClientRuntime {
        self.attach_runtime(metadata, false)
    }

    fn attach_runtime(self: &Arc<Self>, metadata: Arc<ChunkKvClient>, owned: bool) -> ClientRuntime {
        let attach = if owned {
            ClientRuntime::adopt_clients
        } else {
            ClientRuntime::from_clients
        };
        attach(
            RuntimeClients {
                control: Arc::new(PaxosKvClient::new(ClientConfig::new(Vec::new()))),
                metadata,
                metadata_transport: Arc::new(
                    ChunkKvRpcTransport::with_config(8, 1, 1, &ChunkKvRpcTransportConfig::default()).unwrap(),
                ),
                chunks: Arc::new(ChunkIoClient::from_parts(
                    self.clone(),
                    self.clone(),
                    ChunkType::S3Shared,
                )),
            },
            RuntimeLimits::default(),
        )
        .unwrap()
    }
}

fn strip(id: ChunkId, index: u32, block: u32, copies: u32, data: u32, parity: u32) -> ChunkStrip {
    let count = if data == 0 { copies } else { data + parity };
    let segments = (0..count)
        .map(|shard| Segment {
            disk_id: Some(DiskId {
                high: id.high ^ u64::from(shard),
                low: id.low,
            }),
            owner_chunk: Some(id),
            unit_offset: u64::from(index),
            unit_count: 1,
            ..Segment::default()
        })
        .collect();
    let (kind, layout) = if data == 0 {
        (StripType::Mirror, Strip::MirrorStrip(MirrorStrip { segments }))
    } else {
        (
            StripType::Ec,
            Strip::EcStrip(EcStrip {
                data_num: data,
                code_num: parity,
                ec_state: 0,
                segments,
            }),
        )
    };
    let capacity = block * data.max(1);
    ChunkStrip {
        unit_kb: block,
        capacity,
        chunk_offset: index * capacity,
        strip_sequence: u16::try_from(index).unwrap(),
        strip_type: kind as i32,
        strip: Some(layout),
        ..ChunkStrip::default()
    }
}

#[async_trait]
impl ChunkAllocator for TestWriteStorage {
    async fn allocate_chunk(&self, request: AllocateChunkRequest) -> Result<AllocateChunkResponse> {
        let id = request.chunk_id.unwrap_or_else(|| ChunkId {
            high: (u64::try_from(request.chunk_type).unwrap() << 56) + 91,
            low: self.allocations.fetch_add(1, Ordering::Relaxed) as u64 + 1,
        });
        let chunk = Chunk {
            id: Some(id),
            modify_ts: 1,
            state: ChunkState::Active as i32,
            capacity: request.write_granularity * request.strip_count * request.data_num.max(1),
            chunk_type: request.chunk_type,
            writer_epoch: request.writer_epoch,
            bitmap_unit_bytes: request.bitmap_unit_bytes,
            strips: (0..request.strip_count)
                .map(|index| {
                    strip(
                        id,
                        index,
                        request.write_granularity,
                        request.copy_count,
                        request.data_num,
                        request.code_num,
                    )
                })
                .collect(),
            ..Chunk::default()
        };
        self.chunks
            .insert((id.high, id.low), ArcSwap::from_pointee(chunk.clone()));
        Ok(AllocateChunkResponse {
            writer_lease_remaining_ms: request.writer_lease_ms,
            chunk: Some(chunk),
        })
    }
    async fn append_chunk(&self, request: AppendChunkRequest) -> Result<AppendChunkResponse> {
        let id = request.chunk_id.unwrap();
        let previous = self.chunk(id);
        if previous.modify_ts != request.modify_ts {
            return Ok(AppendChunkResponse {
                modify_ts: previous.modify_ts,
                chunk: Some(previous),
                strips: vec![],
            });
        }
        let start = u32::try_from(previous.strips.len()).unwrap();
        let size = previous.strips.first().map_or(1024, |strip| strip.unit_kb) * request.strip_size;
        let strips: Vec<_> = (0..request.strip_count)
            .map(|index| {
                strip(
                    id,
                    start + index,
                    size,
                    request.copy_count,
                    request.data_num,
                    request.code_num,
                )
            })
            .collect();
        let chunk = self.update(id, |chunk| {
            chunk.capacity += size * request.strip_count * request.data_num.max(1);
            chunk.strips.extend(strips.clone());
        });
        Ok(AppendChunkResponse {
            modify_ts: chunk.modify_ts,
            chunk: None,
            strips,
        })
    }
    async fn seal_chunk(&self, request: SealChunkRequest) -> Result<SealChunkResponse> {
        let chunk = self.update(request.chunk_id.unwrap(), |chunk| {
            chunk.state = ChunkState::Sealed as i32;
            chunk.sealed_length = u32::try_from(request.seal_bytes.div_ceil(1024)).unwrap();
            chunk.acknowledged_cursor = request.seal_bytes;
        });
        Ok(SealChunkResponse { chunk: Some(chunk) })
    }

    async fn advance_chunk_write(
        &self,
        request: AdvanceChunkWriteRequest,
    ) -> Result<AdvanceChunkWriteResponse> {
        let id = request.chunk_id.unwrap();
        let previous = self.chunk(id);
        assert_eq!(previous.writer_epoch, request.writer_epoch);
        assert_eq!(previous.modify_ts, request.expected_modify_ts);
        let chunk = self.update(id, |chunk| {
            chunk.acknowledged_cursor = request.acknowledged_cursor;
        });
        Ok(AdvanceChunkWriteResponse {
            writer_lease_remaining_ms: request.writer_lease_ms,
            chunk: Some(chunk),
        })
    }
    async fn delete_chunk(&self, request: DeleteChunkRequest) -> Result<DeleteChunkResponse> {
        self.deletes.fetch_add(1, Ordering::AcqRel);
        if self.fail_one_delete.swap(false, Ordering::AcqRel) {
            return Err(crowdb_chunk_client::IoError::WriteFailed(
                "injected delete failure".into(),
            ));
        }
        let chunk = self.update(request.chunk_id.unwrap(), |chunk| {
            chunk.state = ChunkState::Deleted as i32;
        });
        Ok(DeleteChunkResponse { chunk: Some(chunk) })
    }
    async fn ad_hoc_ec_recovery(&self, request: AdHocEcRecoveryRequest) -> Result<AdHocEcRecoveryResponse> {
        let id = request.chunk_id.unwrap();
        let failed = request.failed_segment.unwrap();
        assert_eq!(failed.owner_chunk, Some(id));
        if self.chunk(id).modify_ts != request.expected_modify_ts {
            return Ok(AdHocEcRecoveryResponse {
                disposition: AdHocEcRecoveryDisposition::Stale,
                data: vec![],
            });
        }
        self.update(id, |chunk| {
            let strip = chunk
                .strips
                .iter_mut()
                .find(|s| s.strip_sequence == request.strip_sequence)
                .unwrap();
            if !strip.unavailable_segments.contains(&failed) {
                strip.unavailable_segments.push(failed);
            }
        });
        Ok(AdHocEcRecoveryResponse {
            disposition: AdHocEcRecoveryDisposition::Marked,
            data: vec![],
        })
    }
    async fn query_chunk(&self, request: QueryChunkRequest) -> Result<QueryChunkResponse> {
        Ok(QueryChunkResponse {
            chunk: Some(self.chunk(request.chunk_id.unwrap())),
            layout_validity_ms: 60_000,
        })
    }
}

#[async_trait]
impl DiskWriter for TestWriteStorage {
    fn shutdown(&self) {
        self.shutdowns.fetch_add(1, Ordering::AcqRel);
        self.shutdown_entered.notify_one();
        if self.pause_shutdown.load(Ordering::Acquire) {
            futures::executor::block_on(self.shutdown_resume.notified());
        }
    }
    fn producer_allocator(&self) -> Option<ProducerBufferAllocator> {
        Some(self.producer.clone())
    }

    async fn write(&self, segment: &Segment, unit_bytes: u64, data: Bytes) -> Result<()> {
        self.write_views_at_byte_offset(segment, unit_bytes, 0, vec![data])
            .await
    }
    async fn write_views(&self, segment: &Segment, unit_bytes: u64, data: Vec<Bytes>) -> Result<()> {
        self.write_views_at_byte_offset(segment, unit_bytes, 0, data)
            .await
    }
    async fn write_at_byte_offset(
        &self,
        segment: &Segment,
        unit_bytes: u64,
        offset: u64,
        data: Bytes,
    ) -> Result<()> {
        self.write_views_at_byte_offset(segment, unit_bytes, offset, vec![data])
            .await
    }
    async fn write_views_at_byte_offset(
        &self,
        segment: &Segment,
        unit_bytes: u64,
        offset: u64,
        data: Vec<Bytes>,
    ) -> Result<()> {
        self.writes.fetch_add(1, Ordering::AcqRel);
        self.write_started.notify_one();
        if self.block_write.load(Ordering::Acquire) {
            self.write_allowed.notified().await;
        }
        if self.fail_write.load(Ordering::Acquire) {
            return Err(crowdb_chunk_client::IoError::WriteFailed(
                "injected disk failure".into(),
            ));
        }
        let disk = segment.disk_id.unwrap();
        let mut offset = segment.unit_offset * unit_bytes + offset;
        for view in data {
            let count = view.len() as u64;
            self.data.insert((disk.high, disk.low, offset), view);
            offset += count;
        }
        Ok(())
    }
    async fn read(&self, segment: &Segment, unit_bytes: u64, offset: u64, length: u32) -> Result<Bytes> {
        let disk = segment.disk_id.unwrap();
        let start = segment.unit_offset * unit_bytes + offset;
        let end = start + u64::from(length);
        let mut output = vec![0; length as usize];
        for entry in &self.data {
            let (high, low, offset) = *entry.key();
            if (high, low) != (disk.high, disk.low) {
                continue;
            }
            let from = start.max(offset);
            let to = end.min(offset + entry.value().len() as u64);
            if from < to {
                output[usize::try_from(from - start).unwrap()..usize::try_from(to - start).unwrap()]
                    .copy_from_slice(
                        &entry.value()
                            [usize::try_from(from - offset).unwrap()..usize::try_from(to - offset).unwrap()],
                    );
            }
        }
        Ok(Bytes::from(output))
    }
}
