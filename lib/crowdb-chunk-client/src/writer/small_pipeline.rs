// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Single-owner shared chunk worker and whole-object batch commit barrier.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::{Bytes, BytesMut};
use crowdb_common::ec::{EcScheme, IncrementalParity};
use crowdb_protocol::chunkdb::rpc::{
    AdvanceChunkWriteRequest, AllocateChunkRequest, AppendChunkRequest, Chunk, ChunkState,
    DeleteChunkRequest, Location, MutateStripReservationRequest, QueryChunkRequest, ReserveStripGroupRequest,
    SealChunkRequest, Strip, StripReservationAction, StripType,
};
use crowdb_protocol::common::ChunkId;
use crowdb_protocol::diskdb::rpc::Segment;
use crowdb_protocol::generate_chunk_id;
use tokio::sync::{mpsc, Notify, OwnedSemaphorePermit};

use crate::chunk::mirror_flow::MirrorStripFlow;
use crate::config::SmallWritePolicy;
use crate::metrics::SmallWriteMetrics;
use crate::{ChunkAllocator, DiskWriter, IoError, Result};

use super::small_pool::{PendingObject, PipelineRoute, SmallPoolRuntime};

static NEXT_WRITER_EPOCH: AtomicU64 = AtomicU64::new(1);

pub(crate) struct ManagedPipeline {
    pub route: Arc<PipelineRoute>,
    pub retire: Arc<AtomicBool>,
    pub wake: Arc<Notify>,
    pub join: tokio::task::JoinHandle<Result<()>>,
}

pub(crate) async fn spawn(runtime: Arc<SmallPoolRuntime>, _id: u64) -> Result<ManagedPipeline> {
    let (sender, receiver) = mpsc::channel(runtime.policy.queue_capacity);
    let route = Arc::new(PipelineRoute::new(
        sender,
        runtime.now_ms(),
        Arc::clone(&runtime.conversion_active),
        runtime.policy.route_buffer_capacity(),
    ));
    let owned = OwnedChunk::allocate(&runtime, runtime.initial_unit, true).await?;
    let retire = Arc::new(AtomicBool::new(false));
    let wake = Arc::new(Notify::new());
    let worker = PipelineWorker {
        runtime: Arc::clone(&runtime),
        route: Arc::clone(&route),
        receiver,
        retire: Arc::clone(&retire),
        wake: Arc::clone(&wake),
        active: ChunkLane::new(owned),
        other: None,
        carry: None,
    };
    let join = tokio::spawn(worker.run());
    Ok(ManagedPipeline {
        route,
        retire,
        wake,
        join,
    })
}

impl ManagedPipeline {
    pub fn begin_retire(&self) {
        self.retire.store(true, Ordering::Release);
        self.wake.notify_one();
    }
}

mod batch;
mod liveness;
mod worker;

struct PipelineWorker {
    runtime: Arc<SmallPoolRuntime>,
    route: Arc<PipelineRoute>,
    receiver: mpsc::Receiver<PendingObject>,
    retire: Arc<AtomicBool>,
    wake: Arc<Notify>,
    active: ChunkLane,
    other: Option<ChunkLane>,
    carry: Option<PendingObject>,
}

struct ChunkLane {
    chunk: OwnedChunk,
    replacement: Option<tokio::task::JoinHandle<Result<OwnedChunk>>>,
    ready_replacement: Option<OwnedChunk>,
}

impl ChunkLane {
    fn new(chunk: OwnedChunk) -> Self {
        Self {
            chunk,
            replacement: None,
            ready_replacement: None,
        }
    }
}

fn fail_one(object: PendingObject, message: &str, metrics: &SmallWriteMetrics) {
    metrics.failed.fetch_add(1, Ordering::Relaxed);
    let _ = object
        .completion
        .send(Err(IoError::WriteFailed(message.to_string())));
}

async fn advance_chunk_with_grant(
    allocator: Arc<dyn ChunkAllocator>,
    chunk_id: ChunkId,
    writer_epoch: u64,
    mut modify_ts: u64,
    cursor: u64,
    writer_lease_ms: u64,
) -> Result<(Chunk, u64)> {
    for attempt in 0..8 {
        let response = allocator
            .advance_chunk_write(AdvanceChunkWriteRequest {
                chunk_id: Some(chunk_id),
                writer_epoch,
                expected_modify_ts: modify_ts,
                acknowledged_cursor: cursor,
                closed_strip_sequence: None,
                writer_lease_ms,
            })
            .await;
        match response {
            Ok(response) => {
                return response
                    .chunk
                    .map(|chunk| (chunk, response.writer_lease_remaining_ms))
                    .ok_or_else(|| IoError::AllocationFailed("cursor advance returned no chunk".into()));
            }
            Err(conflict @ IoError::MetadataConflict(_)) if attempt < 7 => {
                let response = allocator
                    .query_chunk(QueryChunkRequest {
                        chunk_id: Some(chunk_id),
                    })
                    .await?;
                let refreshed = response.chunk.ok_or_else(|| {
                    IoError::MetadataConflict("shared chunk disappeared during advance".into())
                })?;
                if refreshed.state != ChunkState::Active as i32 || refreshed.writer_epoch != writer_epoch {
                    return Err(IoError::MetadataConflict(
                        "shared chunk ownership changed during advance".into(),
                    ));
                }
                if refreshed.modify_ts == modify_ts {
                    return Err(conflict);
                }
                modify_ts = refreshed.modify_ts;
            }
            Err(error) => return Err(error),
        }
    }
    Err(IoError::MetadataConflict(
        "shared chunk metadata kept changing during advance".into(),
    ))
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn publish_reserved_conversion(
    allocator: Arc<dyn ChunkAllocator>,
    disk_writer: Arc<dyn DiskWriter>,
    chunk: Chunk,
    group: PendingEcGroup,
    writer_epoch: u64,
    lease_generation: u64,
    writer_lease_ms: u64,
    cursor: u64,
    metrics: Arc<SmallWriteMetrics>,
    repair_attempts: usize,
    deadline: tokio::time::Instant,
) -> Result<Chunk> {
    let group_id = group
        .reservation_group_id
        .ok_or_else(|| IoError::MetadataConflict("conversion reservation id is missing".into()))?;
    let first_sequence = group
        .old_strips
        .first()
        .map(|strip| strip.strip_sequence)
        .ok_or_else(|| IoError::Internal("conversion group is empty".into()))?;
    let closed_sequence = group.old_strips.last().map(|strip| strip.strip_sequence);
    let parity = group
        .parity
        .finish()
        .map_err(|error| IoError::EcEncodeFailed(error.to_string()))?;
    if group.parity_segments.len() != parity.len() {
        return Err(IoError::AllocationFailed(format!(
            "conversion reserved {} parity segments for {} shards",
            group.parity_segments.len(),
            parity.len()
        )));
    }
    let unit_bytes = u64::from(group.old_strips[0].unit_kb) * 1024;
    let chunk_id = chunk
        .id
        .ok_or_else(|| IoError::MetadataConflict("conversion chunk id is missing".into()))?;
    let mut request = MutateStripReservationRequest {
        chunk_id: Some(chunk_id),
        expected_modify_ts: chunk.modify_ts,
        group_id: Some(group_id),
        writer_epoch,
        lease_generation,
        strip_sequence: first_sequence,
        action: StripReservationAction::Publish as i32,
        acknowledged_cursor: cursor,
        closed_strip_sequence: closed_sequence,
        lease_ms: writer_lease_ms,
        failed_parity: None,
    };
    let parity_bytes = parity.iter().map(|shard| shard.len() as u64).sum();
    let mut submissions = tokio::task::JoinSet::new();
    for (index, (segment, shard)) in group.parity_segments.iter().copied().zip(parity).enumerate() {
        let writer = Arc::clone(&disk_writer);
        submissions.spawn(async move {
            let shard = Bytes::from(shard);
            let outcome = write_parity_shard(&*writer, &segment, unit_bytes, &shard, deadline).await;
            (index, segment, shard, outcome)
        });
    }
    while let Some(result) = submissions.join_next().await {
        let (index, mut segment, shard, mut outcome) =
            result.map_err(|error| IoError::WriteFailed(error.to_string()))?;
        for _ in 0..repair_attempts {
            let Err(error) = &outcome else { break };
            if tokio::time::Instant::now() >= deadline {
                return Err(IoError::WriterLeaseExpired);
            }
            tracing::warn!(?chunk_id, ?segment, %error, "replacing failed parity block");
            let replace = MutateStripReservationRequest {
                action: StripReservationAction::ReplaceParity as i32,
                failed_parity: Some(segment),
                ..request.clone()
            };
            let reply = tokio::time::timeout_at(deadline, allocator.mutate_strip_reservation(replace))
                .await
                .map_err(|_| IoError::WriterLeaseExpired)??;
            let replacement = reply
                .group
                .filter(|current| current.group_id == Some(group_id))
                .and_then(|current| current.parity_segments.get(index).copied())
                .filter(|new| *new != segment && new.owner_chunk == Some(chunk_id))
                .ok_or_else(|| IoError::MetadataConflict("missing replacement parity block".into()))?;
            request.expected_modify_ts = reply
                .chunk
                .filter(|current| current.id == Some(chunk_id) && current.writer_epoch == writer_epoch)
                .ok_or_else(|| IoError::MetadataConflict("changed conversion owner".into()))?
                .modify_ts;
            segment = replacement;
            outcome = write_parity_shard(&*disk_writer, &segment, unit_bytes, &shard, deadline).await;
        }
        outcome?;
    }
    if tokio::time::Instant::now() >= deadline {
        return Err(IoError::WriterLeaseExpired);
    }
    metrics
        .foreground_parity_bytes
        .fetch_add(parity_bytes, Ordering::Relaxed);
    let response = allocator.mutate_strip_reservation(request).await;
    match response {
        Ok(response) => response
            .chunk
            .ok_or_else(|| IoError::MetadataConflict("conversion publication returned no chunk".into())),
        Err(publish_error) => {
            // A lost publication reply can leave the EC layout installed. The
            // visible mirrors remain authoritative if the replacement failed.
            tracing::warn!(?chunk_id, %publish_error, "checking foreground conversion outcome");
            let current = allocator
                .query_chunk(QueryChunkRequest {
                    chunk_id: Some(chunk_id),
                })
                .await?
                .chunk
                .ok_or_else(|| IoError::MetadataConflict("conversion chunk disappeared".into()))?;
            if current.writer_epoch != writer_epoch || current.state != ChunkState::Active as i32 {
                return Err(IoError::WriterLeaseExpired);
            }
            if current.last_strip_replacement == Some(group_id) {
                Ok(current)
            } else {
                Err(publish_error)
            }
        }
    }
}

async fn write_parity_shard(
    writer: &dyn DiskWriter,
    segment: &Segment,
    unit_bytes: u64,
    shard: &Bytes,
    deadline: tokio::time::Instant,
) -> Result<()> {
    tokio::time::timeout_at(deadline, async {
        for start in (0..shard.len()).step_by(64 * 1024) {
            let end = (start + 64 * 1024).min(shard.len());
            writer
                .write_priority_until(
                    segment,
                    unit_bytes,
                    start as u64,
                    shard.slice(start..end),
                    deadline.into_std(),
                )
                .await?;
        }
        writer.fsync_priority(segment).await
    })
    .await
    .map_err(|_| IoError::WriterLeaseExpired)?
}

async fn append_mirror_strips(
    allocator: &dyn ChunkAllocator,
    mut chunk: Chunk,
    strip_count: u32,
    copy_count: u32,
) -> Result<Chunk> {
    let chunk_id = chunk
        .id
        .ok_or_else(|| IoError::AllocationFailed("shared chunk missing id".into()))?;
    let original_capacity = chunk.capacity;
    let unit_count = chunk.strips.last().map_or(1, |last| {
        let width = match &last.strip {
            Some(Strip::EcStrip(ec)) => ec.data_num,
            _ => 1,
        };
        last.capacity
            .checked_div(width)
            .and_then(|bytes| bytes.checked_div(last.unit_kb))
            .unwrap_or(0)
            .max(1)
    });
    for _ in 0..8 {
        let response = allocator
            .append_chunk(AppendChunkRequest {
                chunk_id: Some(chunk_id),
                modify_ts: chunk.modify_ts,
                strip_size: unit_count,
                strip_count,
                strip_type: StripType::Mirror as i32,
                data_num: 0,
                code_num: 0,
                copy_count,
            })
            .await?;
        if let Some(refreshed) = response.chunk {
            if refreshed.id != Some(chunk_id)
                || refreshed.writer_epoch != chunk.writer_epoch
                || refreshed.state != ChunkState::Active as i32
            {
                return Err(IoError::AllocationFailed(
                    "append_chunk refresh returned a different shared chunk".into(),
                ));
            }
            if refreshed.capacity > original_capacity {
                return Ok(refreshed);
            }
            chunk = refreshed;
            continue;
        }
        if response.strips.is_empty() {
            return Err(IoError::AllocationFailed(
                "append_chunk response missing prefetched mirror strips".into(),
            ));
        }
        chunk.modify_ts = response.modify_ts;
        for strip in &response.strips {
            if strip.chunk_offset != chunk.capacity
                || strip.capacity == 0
                || !matches!(&strip.strip, Some(Strip::MirrorStrip(_)))
            {
                return Err(IoError::MetadataConflict(
                    "appended mirror layout is not contiguous".into(),
                ));
            }
            chunk.capacity = chunk
                .capacity
                .checked_add(strip.capacity)
                .ok_or_else(|| IoError::MetadataConflict("chunk capacity overflow".into()))?;
            chunk.next_strip_sequence = chunk
                .next_strip_sequence
                .max(strip.strip_sequence.saturating_add(1));
        }
        chunk.strips.extend(response.strips);
        return Ok(chunk);
    }
    Err(IoError::MetadataConflict(
        "shared chunk metadata kept changing during strip prefetch".into(),
    ))
}

struct OwnedChunk {
    allocator: Arc<dyn ChunkAllocator>,
    disk_writer: Arc<dyn DiskWriter>,
    policy: Arc<SmallWritePolicy>,
    chunk: Chunk,
    cursor: u64,
    writer_epoch: u64,
    lease_lost: bool,
    lease: liveness::WriterLease,
    mirror_flow: MirrorStripFlow,
    shadow: Option<BytesMut>,
    retained_views: Vec<crowdb_diskio_client::DiskWriteView>,
    metrics: Arc<SmallWriteMetrics>,
    budget: Arc<tokio::sync::Semaphore>,
    conversion_active: Arc<AtomicBool>,
    conversion_group: Option<PendingEcGroup>,
    pending_conversion_update: Option<tokio::task::JoinHandle<Result<PendingEcGroup>>>,
    seal_after_batch: bool,
    pending_conversion: Option<tokio::task::JoinHandle<Result<Chunk>>>,
    reservation_group_id: Option<ChunkId>,
    reservation_generation: u64,
    reservation_first_sequence: Option<u16>,
    reservation_parity_segments: Vec<Segment>,
    owns_conversion_gate: bool,
}

struct PendingEcGroup {
    old_strips: Vec<crowdb_protocol::chunkdb::rpc::ChunkStrip>,
    parity: IncrementalParity,
    reservation_group_id: Option<ChunkId>,
    parity_segments: Vec<Segment>,
    _budget: OwnedSemaphorePermit,
}

impl Drop for OwnedChunk {
    fn drop(&mut self) {
        if self.owns_conversion_gate {
            self.conversion_active.store(false, Ordering::Release);
        }
    }
}

impl OwnedChunk {
    async fn allocate(
        runtime: &SmallPoolRuntime,
        bitmap_unit_bytes: u32,
        prepare_layout: bool,
    ) -> Result<Self> {
        let writer_epoch = next_writer_epoch();
        let lease_ms = u64::try_from(runtime.policy.writer_lease.as_millis()).unwrap_or(u64::MAX);
        let initial_strip_count = u32::from(!runtime.policy.conversion_enabled);
        let sent = tokio::time::Instant::now();
        let response = runtime
            .allocator
            .allocate_chunk(AllocateChunkRequest {
                chunk_id: None,
                write_granularity: 1024,
                strip_count: initial_strip_count,
                strip_type: StripType::Mirror as i32,
                data_num: 0,
                code_num: 0,
                copy_count: runtime.policy.mirror_copies,
                chunk_type: runtime.policy.chunk_type as i32,
                writer_epoch,
                writer_lease_ms: lease_ms,
                owner_key: Vec::new(),
                bitmap_unit_bytes,
            })
            .await?;
        let chunk = response
            .chunk
            .ok_or_else(|| IoError::AllocationFailed("shared chunk allocation returned no chunk".into()))?;
        if chunk.bitmap_unit_bytes != bitmap_unit_bytes {
            return Err(IoError::AllocationFailed(
                "shared allocation returned a different bitmap unit".into(),
            ));
        }
        let lease =
            liveness::WriterLease::from_reply(sent, response.writer_lease_remaining_ms.min(lease_ms))?;
        let mirror_flow = MirrorStripFlow::new(
            Arc::clone(&runtime.allocator),
            Arc::clone(&runtime.disk_writer),
            writer_epoch,
            runtime.policy.repair_attempts_per_replica,
            true,
        )?
        .with_small_write_metrics(Arc::clone(&runtime.failed_disks), Arc::clone(&runtime.metrics));
        let mut owned = Self {
            allocator: Arc::clone(&runtime.allocator),
            disk_writer: Arc::clone(&runtime.disk_writer),
            policy: Arc::clone(&runtime.policy),
            chunk,
            cursor: 0,
            writer_epoch,
            lease_lost: false,
            lease,
            mirror_flow,
            shadow: None,
            retained_views: Vec::new(),
            metrics: Arc::clone(&runtime.metrics),
            budget: Arc::clone(&runtime.conversion_budget),
            conversion_active: Arc::clone(&runtime.conversion_active),
            conversion_group: None,
            pending_conversion_update: None,
            pending_conversion: None,
            seal_after_batch: false,
            reservation_group_id: None,
            reservation_generation: 1,
            reservation_first_sequence: None,
            reservation_parity_segments: Vec::new(),
            owns_conversion_gate: false,
        };
        if prepare_layout {
            owned.ensure_strip().await?;
        }
        Ok(owned)
    }

    /// Bitmap unit of the owned chunk; zero when the chunk has no bitmap.
    fn unit_bytes(&self) -> u32 {
        self.chunk.bitmap_unit_bytes
    }

    /// Effective logical byte limit for this chunk, respecting the per-granularity
    /// shared bitmap unit ceiling.
    fn effective_chunk_capacity(&self) -> u64 {
        let limit = self.policy.chunk_capacity;
        if self.policy.chunk_type.is_shared_object() && self.chunk.bitmap_unit_bytes != 0 {
            limit.min(crowdb_protocol::chunk_bitmap::max_shared_chunk_bytes(
                self.chunk.bitmap_unit_bytes,
            ))
        } else {
            limit
        }
    }

    fn remaining_in_chunk(&self) -> u64 {
        self.effective_chunk_capacity().saturating_sub(self.cursor)
    }

    fn current_strip(&self) -> Result<&crowdb_protocol::chunkdb::rpc::ChunkStrip> {
        self.chunk
            .strips
            .iter()
            .find(|strip| {
                let start = u64::from(strip.chunk_offset) * 1024;
                let end = start + u64::from(strip.capacity) * 1024;
                start <= self.cursor && self.cursor < end
            })
            .ok_or_else(|| {
                IoError::AllocationFailed(format!(
                    "shared chunk has no strip at cursor {} ({} strips, capacity {} KiB)",
                    self.cursor,
                    self.chunk.strips.len(),
                    self.chunk.capacity
                ))
            })
    }

    fn remaining_in_strip(&self) -> u64 {
        self.current_strip().map_or(0, |strip| {
            let end = u64::from(strip.chunk_offset.saturating_add(strip.capacity)) * 1024;
            end.saturating_sub(self.cursor)
        })
    }

    async fn ensure_strip(&mut self) -> Result<()> {
        if self.current_strip().is_ok() {
            return Ok(());
        }
        self.flush_pending_conversion().await?;
        if self.current_strip().is_ok() {
            return Ok(());
        }
        if self.lease.expired() {
            return Err(IoError::WriterLeaseExpired);
        }
        let last = self.chunk.strips.last();
        let strip_kb = u64::from(last.map_or(1024, |strip| match strip.strip.as_ref() {
            Some(Strip::EcStrip(ec)) => strip.capacity.checked_div(ec.data_num).unwrap_or(0),
            Some(Strip::MirrorStrip(_)) | None => strip.capacity,
        }));
        if strip_kb == 0 {
            return Err(IoError::AllocationFailed(
                "shared strip has zero shard capacity".into(),
            ));
        }
        let remaining_kb = self
            .effective_chunk_capacity()
            .saturating_sub(u64::from(self.chunk.capacity) * 1024)
            / 1024;
        let ordinary_count = self
            .policy
            .small_strip_prefetch_count
            .min(u32::try_from(remaining_kb / strip_kb).unwrap_or(u32::MAX));
        let conversion_width = u32::try_from(self.policy.conversion_data_num).unwrap_or(u32::MAX);
        let conversion_fits =
            !self.seal_after_batch && u64::from(conversion_width).saturating_mul(strip_kb) <= remaining_kb;
        let acquired_conversion_gate = self.policy.conversion_enabled
            && conversion_fits
            && !self.owns_conversion_gate
            && self
                .conversion_active
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok();
        self.owns_conversion_gate |= acquired_conversion_gate;
        let conversion_group = self.policy.conversion_enabled && conversion_fits && self.owns_conversion_gate;
        let strip_count = if conversion_group {
            conversion_width
        } else {
            ordinary_count
        };
        if strip_count == 0 {
            return Err(IoError::AllocationFailed(
                "chunk cannot fit another mirror strip".into(),
            ));
        }
        if !conversion_group {
            self.chunk = append_mirror_strips(
                &*self.allocator,
                self.chunk.clone(),
                strip_count,
                self.policy.mirror_copies,
            )
            .await?;
            return Ok(());
        }
        let unit_count = last.map_or(1, |strip| {
            u32::try_from(strip_kb)
                .unwrap_or(u32::MAX)
                .checked_div(strip.unit_kb)
                .unwrap_or(0)
                .max(1)
        });
        self.attach_conversion_group(unit_count, strip_count, ordinary_count)
            .await
    }

    async fn attach_conversion_group(
        &mut self,
        unit_count: u32,
        strip_count: u32,
        ordinary_count: u32,
    ) -> Result<()> {
        let chunk_id = self
            .chunk
            .id
            .ok_or_else(|| IoError::AllocationFailed("shared chunk missing id".into()))?;
        let group_id = generate_chunk_id(self.policy.chunk_type as u8).to_proto();
        let reservation_started = Instant::now();
        let response = self
            .allocator
            .reserve_strip_group(ReserveStripGroupRequest {
                reservation_offset_kb: None,
                chunk_id: Some(chunk_id),
                expected_modify_ts: self.chunk.modify_ts,
                group_id: Some(group_id),
                writer_epoch: self.writer_epoch,
                lease_generation: self.reservation_generation,
                lease_ms: u64::try_from(self.policy.writer_lease.as_millis()).unwrap_or(u64::MAX),
                strip_size: unit_count,
                strip_count,
                copy_count: self.policy.mirror_copies,
                conversion_data_num: strip_count,
                conversion_code_num: u32::try_from(self.policy.conversion_code_num).unwrap_or(u32::MAX),
            })
            .await;
        self.metrics
            .record_reservation_wait(reservation_started.elapsed());
        let response = match response {
            Ok(response) => response,
            Err(error) => {
                self.owns_conversion_gate = false;
                self.conversion_active.store(false, Ordering::Release);
                tracing::warn!(%error, "joint placement unavailable, checking attached mirrors");
                let current = self
                    .allocator
                    .query_chunk(QueryChunkRequest {
                        chunk_id: Some(chunk_id),
                    })
                    .await?
                    .chunk
                    .ok_or_else(|| IoError::MetadataConflict("reservation chunk disappeared".into()))?;
                if current.writer_epoch != self.writer_epoch || current.state != ChunkState::Active as i32 {
                    return Err(IoError::WriterLeaseExpired);
                }
                self.chunk = current;
                if self.current_strip().is_err() {
                    self.chunk = append_mirror_strips(
                        &*self.allocator,
                        self.chunk.clone(),
                        ordinary_count,
                        self.policy.mirror_copies,
                    )
                    .await?;
                }
                return Ok(());
            }
        };
        let group = response
            .group
            .ok_or_else(|| IoError::AllocationFailed("missing conversion group".into()))?;
        self.chunk = response
            .chunk
            .ok_or_else(|| IoError::AllocationFailed("missing conversion layout".into()))?;
        if group.group_id != Some(group_id)
            || self.chunk.id != Some(chunk_id)
            || self.chunk.writer_epoch != self.writer_epoch
            || group.strips.first() != Some(self.current_strip()?)
        {
            return Err(IoError::MetadataConflict(
                "conversion group was not attached at the write position".into(),
            ));
        }
        self.reservation_first_sequence = group.strips.first().map(|strip| strip.strip_sequence);
        self.reservation_group_id = group.group_id;
        self.reservation_parity_segments = group.parity_segments;
        Ok(())
    }

    async fn write_batch(
        &mut self,
        mut batch: Vec<PendingObject>,
        metrics: &SmallWriteMetrics,
        runtime: &SmallPoolRuntime,
    ) -> Result<()> {
        let first = self.try_write_batch(&mut batch, metrics).await;
        let can_relocate = batch.iter().all(|object| object.intent.is_none());
        let result = if can_relocate
            && matches!(
                first,
                Err(IoError::ReplicaRepairExhausted(_) | IoError::WriterLeaseExpired)
            ) {
            let prior = first.unwrap_err();
            match self.finish().await {
                Ok(()) => match Self::allocate(runtime, self.unit_bytes(), true).await {
                    Ok(next) => {
                        *self = next;
                        self.try_write_batch(&mut batch, metrics).await.map_err(|error| {
                            if let IoError::ReplicaRepairExhausted(message) = error {
                                IoError::WriteFailed(format!(
                                    "mirror replica repair exhausted after chunk rotation: {message}"
                                ))
                            } else {
                                error
                            }
                        })
                    }
                    Err(error) => Err(IoError::WriteFailed(format!(
                        "{prior}; chunk rotation allocation failed: {error}"
                    ))),
                },
                Err(error) => Err(IoError::WriteFailed(format!(
                    "{prior}; failed to seal previous chunk: {error}"
                ))),
            }
        } else {
            first.map_err(|error| {
                if let IoError::ReplicaRepairExhausted(message) = error {
                    IoError::WriteFailed(format!("mirror replica repair exhausted: {message}"))
                } else {
                    error
                }
            })
        };
        match result {
            Ok(locations) => {
                for (object, location) in batch.into_iter().zip(locations) {
                    metrics.completed.fetch_add(1, Ordering::Relaxed);
                    let has_intent = object.intent.is_some();
                    if let Err(Ok(unclaimed)) = object.completion.send(Ok(vec![location])) {
                        if !has_intent {
                            crate::reclamation::discard_locations(self.allocator.as_ref(), &unclaimed).await;
                        }
                    }
                }
                Ok(())
            }
            Err(error) => {
                let message = error.to_string();
                for object in batch {
                    fail_one(object, &message, metrics);
                }
                Err(error)
            }
        }
    }

    fn take_shadow(&mut self, strip_bytes: usize, block_offset: usize) -> BytesMut {
        if !self.retained_views.is_empty() {
            let mut image = BytesMut::with_capacity(strip_bytes);
            for view in self.retained_views.drain(..) {
                image.extend_from_slice(&view.into_bytes());
            }
            self.metrics
                .shadow_bytes
                .fetch_add(image.capacity() as u64, Ordering::Relaxed);
            self.shadow = Some(image);
        }
        let mut shadow = if let Some(shadow) = self.shadow.take() {
            shadow
        } else {
            self.metrics
                .shadow_bytes
                .fetch_add(strip_bytes as u64, Ordering::Relaxed);
            BytesMut::with_capacity(strip_bytes)
        };
        if shadow.len() < block_offset {
            let previous = shadow.len();
            shadow.resize(block_offset, 0);
            self.metrics
                .shadow_bytes
                .fetch_add((block_offset - previous) as u64, Ordering::Relaxed);
        }
        shadow
    }

    #[allow(clippy::too_many_lines)]
    async fn retain_closed_strip(&mut self, strip: crowdb_protocol::chunkdb::rpc::ChunkStrip) -> Result<()> {
        if self.reservation_group_id.is_none() && self.shadow.is_none() {
            self.retained_views.clear();
            return Ok(());
        }
        if !self.retained_views.is_empty() {
            let bytes = strip.capacity as usize * 1024;
            let image = self.take_shadow(bytes, 0);
            self.shadow = Some(image);
        }
        let mut shadow = self
            .shadow
            .take()
            .ok_or_else(|| IoError::Internal("closed mirror strip has no retained image".into()))?;
        self.metrics
            .shadow_bytes
            .fetch_sub(shadow.capacity() as u64, Ordering::Relaxed);
        if !self.policy.conversion_enabled {
            return Ok(());
        }
        let strip_bytes = usize::try_from(strip.capacity)
            .unwrap_or(usize::MAX)
            .saturating_mul(1024);
        if shadow.len() > strip_bytes {
            return Err(IoError::Internal(
                "retained mirror image exceeds strip capacity".into(),
            ));
        }
        shadow.resize(strip_bytes, 0);
        let image = shadow.freeze();

        if image.is_empty() {
            return Err(IoError::Internal(
                "closed mirror strip has an empty retained image".into(),
            ));
        }
        self.resolve_conversion_update().await?;
        if self.conversion_group.is_none() {
            let Some(first_sequence) = self.reservation_first_sequence else {
                return Ok(());
            };
            if strip.strip_sequence != first_sequence || self.reservation_parity_segments.is_empty() {
                return Ok(());
            }
            let scheme = EcScheme::new(self.policy.conversion_data_num, self.policy.conversion_code_num);
            let bytes = scheme
                .code_num
                .checked_mul(image.len())
                .ok_or(IoError::MemoryBudgetExhausted)?;
            let permits = u32::try_from(bytes).map_err(|_| IoError::MemoryBudgetExhausted)?;
            if bytes > self.policy.memory_budget / 2 {
                tracing::warn!(
                    parity_bytes = bytes,
                    strip_bytes = image.len(),
                    memory_budget = self.policy.memory_budget,
                    "conversion group exceeds reserved memory"
                );
                return Err(IoError::MemoryBudgetExhausted);
            }
            let budget = Arc::clone(&self.budget)
                .acquire_many_owned(permits)
                .await
                .map_err(|_| IoError::MemoryBudgetExhausted)?;
            self.conversion_group = Some(PendingEcGroup {
                old_strips: Vec::with_capacity(scheme.data_num),
                parity: IncrementalParity::new(scheme)
                    .map_err(|error| IoError::EcEncodeFailed(error.to_string()))?,
                reservation_group_id: self.reservation_group_id,
                parity_segments: self.reservation_parity_segments.clone(),
                _budget: budget,
            });
        }
        let mut group = self
            .conversion_group
            .take()
            .unwrap_or_else(|| unreachable!("conversion group initialized"));
        let completes_group = group.old_strips.len().saturating_add(1) == self.policy.conversion_data_num;
        let update = tokio::task::spawn_blocking(move || -> Result<PendingEcGroup> {
            group
                .parity
                .push(&image)
                .map_err(|error| IoError::EcEncodeFailed(error.to_string()))?;
            group.old_strips.push(strip);
            Ok(group)
        });
        if completes_group {
            let deadline = self.lease.deadline;
            let source_chunk = self.chunk.clone();
            let allocator = Arc::clone(&self.allocator);
            let disk_writer = Arc::clone(&self.disk_writer);
            let conversion_active = Arc::clone(&self.conversion_active);
            let writer_epoch = self.writer_epoch;
            let lease_generation = self.reservation_generation;
            let writer_lease_ms = u64::try_from(self.policy.writer_lease.as_millis()).unwrap_or(u64::MAX);
            let cursor = self.cursor;
            let metrics = Arc::clone(&self.metrics);
            let repair_attempts = self.policy.repair_attempts_per_replica;
            self.pending_conversion = Some(tokio::spawn(async move {
                let result = async {
                    let group = update.await.map_err(|join_error| {
                        IoError::EcEncodeFailed(format!("parity worker failed: {join_error}"))
                    })??;
                    publish_reserved_conversion(
                        allocator,
                        disk_writer,
                        source_chunk,
                        group,
                        writer_epoch,
                        lease_generation,
                        writer_lease_ms,
                        cursor,
                        metrics,
                        repair_attempts,
                        deadline,
                    )
                    .await
                }
                .await;
                conversion_active.store(false, Ordering::Release);
                result
            }));
            self.owns_conversion_gate = false;
            self.reservation_group_id = None;
            self.reservation_first_sequence = None;
            self.reservation_parity_segments.clear();
        } else {
            self.pending_conversion_update = Some(update);
        }
        Ok(())
    }

    async fn resolve_conversion_update(&mut self) -> Result<()> {
        let Some(update) = self.pending_conversion_update.take() else {
            return Ok(());
        };
        match update.await {
            Ok(Ok(group)) => {
                self.conversion_group = Some(group);
                Ok(())
            }
            Ok(Err(error)) => {
                self.owns_conversion_gate = false;
                self.conversion_active.store(false, Ordering::Release);
                Err(error)
            }
            Err(join_error) => {
                self.owns_conversion_gate = false;
                self.conversion_active.store(false, Ordering::Release);
                Err(IoError::EcEncodeFailed(format!(
                    "parity worker failed: {join_error}"
                )))
            }
        }
    }

    /// A failed conversion leaves the mirrors authoritative until the current batch can seal.
    async fn flush_pending_conversion(&mut self) -> Result<()> {
        if let Some(pending) = self.pending_conversion.take() {
            match pending.await {
                Ok(Ok(chunk)) => self.chunk = chunk,
                Ok(Err(IoError::WriterLeaseExpired)) => {
                    self.lease_lost = true;
                    return Err(IoError::WriterLeaseExpired);
                }
                failure => {
                    tracing::warn!(?failure, "sealing mirrors for background conversion");
                    self.seal_after_batch = true;
                }
            }
        }
        Ok(())
    }

    async fn finish(&mut self) -> Result<()> {
        if self.lease_lost || self.lease.expired() {
            // Finalization owns the chunk once this writer loses its lease.
            self.release_local_state();
            return Ok(());
        }
        if let Err(error) = self.resolve_conversion_update().await {
            tracing::warn!(%error, "incomplete foreground conversion left mirrored");
        }
        if let Err(error) = self.flush_pending_conversion().await {
            if self.accept_external_seal().await? {
                self.release_local_state();
                return Ok(());
            }
            return Err(IoError::MetadataConflict(format!(
                "flush reserved metadata failed: {error}"
            )));
        }
        if self.lease_lost || self.lease.expired() {
            // Finalization owns the chunk once this writer loses its lease.
            self.release_local_state();
            return Ok(());
        }
        let Some(chunk_id) = self.chunk.id else {
            return Ok(());
        };
        self.release_local_state();
        if self.lease.expired() {
            return Ok(());
        }
        if self.cursor == 0 {
            self.allocator
                .delete_chunk(DeleteChunkRequest {
                    chunk_id: Some(chunk_id),
                })
                .await?;
        } else if let Err(error) = self
            .allocator
            .seal_chunk(SealChunkRequest {
                chunk_id: Some(chunk_id),
                seal_bytes: self.cursor,
            })
            .await
        {
            // The background finalizer may have sealed this chunk when its lease
            // expired during a conversion fault. Reconcile the exact seal before
            // returning the original failure.
            if !self.accept_external_seal().await? {
                return Err(IoError::MetadataConflict(format!(
                    "seal reserved chunk failed: {error}"
                )));
            }
        }
        Ok(())
    }

    async fn accept_external_seal(&mut self) -> Result<bool> {
        let Some(chunk_id) = self.chunk.id else {
            return Ok(false);
        };
        let response = self
            .allocator
            .query_chunk(QueryChunkRequest {
                chunk_id: Some(chunk_id),
            })
            .await?;
        let Some(chunk) = response.chunk else {
            return Ok(false);
        };
        let sealed = (chunk.state == ChunkState::Sealed as i32 && chunk.acknowledged_cursor >= self.cursor)
            || (chunk.state == ChunkState::Deleted as i32
                && chunk.sealed_ts_ms != 0
                && chunk.writer_epoch == self.writer_epoch
                && chunk.acknowledged_cursor == self.cursor
                && u64::from(chunk.sealed_length) == self.cursor.div_ceil(1024));
        if sealed {
            self.chunk = chunk;
        }
        Ok(sealed)
    }

    fn release_local_state(&mut self) {
        self.clear_shadow();
        self.retained_views.clear();
        self.conversion_group = None;
        self.pending_conversion_update = None;
        if self.owns_conversion_gate {
            self.conversion_active.store(false, Ordering::Release);
        }
        self.owns_conversion_gate = false;
    }

    fn clear_shadow(&mut self) {
        if let Some(shadow) = self.shadow.take() {
            self.metrics
                .shadow_bytes
                .fetch_sub(shadow.capacity() as u64, Ordering::Relaxed);
        }
    }
}

fn batch_shape(batch: &[PendingObject], unit_bytes: u32) -> Result<(usize, usize, usize)> {
    let mut physical_bytes = 0usize;
    let mut logical_bytes = 0usize;
    let mut buffer_count = 0usize;
    for object in batch {
        physical_bytes = physical_bytes
            .checked_add(allocated_bytes(object.len, unit_bytes)?)
            .ok_or_else(|| IoError::WriteFailed("small frame batch is too large".into()))?;
        logical_bytes = logical_bytes.saturating_add(object.len);
        buffer_count =
            buffer_count.saturating_add(object.fragments.len() + usize::from(object.framed.is_some()));
    }
    Ok((physical_bytes, logical_bytes, buffer_count))
}

fn frame_bytes(payload_bytes: usize) -> Result<usize> {
    crowdb_protocol::frame::FrameLayout::Ordinary
        .physical_length(payload_bytes as u64)
        .map_err(|error| IoError::WriteFailed(error.to_string()))
        .and_then(|bytes| usize::try_from(bytes).map_err(|error| IoError::WriteFailed(error.to_string())))
}

/// Bytes one object occupies in a chunk: its encoded frames rounded up to the
/// chunk's bitmap unit, so the next object starts on a unit boundary.
fn allocated_bytes(payload_bytes: usize, unit_bytes: u32) -> Result<usize> {
    let encoded = frame_bytes(payload_bytes)? as u64;
    usize::try_from(crowdb_protocol::chunk_bitmap::align_up(encoded, unit_bytes))
        .map_err(|error| IoError::WriteFailed(error.to_string()))
}

fn next_writer_epoch() -> u64 {
    let nonce = NEXT_WRITER_EPOCH.fetch_add(1, Ordering::Relaxed);
    let time = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |duration| {
            u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
        });
    (time.rotate_left(21) ^ nonce.wrapping_mul(0x9e37_79b9_7f4a_7c15)).max(1)
}
