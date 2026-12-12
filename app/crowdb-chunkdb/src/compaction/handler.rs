// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Durable task handler for sealed shared-chunk compaction.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Instant;

use crowdb_protocol::chunk_task::{ChunkTaskState, ChunkTaskValue, TASK_KIND_COMPACT_CHUNK};
use crowdb_protocol::chunkdb::rpc::{Chunk, ChunkStrip, Strip};
use crowdb_protocol::diskdb::rpc::Segment;
use tracing::warn;

use crate::chunkdb_config::CompactionConfig;
use crate::lifecycle::{LifecycleError, LifecycleHandler};
use crate::metrics::CompactionMetrics;
use crate::repair::RepairCoordinator;
use crate::task::executor::TaskFuture;
use crate::task::{TaskHandler, TaskOutcome, TaskStore, TaskStoreError};

use super::io::{read_and_verify_source_range, write_compacted_targets, CompactionIo, CompactionIoError};
use super::plan::plan_compaction;
use super::{
    compaction_operation_id, decode_payload, encode_payload, CompactionPhase, CompactionTaskV1,
    COMPACT_CHUNK_TASK_VERSION,
};

struct BandwidthLimiter {
    bytes_per_second: u64,
    epoch: Instant,
    next_available_ns: AtomicU64,
}

impl BandwidthLimiter {
    fn new(bytes_per_second: u64) -> Self {
        Self {
            bytes_per_second: bytes_per_second.max(1),
            epoch: Instant::now(),
            next_available_ns: AtomicU64::new(0),
        }
    }

    async fn acquire(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let duration_ns = bytes
            .saturating_mul(1_000_000_000)
            .saturating_add(self.bytes_per_second - 1)
            / self.bytes_per_second;
        let now_ns = u64::try_from(self.epoch.elapsed().as_nanos()).unwrap_or(u64::MAX);
        let start_ns = loop {
            let current = self.next_available_ns.load(Ordering::Acquire);
            let start = current.max(now_ns);
            let end = start.saturating_add(duration_ns);
            if self
                .next_available_ns
                .compare_exchange_weak(current, end, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                break start;
            }
        };
        if start_ns > now_ns {
            tokio::time::sleep(std::time::Duration::from_nanos(start_ns - now_ns)).await;
        }
    }
}

struct ActiveSlotGuard<'a> {
    active: &'a AtomicUsize,
}

impl Drop for ActiveSlotGuard<'_> {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::AcqRel);
    }
}

#[derive(Debug, thiserror::Error)]
enum CompactionRunError {
    #[error(transparent)]
    Lifecycle(#[from] LifecycleError),
    #[error(transparent)]
    TaskStore(#[from] TaskStoreError),
    #[error(transparent)]
    Io(#[from] CompactionIoError),
    #[error("compaction task payload error: {0}")]
    Payload(String),
    #[error("compaction task claim or source conflict")]
    Conflict,
}

/// Executes `TASK_KIND_COMPACT_CHUNK` tasks using lock-free concurrency gating.
pub struct CompactChunkTaskHandler {
    lifecycle: Arc<LifecycleHandler>,
    tasks: Arc<TaskStore>,
    io: Arc<dyn CompactionIo>,
    metrics: Arc<CompactionMetrics>,
    repair: Option<Arc<RepairCoordinator>>,
    config: CompactionConfig,
    default_ec_data: u32,
    default_ec_code: u32,
    bandwidth: BandwidthLimiter,
    active: AtomicUsize,
}

impl CompactChunkTaskHandler {
    #[must_use]
    pub fn new(
        lifecycle: Arc<LifecycleHandler>,
        tasks: Arc<TaskStore>,
        io: Arc<dyn CompactionIo>,
        metrics: Arc<CompactionMetrics>,
        config: CompactionConfig,
        default_ec_data: u32,
        default_ec_code: u32,
    ) -> Self {
        let bps = config.max_bandwidth_mbps.saturating_mul(1024 * 1024);
        Self {
            lifecycle,
            tasks,
            io,
            metrics,
            repair: None,
            config,
            default_ec_data: default_ec_data.max(1),
            default_ec_code: default_ec_code.max(1),
            bandwidth: BandwidthLimiter::new(bps),
            active: AtomicUsize::new(0),
        }
    }

    #[must_use]
    pub fn with_repair(mut self, repair: Arc<RepairCoordinator>) -> Self {
        self.repair = Some(repair);
        self
    }

    fn try_acquire_slot(&self) -> Option<ActiveSlotGuard<'_>> {
        let limit = self.config.max_concurrency.max(1);
        loop {
            let current = self.active.load(Ordering::Acquire);
            if current >= limit {
                return None;
            }
            if self
                .active
                .compare_exchange_weak(current, current + 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Some(ActiveSlotGuard { active: &self.active });
            }
        }
    }

    async fn execute_once(&self, task: &ChunkTaskValue) -> Result<RunSummary, CompactionRunError> {
        let mut current = self
            .tasks
            .get(&task.partition_id, task.kind, &task.task_id)
            .await?
            .ok_or(CompactionRunError::Conflict)?;
        if current.state != ChunkTaskState::Running
            || current.claim_owner != task.claim_owner
            || current.claim_generation != task.claim_generation
        {
            return Err(CompactionRunError::Conflict);
        }
        let mut payload =
            decode_payload(&current.payload).map_err(|err| CompactionRunError::Payload(err.to_string()))?;
        let chunk = match self.lifecycle.query_chunk(&payload.chunk_id).await {
            Ok(chunk) => chunk,
            Err(LifecycleError::ChunkNotFound) => return Ok(RunSummary::empty()),
            Err(err) => return Err(err.into()),
        };

        // Never abandon segments if this operation already published (even if
        // another replacement later overwrote `last_strip_replacement`).
        if payload.phase == CompactionPhase::Published || already_published(&chunk, &payload) {
            return self
                .finish_already_published(&chunk, &mut current, &mut payload)
                .await;
        }
        if payload.phase == CompactionPhase::Discovered
            && !self.prepare_plan(&chunk, &mut current, &mut payload).await?
        {
            return Ok(RunSummary::empty());
        }
        let Some((start, end)) = locate_source_sequences(&chunk, &payload.source_sequences) else {
            self.abandon_targets(&mut current, &mut payload, chunk.modify_ts)
                .await?;
            return Err(CompactionRunError::Conflict);
        };
        if !crowdb_protocol::chunk_bitmap::same_layout(&chunk.strips[start..end], &payload.source_strips) {
            self.abandon_targets(&mut current, &mut payload, chunk.modify_ts)
                .await?;
            return Err(CompactionRunError::Conflict);
        }

        let (bytes_read, bytes_written) = if payload.phase == CompactionPhase::Allocated {
            self.copy_and_persist(&chunk, start, end, &mut current, &mut payload)
                .await?
        } else {
            (0, 0)
        };
        self.publish_and_finish(&mut current, &mut payload, bytes_read, bytes_written)
            .await
    }

    async fn finish_already_published(
        &self,
        chunk: &Chunk,
        current: &mut ChunkTaskValue,
        payload: &mut CompactionTaskV1,
    ) -> Result<RunSummary, CompactionRunError> {
        if !payload.replacement_strips.is_empty() {
            let _ = self
                .lifecycle
                .confirm_compaction_segments(&payload.replacement_strips)
                .await;
        }
        let has_more = self.has_more_candidates(chunk);
        payload.source_sequences.clear();
        payload.source_strips.clear();
        payload.replacement_strips.clear();
        if has_more {
            payload.operation_id = compaction_operation_id(payload.chunk_id, current.revision + 1);
            payload.phase = CompactionPhase::Discovered;
        } else {
            payload.phase = CompactionPhase::Published;
        }
        *current = self.checkpoint(current, payload, Some(chunk.modify_ts)).await?;
        Ok(RunSummary {
            strips_compacted: 0,
            bytes_read: 0,
            bytes_written: 0,
            segments_retired: 0,
            has_more,
        })
    }

    async fn copy_and_persist(
        &self,
        chunk: &Chunk,
        start: usize,
        end: usize,
        current: &mut ChunkTaskValue,
        payload: &mut CompactionTaskV1,
    ) -> Result<(u64, u64), CompactionRunError> {
        let planned_rev = current.source_revision;
        let mut planned_chunk = chunk.clone();
        planned_chunk.strips[start..end].clone_from_slice(&payload.source_strips);
        let verified = match read_and_verify_source_range(&*self.io, &planned_chunk, start, end).await {
            Ok(data) => data,
            Err(err @ CompactionIoError::CorruptData(_)) => {
                // Re-check whether a concurrent DeleteChunkRange/repair mutated
                // the chunk since planning (including across Allocated retries)
                // before quarantining as permanent corruption.
                match self.lifecycle.query_chunk(&payload.chunk_id).await {
                    Err(LifecycleError::ChunkNotFound) => {
                        self.abandon_targets(current, payload, planned_rev).await?;
                        return Err(CompactionRunError::Conflict);
                    }
                    Err(query_err) => return Err(query_err.into()),
                    Ok(fresh) => {
                        self.abandon_targets(current, payload, fresh.modify_ts).await?;
                        if fresh.modify_ts != planned_rev || fresh.modify_ts != chunk.modify_ts {
                            return Err(CompactionRunError::Conflict);
                        }
                        self.metrics.record_crc_failure();
                        return Err(CompactionRunError::Io(err));
                    }
                }
            }
            Err(err) => return Err(CompactionRunError::Io(err)),
        };
        self.report_recovered_corruption(
            payload,
            verified.corrupt_source_segments,
            verified.corrupt_neighbor_segments,
        )
        .await;
        let bytes_read = verified.bytes_read;
        self.bandwidth.acquire(bytes_read).await;
        let mut replacement = payload.replacement_strips.clone();
        let bytes_written = match write_compacted_targets(
            &*self.io,
            &mut replacement,
            &verified.units,
            chunk.bitmap_unit_bytes,
        )
        .await
        {
            Ok(written) => written,
            Err(err) => {
                // Target disk may have died after allocation; abandon so retry allocates fresh blocks.
                self.abandon_targets(current, payload, chunk.modify_ts).await?;
                return Err(CompactionRunError::Io(err));
            }
        };
        self.bandwidth.acquire(bytes_written).await;
        payload.replacement_strips = replacement;
        payload.phase = CompactionPhase::Durable;
        *current = self.checkpoint(current, payload, None).await?;
        Ok((bytes_read, bytes_written))
    }

    async fn publish_and_finish(
        &self,
        current: &mut ChunkTaskValue,
        payload: &mut CompactionTaskV1,
        bytes_read: u64,
        bytes_written: u64,
    ) -> Result<RunSummary, CompactionRunError> {
        let updated = match self
            .lifecycle
            .publish_compacted_strip_range(
                &payload.chunk_id,
                &payload.source_sequences,
                &payload.source_strips,
                &payload.replacement_strips,
                payload.operation_id,
            )
            .await
        {
            Ok(updated) => updated,
            Err(LifecycleError::StateConflict) => {
                let fresh = self.lifecycle.query_chunk(&payload.chunk_id).await?;
                if already_published(&fresh, payload) {
                    return self.finish_already_published(&fresh, current, payload).await;
                }
                self.abandon_targets(current, payload, fresh.modify_ts).await?;
                return Err(CompactionRunError::Conflict);
            }
            Err(err) => return Err(err.into()),
        };
        let strips_compacted = u64::try_from(payload.source_strips.len()).unwrap_or(0);
        let segments_retired = count_segments(&payload.source_strips);
        let has_more = self.has_more_candidates(&updated);
        payload.source_sequences.clear();
        payload.source_strips.clear();
        payload.replacement_strips.clear();
        if has_more {
            payload.operation_id = compaction_operation_id(payload.chunk_id, current.revision + 1);
            payload.phase = CompactionPhase::Discovered;
        } else {
            payload.phase = CompactionPhase::Published;
        }
        *current = self.checkpoint(current, payload, Some(updated.modify_ts)).await?;
        Ok(RunSummary {
            strips_compacted,
            bytes_read,
            bytes_written,
            segments_retired,
            has_more,
        })
    }

    async fn report_recovered_corruption(
        &self,
        payload: &CompactionTaskV1,
        source_segments: Vec<Segment>,
        neighbor_segments: Vec<(u16, Segment)>,
    ) {
        if !source_segments.is_empty() {
            self.metrics.record_crc_failure();
            warn!(
                chunk_id = ?payload.chunk_id,
                count = source_segments.len(),
                "compaction recovered silently corrupted source segments; marking corrupt in DiskDB"
            );
            if let Err(err) = self.lifecycle.mark_corrupt_segments(source_segments).await {
                warn!(chunk_id = ?payload.chunk_id, %err, "marking corrupt source segments failed");
            }
        }
        if neighbor_segments.is_empty() {
            return;
        }
        self.metrics.record_crc_failure();
        let now_ms = super::unix_time_ms();
        let mut by_strip = std::collections::BTreeMap::<u16, Vec<Segment>>::new();
        for (strip_seq, segment) in neighbor_segments {
            by_strip.entry(strip_seq).or_default().push(segment);
        }
        for (strip_seq, segments) in by_strip {
            warn!(
                chunk_id = ?payload.chunk_id,
                strip_sequence = strip_seq,
                count = segments.len(),
                "compaction boundary peek recovered corrupt neighbor segments; admitting repair"
            );
            match self
                .lifecycle
                .report_corrupt_strip_segments(&payload.chunk_id, strip_seq, &segments)
                .await
            {
                Ok(updated) => {
                    if let Some(repair) = &self.repair {
                        if let Err(err) = repair.admit_chunk(&updated, now_ms).await {
                            warn!(chunk_id = ?payload.chunk_id, strip_sequence = strip_seq, %err, "admitting neighbor repair task failed");
                        }
                    }
                }
                Err(err) => {
                    warn!(chunk_id = ?payload.chunk_id, strip_sequence = strip_seq, %err, "recording corrupt neighbor segments failed");
                }
            }
        }
    }

    fn has_more_candidates(&self, chunk: &Chunk) -> bool {
        let snap = self.lifecycle.topology_snapshot();
        plan_compaction(
            chunk,
            self.lifecycle.deployment_mode(),
            self.lifecycle.max_node_failures(),
            self.default_ec_data,
            self.default_ec_code,
            &self.config,
            |strip_type, unit_count| self.lifecycle.can_place_strip(&snap, strip_type, unit_count),
        )
        .is_some()
    }

    async fn prepare_plan(
        &self,
        chunk: &Chunk,
        current: &mut ChunkTaskValue,
        payload: &mut CompactionTaskV1,
    ) -> Result<bool, CompactionRunError> {
        let snap = self.lifecycle.topology_snapshot();
        let Some(plan) = plan_compaction(
            chunk,
            self.lifecycle.deployment_mode(),
            self.lifecycle.max_node_failures(),
            self.default_ec_data,
            self.default_ec_code,
            &self.config,
            |strip_type, unit_count| self.lifecycle.can_place_strip(&snap, strip_type, unit_count),
        ) else {
            return Ok(false);
        };
        let expected_unit_kb = plan.source_strips.first().map_or(0, |s| s.unit_kb);
        let replacement = self
            .lifecycle
            .allocate_compaction_strips(
                &payload.chunk_id,
                chunk.bitmap_unit_bytes,
                expected_unit_kb,
                chunk.next_strip_sequence,
                &plan.targets,
            )
            .await?;
        payload.source_sequences = plan.source_sequences;
        payload.source_strips = plan.source_strips;
        payload.replacement_strips.clone_from(&replacement);
        payload.phase = CompactionPhase::Allocated;
        match self.checkpoint(current, payload, Some(chunk.modify_ts)).await {
            Ok(updated) => {
                *current = updated;
                Ok(true)
            }
            Err(err) => {
                // Never free tentative blocks on an ambiguous KV outcome: the
                // checkpoint may have committed and retry will reuse them, while
                // DiskDB's tentative scanner reclaims them if it did not commit.
                let definite_non_commit = matches!(
                    &err,
                    CompactionRunError::Conflict
                        | CompactionRunError::Payload(_)
                        | CompactionRunError::TaskStore(
                            TaskStoreError::Conflict
                                | TaskStoreError::Authority
                                | TaskStoreError::IdentityChanged
                                | TaskStoreError::KeyMismatch
                                | TaskStoreError::Route(_)
                        )
                );
                if definite_non_commit {
                    let _ = self
                        .lifecycle
                        .rollback_compaction_strips(&payload.chunk_id, &replacement)
                        .await;
                }
                Err(err)
            }
        }
    }

    async fn abandon_targets(
        &self,
        current: &mut ChunkTaskValue,
        payload: &mut CompactionTaskV1,
        source_revision: u64,
    ) -> Result<(), CompactionRunError> {
        let targets = std::mem::take(&mut payload.replacement_strips);
        payload.source_sequences.clear();
        payload.source_strips.clear();
        payload.phase = CompactionPhase::Discovered;
        payload.operation_id = compaction_operation_id(payload.chunk_id, current.revision + 1);
        *current = self.checkpoint(current, payload, Some(source_revision)).await?;
        if !targets.is_empty() {
            let _ = self
                .lifecycle
                .rollback_compaction_strips(&payload.chunk_id, &targets)
                .await;
        }
        Ok(())
    }

    /// Reloads the latest KV task record before CAS-writing so concurrent
    /// `TaskExecutor` lease-renewal heartbeats never livelock checkpointing.
    async fn checkpoint(
        &self,
        previous: &ChunkTaskValue,
        payload: &CompactionTaskV1,
        source_revision: Option<u64>,
    ) -> Result<ChunkTaskValue, CompactionRunError> {
        let stored = self
            .tasks
            .get(&previous.partition_id, previous.kind, &previous.task_id)
            .await?
            .ok_or(CompactionRunError::Conflict)?;
        if stored.state != ChunkTaskState::Running
            || stored.claim_owner != previous.claim_owner
            || stored.claim_generation != previous.claim_generation
        {
            return Err(CompactionRunError::Conflict);
        }
        let mut next = stored.clone();
        next.revision = next.revision.saturating_add(1);
        if let Some(rev) = source_revision {
            next.source_revision = rev;
        }
        next.updated_at_ms = super::unix_time_ms();
        next.payload = encode_payload(payload).map_err(|err| CompactionRunError::Payload(err.to_string()))?;
        self.tasks.write_transition(Some(&stored), &next).await?;
        Ok(next)
    }
}

struct RunSummary {
    strips_compacted: u64,
    bytes_read: u64,
    bytes_written: u64,
    segments_retired: u64,
    has_more: bool,
}

impl RunSummary {
    const fn empty() -> Self {
        Self {
            strips_compacted: 0,
            bytes_read: 0,
            bytes_written: 0,
            segments_retired: 0,
            has_more: false,
        }
    }
}

impl TaskHandler for CompactChunkTaskHandler {
    fn kind(&self) -> u16 {
        TASK_KIND_COMPACT_CHUNK
    }

    fn supports_version(&self, version: u16) -> bool {
        version == COMPACT_CHUNK_TASK_VERSION
    }

    fn execute<'a>(&'a self, task: &'a ChunkTaskValue) -> TaskFuture<'a> {
        Box::pin(async move {
            let Some(_slot) = self.try_acquire_slot() else {
                return TaskOutcome::Retry {
                    delay_ms: 1_000,
                    error_code: 429,
                    error: "compaction concurrency limit reached".into(),
                };
            };
            self.metrics.start_attempt();
            match self.execute_once(task).await {
                Ok(summary) => {
                    self.metrics.finish_attempt(
                        true,
                        summary.strips_compacted,
                        summary.bytes_read,
                        summary.bytes_written,
                        summary.segments_retired,
                    );
                    if summary.has_more {
                        TaskOutcome::Retry {
                            delay_ms: 100,
                            error_code: 0,
                            error: "more sparse ranges remain".into(),
                        }
                    } else {
                        TaskOutcome::Complete
                    }
                }
                Err(CompactionRunError::Conflict) => {
                    self.metrics.finish_attempt(false, 0, 0, 0, 0);
                    TaskOutcome::Retry {
                        delay_ms: 1_000,
                        error_code: 409,
                        error: "compaction source layout changed; replanning".into(),
                    }
                }
                Err(CompactionRunError::Io(CompactionIoError::CorruptData(msg))) => {
                    self.metrics.finish_attempt(false, 0, 0, 0, 0);
                    TaskOutcome::Fail {
                        error_code: 500,
                        error: msg,
                    }
                }
                Err(err) => {
                    self.metrics.finish_attempt(false, 0, 0, 0, 0);
                    TaskOutcome::Retry {
                        delay_ms: 2_000,
                        error_code: 503,
                        error: err.to_string(),
                    }
                }
            }
        })
    }
}

fn already_published(chunk: &Chunk, payload: &CompactionTaskV1) -> bool {
    if chunk.last_strip_replacement == Some(payload.operation_id) {
        return true;
    }
    let target_segments: Vec<Segment> = payload
        .replacement_strips
        .iter()
        .flat_map(strip_segments)
        .collect();
    if target_segments.is_empty() {
        return false;
    }
    crate::lifecycle::segments_referenced_in_chunk(chunk, &target_segments)
}

fn strip_segments(strip: &ChunkStrip) -> Vec<Segment> {
    match &strip.strip {
        Some(Strip::MirrorStrip(m)) => m.segments.clone(),
        Some(Strip::EcStrip(e)) => e.segments.clone(),
        None => Vec::new(),
    }
}

fn locate_source_sequences(chunk: &Chunk, sequences: &[u16]) -> Option<(usize, usize)> {
    let first = *sequences.first()?;
    let start = chunk
        .strips
        .iter()
        .position(|strip| strip.strip_sequence == first)?;
    let end = start.checked_add(sequences.len())?;
    let slice = chunk.strips.get(start..end)?;
    slice
        .iter()
        .zip(sequences)
        .all(|(strip, &seq)| strip.strip_sequence == seq)
        .then_some((start, end))
}

fn count_segments(strips: &[ChunkStrip]) -> u64 {
    strips
        .iter()
        .map(|strip| match &strip.strip {
            Some(Strip::MirrorStrip(m)) => m.segments.len() as u64,
            Some(Strip::EcStrip(e)) => e.segments.len() as u64,
            None => 0,
        })
        .sum()
}
