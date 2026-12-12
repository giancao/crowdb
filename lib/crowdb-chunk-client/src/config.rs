// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! `ChunkClientConfig` — shared configuration for the chunk data path.
//!
//! Replaces `WriterConfig`. All writers (`LargeObjectWriter`,
//! `LargeAsyncObjectWriter`, `SharedObjectWriter`, `WriterPool`,
//! `ChunkPrefetch`, `ChunkWriter`, `EcStripWriter`) read the fields
//! they need from this single config.

use std::time::Duration;

use crowdb_common::ec::EcScheme;
use crowdb_protocol::chunkdb::rpc::ChunkType;

use crate::IoError;

pub const DEFAULT_OBJECT_THRESHOLD_RATIO: f64 = 0.9;

/// First logical length routed to a dedicated writer. A mirror has one data shard.
#[must_use]
#[allow(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss
)]
pub fn object_write_threshold(data_shards: usize, block_bytes: usize, ratio: f64) -> usize {
    (ratio * data_shards.saturating_mul(block_bytes) as f64).ceil() as usize
}

/// Returns the allocation length for a shared write. Unknown-length streams use a dedicated writer.
#[must_use]
pub fn shared_object_length(length: Option<u64>, threshold_exclusive: usize) -> Option<usize> {
    usize::try_from(length?)
        .ok()
        .filter(|length| *length < threshold_exclusive)
}

/// Bounded aggregation and elasticity policy for shared small writes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SmallWritePolicy {
    /// Type assigned to every chunk owned by this pool.
    pub chunk_type: ChunkType,
    pub object_limit: usize,
    pub memory_budget: usize,
    pub queue_capacity: usize,
    pub min_pipelines: usize,
    pub max_pipelines: usize,
    pub max_batch_bytes: usize,
    pub max_batch_objects: usize,
    /// Reports a batch that remains in flight beyond this interval. The
    /// watchdog does not delay queue draining or cancel durability work.
    pub batch_watchdog: Duration,
    pub scale_out_queue_bytes: usize,
    pub scale_out_queue_objects: usize,
    /// Compatibility setting retained for callers; queue state alone decides scale-in.
    pub scale_in_delay: Duration,
    pub control_interval: Duration,
    /// Compatibility setting retained for callers; it is not a scaling signal.
    pub cooldown: Duration,
    pub chunk_capacity: u64,
    /// Mirror strips attached per allocation/prefetch RPC. Default 32.
    pub small_strip_prefetch_count: u32,
    pub mirror_copies: u32,
    pub conversion_enabled: bool,
    pub conversion_data_num: usize,
    pub conversion_code_num: usize,
    pub writer_lease: Duration,
    pub failed_disk_ttl: Duration,
    pub repair_attempts_per_replica: usize,
}

impl SmallWritePolicy {
    /// Creates default tuning with an explicit chunk purpose.
    #[must_use]
    pub fn new(chunk_type: ChunkType) -> Self {
        const MIB: usize = 1024 * 1024;
        Self {
            chunk_type,
            object_limit: 8 * MIB,
            // 1,000 concurrent 1 MiB objects are a normal S3 small-object
            // workload.  3,000 and 5,000 require roughly 3.25 GiB and 5.25
            // GiB respectively after pipeline and conversion headroom; set
            // this explicitly for those deployments.
            memory_budget: 1280 * MIB,
            queue_capacity: 1_024,
            min_pipelines: 1,
            max_pipelines: 32,
            max_batch_bytes: MIB,
            max_batch_objects: 1_024,
            batch_watchdog: Duration::from_millis(500),
            scale_out_queue_bytes: 4 * MIB,
            scale_out_queue_objects: 128,
            scale_in_delay: Duration::from_secs(30),
            control_interval: Duration::from_millis(10),
            cooldown: Duration::from_millis(100),
            chunk_capacity: 256 * MIB as u64,
            small_strip_prefetch_count: 32,
            mirror_copies: 2,
            conversion_enabled: chunk_type.is_shared_object(),
            conversion_data_num: 8,
            conversion_code_num: 4,
            writer_lease: Duration::from_millis(crowdb_protocol::timing::DEFAULT_WRITER_LIVENESS_MS),
            failed_disk_ttl: Duration::from_secs(60),
            repair_attempts_per_replica: 3,
        }
    }
}

impl SmallWritePolicy {
    pub fn validate(&self) -> Result<(), IoError> {
        const HARD_LIMIT: usize = 8 * 1024 * 1024;
        if self.object_limit == 0 || self.object_limit > HARD_LIMIT {
            return Err(IoError::Internal(
                "small object limit must be in 1..=8 MiB".into(),
            ));
        }
        let shadow_budget = self
            .max_pipelines
            .saturating_mul(self.object_limit.max(1024 * 1024));
        let conversion_budget = if self.conversion_enabled {
            self.conversion_data_num
                .saturating_add(self.conversion_code_num)
                .saturating_mul(1024 * 1024)
        } else {
            0
        };
        if self.memory_budget
            < self
                .object_limit
                .saturating_add(shadow_budget)
                .saturating_add(conversion_budget)
        {
            return Err(IoError::Internal(
                "small write memory budget must cover pipeline shadows, one conversion group, and one object"
                    .into(),
            ));
        }
        if self.queue_capacity == 0
            || self.min_pipelines == 0
            || self.min_pipelines > self.max_pipelines
            || self.max_batch_bytes == 0
            || self.max_batch_objects == 0
            || self.scale_out_queue_bytes == 0
            || self.scale_out_queue_bytes > self.memory_budget
            || self.scale_out_queue_objects == 0
            || self.scale_out_queue_objects > self.queue_capacity
            || self.chunk_capacity < self.object_limit as u64
            || self.small_strip_prefetch_count == 0
            || !(1..=5).contains(&self.mirror_copies)
            || self.conversion_data_num == 0
            || self.conversion_code_num == 0
            || self.batch_watchdog.is_zero()
            || self.control_interval.is_zero()
            || self.writer_lease.is_zero()
            || self.failed_disk_ttl.is_zero()
            || self.repair_attempts_per_replica == 0
        {
            return Err(IoError::Internal("invalid small write policy".into()));
        }
        Ok(())
    }

    /// Per-chunk bitmap granularity for the incoming small-write body.
    pub(crate) fn object_unit(&self, body_bytes: usize) -> u32 {
        use crowdb_protocol::chunk_bitmap::SHARED_COARSE_UNIT_BYTES;
        if self.chunk_type.is_shared_object() && body_bytes > SHARED_COARSE_UNIT_BYTES as usize * 10 / 9 {
            SHARED_COARSE_UNIT_BYTES
        } else {
            self.chunk_type.bitmap_unit_bytes()
        }
    }

    /// A second open strip needs space to retain its mirror repair prefix.
    /// Tightly budgeted policies finish the previous class when switching.
    pub(crate) fn retain_both_classes(&self) -> bool {
        const MIB: usize = 1024 * 1024;
        self.object_unit(0) != self.object_unit(self.object_limit)
            && self.single_class_route_capacity() >= MIB.saturating_add(self.object_limit)
    }

    /// Retained request bytes available to one pipeline.  The sum
    /// across all possible routes stays within `memory_budget`; retained strip owners
    /// and one conversion group are excluded first.
    pub fn route_buffer_capacity(&self) -> usize {
        self.single_class_route_capacity()
            .saturating_sub(if self.retain_both_classes() {
                1024 * 1024
            } else {
                0
            })
    }

    fn single_class_route_capacity(&self) -> usize {
        const HARD_LIMIT: usize = 1024 * 1024;
        let shadows = self
            .max_pipelines
            .saturating_mul(self.object_limit.max(HARD_LIMIT));
        let conversion = if self.conversion_enabled {
            self.conversion_data_num
                .saturating_add(self.conversion_code_num)
                .saturating_mul(HARD_LIMIT)
        } else {
            0
        };
        self.memory_budget
            .saturating_sub(shadows.saturating_add(conversion))
            .checked_div(self.max_pipelines)
            .unwrap_or(0)
    }
}

/// Configuration for the chunk data path. Shared by all writers.
#[derive(Debug, Clone)]
pub struct ChunkClientConfig {
    /// Type assigned to every chunk prepared by a large-write session.
    pub chunk_type: ChunkType,
    /// Mirror copies for large-write strips; `None` selects EC.
    pub large_mirror_copies: Option<u32>,
    // ── write path ──────────────────────────────────────────────
    /// Fetch read granularity / block size (bytes). Default 1 MB.
    pub read_buffer_size: usize,
    /// Max un-written data in fetch cache (bytes). Default 4 MB.
    pub max_cached_buffer: usize,

    // ── large write ─────────────────────────────────────────────
    /// Max chunk size before rotation (bytes). Default 1 GB.
    pub max_chunk_size: u64,
    /// Strip-prefetch results buffered ahead of the write cursor. Default 1.
    pub prefetch_strips_per_chunk: usize,
    /// Optional per-member width ceiling for known-size Dedicated appends, in bytes.
    pub large_known_member_bytes: Option<usize>,
    /// Maximum strips in one known-size large-write prefetch batch. Default 32.
    pub large_prefetch_max_strips_per_batch: usize,
    /// Maximum mirror-strip writes in flight for one large object.
    pub large_parallel_strip_writes: usize,
    /// Completed body owners retained before a large-object writer consumes them.
    pub large_held_buffers: usize,
    /// Maximum completed-strip parity/finalization tasks in flight. Default 2.
    pub parity_depth: usize,
    /// Chunks allocated ahead. Default 1.
    pub chunk_preparation_depth: usize,
    /// Placement-safe replacement attempts for one failed EC segment.
    pub large_write_repair_attempts: usize,

    // ── memory ──────────────────────────────────────────────────
    /// Memory budget for `WriterPool` (bytes). Default 0 = unlimited
    /// (caller sets per-pool).
    pub memory_budget: usize,
}

impl ChunkClientConfig {
    /// Creates default tuning with an explicit chunk purpose.
    #[must_use]
    pub fn new(chunk_type: ChunkType) -> Self {
        const MB: usize = 1024 * 1024;
        const GB: usize = 1024 * 1024 * 1024;
        Self {
            chunk_type,
            large_mirror_copies: None,
            read_buffer_size: MB,
            max_cached_buffer: 4 * MB,
            max_chunk_size: GB as u64,
            prefetch_strips_per_chunk: 1,
            large_known_member_bytes: None,
            large_prefetch_max_strips_per_batch: 32,
            large_parallel_strip_writes: 4,
            large_held_buffers: 4,
            parity_depth: 2,
            chunk_preparation_depth: 1,
            large_write_repair_attempts: 3,
            memory_budget: 0,
        }
    }
}

impl ChunkClientConfig {
    /// Validate config fields. Returns `Err` on invalid combinations.
    pub fn validate(&self) -> Result<(), IoError> {
        if self.read_buffer_size == 0 {
            return Err(IoError::Internal("read_buffer_size must be > 0".into()));
        }
        if self.max_cached_buffer < self.read_buffer_size {
            return Err(IoError::Internal(
                "max_cached_buffer must be >= read_buffer_size".into(),
            ));
        }
        if self.max_chunk_size == 0 {
            return Err(IoError::Internal("max_chunk_size must be > 0".into()));
        }
        if self.prefetch_strips_per_chunk == 0 {
            return Err(IoError::Internal("prefetch_strips_per_chunk must be > 0".into()));
        }
        if self
            .large_known_member_bytes
            .is_some_and(|bytes| bytes == 0 || bytes % 1024 != 0)
        {
            return Err(IoError::Internal(
                "large_known_member_bytes must be a positive multiple of KiB".into(),
            ));
        }
        if self.large_prefetch_max_strips_per_batch == 0 {
            return Err(IoError::Internal(
                "large_prefetch_max_strips_per_batch must be > 0".into(),
            ));
        }
        if self.large_parallel_strip_writes == 0 || self.large_held_buffers == 0 {
            return Err(IoError::Internal(
                "large write parallel and held buffer counts must be > 0".into(),
            ));
        }
        if self.parity_depth == 0 {
            return Err(IoError::Internal("parity_depth must be > 0".into()));
        }
        if self.chunk_preparation_depth == 0 {
            return Err(IoError::Internal("chunk_preparation_depth must be > 0".into()));
        }
        if self.large_write_repair_attempts == 0 {
            return Err(IoError::Internal(
                "large_write_repair_attempts must be > 0".into(),
            ));
        }
        if self
            .large_mirror_copies
            .is_some_and(|copies| !(1..=5).contains(&copies))
        {
            return Err(IoError::Internal(
                "large mirror copy count must be between one and five".into(),
            ));
        }
        Ok(())
    }

    /// Per-writer memory footprint for `WriterPool` budgeting.
    /// Formula: max_cached_buffer + 1 block (fetch) + parity_depth *
    /// total_blocks * block.
    pub fn per_writer_memory(&self, ec_scheme: &EcScheme) -> usize {
        let block = self.read_buffer_size;
        let member = self.large_known_member_bytes.unwrap_or(block).max(block);
        self.max_cached_buffer.saturating_add(block).saturating_add(
            self.parity_depth
                .saturating_mul(ec_scheme.total_blocks())
                .saturating_mul(member),
        )
    }
}
