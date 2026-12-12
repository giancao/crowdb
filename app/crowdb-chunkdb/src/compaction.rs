// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Sealed shared-chunk in-chunk compaction coordination, payload codec, and
//! deterministic task admission.

pub mod handler;
pub mod io;
pub mod plan;
mod recovery;

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use crowdb_protocol::chunk_task::{
    ChunkTaskState, ChunkTaskValue, CHUNK_TASK_SCHEMA_VERSION, COMPACT_CHUNK_KIND_VERSION,
    TASK_KIND_COMPACT_CHUNK,
};
use crowdb_protocol::chunkdb::rpc::{Chunk, ChunkStrip};
use crowdb_protocol::common::ChunkId;
use serde::{Deserialize, Serialize};

use crate::chunkdb_config::CompactionConfig;
use crate::lifecycle::LifecycleHandler;
use crate::metrics::CompactionMetrics;
use crate::task::{TaskStore, TaskStoreError};

pub use handler::CompactChunkTaskHandler;
pub use io::{verify_live_run_frames, CompactionIo, CompactionIoError};
pub use plan::{
    plan_compaction, CompactionKind, CompactionPlan, CompactionTargetLayout, CompactionTargetSpec,
};

pub const COMPACT_CHUNK_TASK_VERSION: u16 = COMPACT_CHUNK_KIND_VERSION;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CompactionPhase {
    Discovered,
    Allocated,
    Durable,
    Published,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CompactionTaskV1 {
    pub chunk_id: ChunkId,
    pub operation_id: ChunkId,
    pub source_sequences: Vec<u16>,
    pub source_strips: Vec<ChunkStrip>,
    pub replacement_strips: Vec<ChunkStrip>,
    pub phase: CompactionPhase,
}

#[derive(Debug, thiserror::Error)]
pub enum CompactionError {
    #[error(transparent)]
    Store(#[from] TaskStoreError),
    #[error("invalid compaction payload: {0}")]
    Payload(String),
}

pub fn decode_payload(bytes: &[u8]) -> Result<CompactionTaskV1, CompactionError> {
    serde_json::from_slice(bytes).map_err(|err| CompactionError::Payload(err.to_string()))
}

pub fn encode_payload(payload: &CompactionTaskV1) -> Result<Vec<u8>, CompactionError> {
    serde_json::to_vec(payload).map_err(|err| CompactionError::Payload(err.to_string()))
}

/// Evaluates `chunk` against compaction policy (delegating placement checks to
/// `lifecycle`) and admits at most one `TASK_KIND_COMPACT_CHUNK` task keyed by
/// `chunk_id`.
#[allow(clippy::too_many_arguments)]
pub async fn admit_chunk_if_eligible(
    lifecycle: &LifecycleHandler,
    tasks: &TaskStore,
    chunk: &Chunk,
    default_ec_data: u32,
    default_ec_code: u32,
    config: &CompactionConfig,
    metrics: Option<&CompactionMetrics>,
    wake: Option<&tokio::sync::Notify>,
    now_ms: u64,
) -> Result<bool, CompactionError> {
    if !config.enabled {
        return Ok(false);
    }
    let Some(chunk_id) = chunk.id else {
        return Ok(false);
    };
    let snap = lifecycle.topology_snapshot();
    if plan_compaction(
        chunk,
        lifecycle.deployment_mode(),
        lifecycle.max_node_failures(),
        default_ec_data,
        default_ec_code,
        config,
        |strip_type, unit_count| lifecycle.can_place_strip(&snap, strip_type, unit_count),
    )
    .is_none()
    {
        return Ok(false);
    }
    let existing = tasks.get(&chunk_id, TASK_KIND_COMPACT_CHUNK, &chunk_id).await?;
    if existing.as_ref().is_some_and(|task| {
        matches!(
            task.state,
            ChunkTaskState::Pending | ChunkTaskState::Running | ChunkTaskState::RetryWait
        ) || (task.state == ChunkTaskState::Failed && task.source_revision == chunk.modify_ts)
    }) {
        return Ok(false);
    }
    let next_revision = existing
        .as_ref()
        .map_or(1, |task| task.revision.saturating_add(1));
    let claim_generation = existing.as_ref().map_or(0, |task| task.claim_generation);
    let operation_id = compaction_operation_id(chunk_id, next_revision);
    let payload = CompactionTaskV1 {
        chunk_id,
        operation_id,
        source_sequences: Vec::new(),
        source_strips: Vec::new(),
        replacement_strips: Vec::new(),
        phase: CompactionPhase::Discovered,
    };
    let next = ChunkTaskValue {
        schema_version: CHUNK_TASK_SCHEMA_VERSION,
        kind: TASK_KIND_COMPACT_CHUNK,
        kind_version: COMPACT_CHUNK_TASK_VERSION,
        partition_id: chunk_id,
        task_id: chunk_id,
        operation_id,
        state: ChunkTaskState::Pending,
        revision: next_revision,
        source_revision: chunk.modify_ts,
        attempt: 0,
        max_attempts: u32::MAX,
        estimated_queue_bytes: 0,
        claim_owner: 0,
        claim_generation,
        claim_deadline_ms: 0,
        eligible_at_ms: now_ms,
        created_at_ms: existing.as_ref().map_or(now_ms, |task| task.created_at_ms),
        updated_at_ms: now_ms,
        priority: 192,
        last_error_code: 0,
        last_error: String::new(),
        payload: encode_payload(&payload)?,
    };
    match tasks.write_transition(existing.as_ref(), &next).await {
        Ok(()) => {
            if let Some(metrics) = metrics {
                metrics.admit();
            }
            if let Some(wake) = wake {
                wake.notify_one();
            }
            Ok(true)
        }
        Err(TaskStoreError::Conflict) => Ok(false),
        Err(err) => Err(err.into()),
    }
}

/// Coordinates background admission of shared-chunk compaction tasks.
pub struct CompactionCoordinator {
    lifecycle: Arc<LifecycleHandler>,
    tasks: Arc<TaskStore>,
    config: CompactionConfig,
    default_ec_data: u32,
    default_ec_code: u32,
    metrics: Option<Arc<CompactionMetrics>>,
    wake: Option<Arc<tokio::sync::Notify>>,
}

impl CompactionCoordinator {
    #[must_use]
    pub fn new(
        lifecycle: Arc<LifecycleHandler>,
        tasks: Arc<TaskStore>,
        config: CompactionConfig,
        default_ec_data: u32,
        default_ec_code: u32,
    ) -> Self {
        Self {
            lifecycle,
            tasks,
            config,
            default_ec_data: default_ec_data.max(1),
            default_ec_code: default_ec_code.max(1),
            metrics: None,
            wake: None,
        }
    }

    #[must_use]
    pub fn with_metrics(mut self, metrics: Arc<CompactionMetrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    #[must_use]
    pub fn with_wake(mut self, wake: Arc<tokio::sync::Notify>) -> Self {
        self.wake = Some(wake);
        self
    }

    pub async fn admit_chunk(&self, chunk: &Chunk, now_ms: u64) -> Result<bool, CompactionError> {
        admit_chunk_if_eligible(
            &self.lifecycle,
            &self.tasks,
            chunk,
            self.default_ec_data,
            self.default_ec_code,
            &self.config,
            self.metrics.as_deref(),
            self.wake.as_deref(),
            now_ms,
        )
        .await
    }
}

pub(crate) fn compaction_operation_id(chunk_id: ChunkId, step: u64) -> ChunkId {
    let mut high = chunk_id.high ^ 0x434f_4d50_4143_5401 ^ step.rotate_left(17);
    let low = chunk_id
        .low
        .wrapping_add(step.wrapping_mul(0x9e37_79b9_7f4a_7c15));
    if high == 0 && low == 0 {
        high = 1;
    }
    ChunkId { high, low }
}

pub(crate) fn unix_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}
