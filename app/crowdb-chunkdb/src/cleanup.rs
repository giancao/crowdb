// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The cleanup task of a chunk: it frees what the chunk's cleanup intents
//! retired once their reuse time has come.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use crowdb_protocol::chunk_task::{
    ChunkTaskState, ChunkTaskValue, CHUNK_TASK_SCHEMA_VERSION, CLEANUP_CHUNK_KIND_VERSION,
    TASK_KIND_CLEANUP_CHUNK,
};
use crowdb_protocol::common::ChunkId;

use crate::lifecycle::{LifecycleError, LifecycleHandler};
use crate::task::executor::TaskFuture;
use crate::task::{TaskHandler, TaskOutcome};

/// Error code of the outcome that sends the task back until the next cleanup
/// intent is due. It is not a failure, and it is not 1, the code a task
/// carries when its claim expired without a recorded outcome.
pub const WAITING_FOR_REUSE_TIME: u16 = 2;
/// Error code of a cleanup that could not free what was due.
pub const CLEANUP_FAILED: u16 = 3;

/// The cleanup task of `chunk_id`, due at `eligible_at_ms`.
#[must_use]
pub fn cleanup_task(chunk_id: ChunkId, now_ms: u64, eligible_at_ms: u64) -> ChunkTaskValue {
    ChunkTaskValue {
        schema_version: CHUNK_TASK_SCHEMA_VERSION,
        task_id: chunk_id,
        partition_id: chunk_id,
        kind: TASK_KIND_CLEANUP_CHUNK,
        kind_version: CLEANUP_CHUNK_KIND_VERSION,
        state: ChunkTaskState::Pending,
        // Below the tasks that restore redundancy or placement.
        priority: u8::MAX - 2,
        revision: 1,
        operation_id: chunk_id,
        source_revision: 0,
        created_at_ms: now_ms,
        updated_at_ms: now_ms,
        eligible_at_ms,
        attempt: 0,
        max_attempts: u32::MAX,
        estimated_queue_bytes: 0,
        claim_owner: 0,
        claim_generation: 0,
        claim_deadline_ms: 0,
        last_error_code: 0,
        last_error: String::new(),
        payload: Vec::new(),
    }
}

/// Frees the blocks of the due cleanup intents of one chunk and sends the
/// task back until the next intent is due.
pub struct CleanupChunkTaskHandler {
    lifecycle: Arc<LifecycleHandler>,
}

impl CleanupChunkTaskHandler {
    #[must_use]
    pub fn new(lifecycle: Arc<LifecycleHandler>) -> Self {
        Self { lifecycle }
    }

    async fn cleanup(&self, task: &ChunkTaskValue) -> TaskOutcome {
        match self.lifecycle.run_due_cleanup(&task.partition_id).await {
            Ok(None) | Err(LifecycleError::ChunkNotFound) => TaskOutcome::Complete,
            Ok(Some(next_due_ms)) => TaskOutcome::Retry {
                delay_ms: next_due_ms.saturating_sub(now_ms()).max(1),
                error_code: WAITING_FOR_REUSE_TIME,
                error: "waiting for the reuse time of a cleanup intent".into(),
            },
            Err(error) => TaskOutcome::Retry {
                delay_ms: 1_000,
                error_code: CLEANUP_FAILED,
                error: error.to_string(),
            },
        }
    }
}

impl TaskHandler for CleanupChunkTaskHandler {
    fn kind(&self) -> u16 {
        TASK_KIND_CLEANUP_CHUNK
    }

    fn supports_version(&self, version: u16) -> bool {
        version == CLEANUP_CHUNK_KIND_VERSION
    }

    fn execute<'a>(&'a self, task: &'a ChunkTaskValue) -> TaskFuture<'a> {
        Box::pin(self.cleanup(task))
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| {
            u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
        })
}
