// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Scheduling and running the cleanup task of a chunk.

use crowdb_protocol::chunk_task::{ChunkTaskState, TASK_KIND_CLEANUP_CHUNK};
use crowdb_protocol::chunkdb::rpc::{
    Chunk, ChunkState as ProtoChunkState, ChunkStrip, StripCleanupIntent, StripReservationState,
};
use crowdb_protocol::common::ChunkId;
use crowdb_protocol::diskdb::rpc::Segment;

use super::{extract_segments, unix_time_ms, CacheHint, LifecycleError, LifecycleHandler, LockPolicy};
use crate::storage::StoreError;
use crate::task::TaskStoreError;

/// How often scheduling starts over when an executor changes the task at the
/// same moment.
const SCHEDULE_ATTEMPTS: usize = 8;

impl LifecycleHandler {
    /// Retires segments of a chunk whose new record the caller is about to
    /// publish: schedules the cleanup task and adds the cleanup intent that
    /// keeps the segments allocated until their reuse time. The caller holds
    /// the chunk lock.
    pub(super) async fn retire_segments(
        &self,
        chunk_id: &ChunkId,
        chunk: &mut Chunk,
        operation_id: Option<ChunkId>,
        retired_segments: Vec<Segment>,
    ) -> Result<(), LifecycleError> {
        let not_before_ms = self.reuse_not_before_ms(unix_time_ms());
        self.schedule_cleanup(chunk_id, not_before_ms).await?;
        chunk.cleanup_intents.push(StripCleanupIntent {
            operation_id,
            retired_segments,
            not_before_ms,
        });
        Ok(())
    }

    /// Takes the strips of a sealed bitmap chunk whose every unit has been
    /// retired out of the layout. Their segments stay allocated until the
    /// reuse time, the logical offsets of the other strips and the capacity
    /// of the chunk stay as they are, and a chunk whose last strip leaves
    /// becomes Deleted in the same mutation. A strip a reservation group
    /// still names is left alone. Returns whether the layout changed; the
    /// caller holds the chunk lock and publishes the chunk afterwards.
    ///
    /// An Active chunk keeps its empty strips: the finalizer and the writer
    /// still walk its layout from the start.
    pub(super) async fn retire_empty_strips(
        &self,
        chunk_id: &ChunkId,
        chunk: &mut Chunk,
    ) -> Result<bool, LifecycleError> {
        if chunk.bitmap_unit_bytes == 0
            || chunk.state != ProtoChunkState::Sealed as i32
            || !chunk.strips.iter().any(strip_is_empty)
        {
            return Ok(false);
        }
        let mut reserved = std::collections::HashSet::new();
        for group in self.store.list_reservation_groups(chunk_id).await? {
            for (strip, state) in group.strips.iter().zip(&group.states) {
                if *state != StripReservationState::Cancelled as i32 {
                    reserved.insert(strip.strip_sequence);
                }
            }
        }
        let (empty, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut chunk.strips)
            .into_iter()
            .partition(|strip| strip_is_empty(strip) && !reserved.contains(&strip.strip_sequence));
        chunk.strips = kept;
        if empty.is_empty() {
            return Ok(false);
        }
        let segments = empty.iter().flat_map(extract_segments).collect();
        self.retire_segments(chunk_id, chunk, None, segments).await?;
        if chunk.strips.is_empty() {
            chunk.state = ProtoChunkState::Deleted as i32;
            chunk.capacity = 0;
        }
        Ok(true)
    }

    /// Makes sure the cleanup task of `chunk_id` runs no later than
    /// `not_before_ms`. The caller holds the chunk lock and publishes the
    /// cleanup intent afterwards, so no intent is durable without a task
    /// that will come for it; a task whose intent was never published finds
    /// nothing and completes.
    ///
    /// A task that is running is taken back and made due at once: the
    /// execution that holds it runs under the same chunk lock and may have
    /// decided, before this intent existed, that nothing is left.
    async fn schedule_cleanup(&self, chunk_id: &ChunkId, not_before_ms: u64) -> Result<(), LifecycleError> {
        let Some(tasks) = &self.placement_tasks else {
            return Ok(());
        };
        for _ in 0..SCHEDULE_ATTEMPTS {
            let now_ms = unix_time_ms();
            let current = tasks
                .get(chunk_id, TASK_KIND_CLEANUP_CHUNK, chunk_id)
                .await
                .map_err(|error| schedule_error(chunk_id, &error))?;
            let next = match &current {
                None => crate::cleanup::cleanup_task(*chunk_id, now_ms, not_before_ms),
                Some(task) => {
                    let (state, eligible_at_ms) = match task.state {
                        ChunkTaskState::Pending | ChunkTaskState::RetryWait
                            if task.eligible_at_ms <= not_before_ms =>
                        {
                            return Ok(());
                        }
                        ChunkTaskState::Pending | ChunkTaskState::RetryWait => (task.state, not_before_ms),
                        ChunkTaskState::Running => (ChunkTaskState::RetryWait, now_ms),
                        ChunkTaskState::Completed | ChunkTaskState::Failed | ChunkTaskState::Cancelled => {
                            (ChunkTaskState::Pending, not_before_ms)
                        }
                    };
                    let mut next = task.clone();
                    next.state = state;
                    next.revision = next.revision.saturating_add(1);
                    next.updated_at_ms = now_ms;
                    next.eligible_at_ms = eligible_at_ms;
                    next.claim_owner = 0;
                    next.claim_deadline_ms = 0;
                    next
                }
            };
            match tasks.write_transition(current.as_ref(), &next).await {
                Ok(()) => return Ok(()),
                Err(TaskStoreError::Conflict) => {}
                Err(error) => return Err(schedule_error(chunk_id, &error)),
            }
        }
        Err(LifecycleError::StateConflict)
    }

    /// Frees what the due cleanup intents of a chunk retired and returns the
    /// reuse time of the earliest intent that remains.
    ///
    /// # Errors
    /// Returns the lock, storage or `DiskDB` error that kept a due intent
    /// from being finished; the intent stays for the next run.
    pub async fn run_due_cleanup(&self, chunk_id: &ChunkId) -> Result<Option<u64>, LifecycleError> {
        self.check_range(chunk_id)?;
        let mut guard = if let Some(locks) = &self.locks {
            Some(
                locks
                    .acquire(chunk_id, &self.store, &LockPolicy::default(), CacheHint::Cache)
                    .await?,
            )
        } else {
            None
        };
        let mut chunk = match &guard {
            Some(current) => current
                .chunk()
                .unwrap_or_else(|| unreachable!("acquire guarantees chunk on Ok"))
                .clone(),
            None => self
                .store
                .get_chunk(chunk_id)
                .await
                .map_err(|error| match error {
                    StoreError::ChunkNotFound => LifecycleError::ChunkNotFound,
                    other => other.into(),
                })?,
        };
        self.finish_seal_cleanup(&mut chunk).await?;
        if let Some(guard) = &mut guard {
            guard.refresh(chunk.clone());
        }
        Ok(chunk
            .cleanup_intents
            .iter()
            .map(|intent| intent.not_before_ms)
            .min())
    }
}

/// A bitmap strip none of whose units is valid any more.
fn strip_is_empty(strip: &ChunkStrip) -> bool {
    !strip.usage_bitmap.is_empty() && strip.usage_bitmap.iter().all(|byte| *byte == 0)
}

fn schedule_error(chunk_id: &ChunkId, error: &TaskStoreError) -> LifecycleError {
    if matches!(error, TaskStoreError::Authority) {
        LifecycleError::NotMyRange {
            bucket: crate::range_guard::chunk_bucket(chunk_id),
        }
    } else {
        LifecycleError::Storage(StoreError::Kv(format!("cleanup task: {error}")))
    }
}
