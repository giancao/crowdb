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
use std::collections::HashSet;

/// How often scheduling starts over when an executor changes the task at the
/// same moment.
const SCHEDULE_ATTEMPTS: usize = 8;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum CleanupPass {
    Seal,
    Task,
    Recovery,
}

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
        self.schedule_cleanup(chunk_id).await?;
        chunk.cleanup_intents.push(StripCleanupIntent {
            operation_id,
            retired_segments,
            // The background worker starts the clock after observing this publication.
            not_before_ms: 0,
        });
        Ok(())
    }

    /// Retire empty, closed bitmap strips while retaining the logical extent of an active chunk.
    /// The caller owns the chunk lock and publishes the modified layout.
    pub(super) async fn retire_empty_strips(
        &self,
        chunk_id: &ChunkId,
        chunk: &mut Chunk,
        removing_groups: bool,
        finishing_group: Option<ChunkId>,
    ) -> Result<bool, LifecycleError> {
        let sealed = chunk.state == ProtoChunkState::Sealed as i32;
        if chunk.bitmap_unit_bytes == 0 || (!sealed && chunk.state != ProtoChunkState::Active as i32) {
            return Ok(false);
        }
        let closed = chunk.closed_strip_sequence;
        let cursor = chunk.acknowledged_cursor;
        let unit = chunk.bitmap_unit_bytes;
        let eligible = |strip: &ChunkStrip| {
            let closed_and_within_cursor = closed.is_some_and(|seq| strip.strip_sequence <= seq)
                && crowdb_protocol::chunk_bitmap::strip_logical_bytes(strip, unit)
                    .is_some_and(|(_, end)| end <= cursor);
            (sealed || closed_and_within_cursor)
                && strip_is_empty(strip)
                && crowdb_protocol::chunk_bitmap::is_well_formed(&strip.usage_bitmap, strip.capacity, unit)
                && crowdb_protocol::chunk_bitmap::is_compacted_strip_well_formed(strip, unit)
        };
        if chunk.strips.is_empty() && sealed && cursor > 0 && closed.is_some() {
            chunk.state = ProtoChunkState::Deleted as i32;
            chunk.capacity = 0;
            return Ok(true);
        }
        if !chunk.strips.iter().any(eligible) {
            return Ok(false);
        }
        let mut reserved = std::collections::HashSet::new();
        if !removing_groups {
            for group in self.store.list_reservation_groups(chunk_id).await? {
                if finishing_group.is_some() && finishing_group == group.group_id {
                    continue;
                }
                super::reservation::validate_group_shape(&group)?;
                for (strip, state) in group.strips.iter().zip(&group.states) {
                    if *state != StripReservationState::Cancelled as i32 {
                        reserved.insert(strip.strip_sequence);
                    }
                }
            }
        }
        let (empty, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut chunk.strips)
            .into_iter()
            .partition(|strip| eligible(strip) && !reserved.contains(&strip.strip_sequence));
        chunk.strips = kept;
        if empty.is_empty() {
            return Ok(false);
        }
        let segments = empty.iter().flat_map(extract_segments).collect();
        self.retire_segments(chunk_id, chunk, None, segments).await?;
        if sealed && chunk.strips.is_empty() {
            chunk.state = ProtoChunkState::Deleted as i32;
            chunk.capacity = 0;
        }
        Ok(true)
    }

    /// Makes the cleanup task eligible to observe the retirement.
    /// The caller holds the chunk lock and publishes the
    /// cleanup intent afterwards, so no intent is durable without a task
    /// that will come for it; a task whose intent was never published finds
    /// nothing and completes.
    ///
    /// A task that is running is taken back and made due at once: the
    /// execution that holds it runs under the same chunk lock and may have
    /// decided, before this intent existed, that nothing is left.
    async fn schedule_cleanup(&self, chunk_id: &ChunkId) -> Result<(), LifecycleError> {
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
                None => crate::cleanup::cleanup_task(*chunk_id, now_ms, now_ms),
                Some(task) => {
                    let (state, eligible_at_ms) = match task.state {
                        ChunkTaskState::Pending | ChunkTaskState::RetryWait
                            if task.eligible_at_ms <= now_ms =>
                        {
                            return Ok(());
                        }
                        ChunkTaskState::Pending | ChunkTaskState::RetryWait => (task.state, now_ms),
                        ChunkTaskState::Running => (ChunkTaskState::RetryWait, now_ms),
                        ChunkTaskState::Completed | ChunkTaskState::Failed | ChunkTaskState::Cancelled => {
                            (ChunkTaskState::Pending, now_ms)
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
                    .acquire_for_create(chunk_id, &LockPolicy::default(), CacheHint::Cache)
                    .await?,
            )
        } else {
            None
        };
        // The publisher may have lost its KV reply before refreshing the chunk cache.
        let mut chunk = self.query_chunk(chunk_id).await?;
        if let Err(error) = self
            .reconcile_cleanup_intents(&mut chunk, CleanupPass::Task)
            .await
        {
            if let Some(guard) = &guard {
                guard.invalidate();
            }
            return Err(error);
        }
        if let Some(guard) = &mut guard {
            guard.refresh(chunk.clone());
        }
        Ok(chunk
            .cleanup_intents
            .iter()
            .map(|intent| intent.not_before_ms)
            .min())
    }

    pub(super) async fn reconcile_cleanup_intents(
        &self,
        chunk: &mut Chunk,
        pass: CleanupPass,
    ) -> Result<bool, LifecycleError> {
        if chunk.cleanup_intents.is_empty() {
            return Ok(false);
        }
        let now = unix_time_ms();
        let mut changed = false;
        let current: HashSet<_> = chunk.strips.iter().flat_map(extract_segments).collect();
        let mut pending = Vec::new();
        for intent in &chunk.cleanup_intents {
            if intent.not_before_ms == 0 {
                let mut observed = intent.clone();
                if pass != CleanupPass::Seal {
                    observed.not_before_ms = self.reuse_not_before_ms(now);
                    changed = true;
                }
                pending.push(observed);
            } else if intent.not_before_ms > now {
                pending.push(intent.clone());
            } else {
                let retired = intent
                    .retired_segments
                    .iter()
                    .filter(|s| !current.contains(*s))
                    .copied()
                    .collect();
                if pass == CleanupPass::Recovery {
                    self.allocator
                        .pool()
                        .free_blocks_for_recovery(retired)
                        .await
                        .map_err(|e| super::recovery::recovery_error(&e, false))?;
                } else {
                    self.allocator
                        .pool()
                        .free_blocks(retired)
                        .await
                        .map_err(LifecycleError::Cleanup)?;
                }
                changed = true;
            }
        }
        if changed {
            chunk.cleanup_intents = pending;
            chunk.modify_ts = chunk.modify_ts.saturating_add(1);
            self.store.put_chunk(chunk).await?;
        }
        Ok(changed)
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
