// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Physical deletion and fixed allocation identity fencing.
use super::{
    extract_segments, info, unix_time_ms, CacheHint, Chunk, ChunkGuard, ChunkId, ChunkState, LifecycleError,
    LifecycleHandler, LockPolicy, ProtoChunkState, StoreError,
};

impl LifecycleHandler {
    /// Delete a chunk — marks deleted and frees segments.
    /// Repeated deletion returns the existing tombstone so retries are idempotent.
    pub async fn delete_chunk(&self, chunk_id: &ChunkId) -> Result<Chunk, LifecycleError> {
        self.delete_chunk_fenced(chunk_id, false).await
    }

    /// Fence a fixed identity even when its allocation request has not arrived.
    pub async fn delete_chunk_fenced(
        &self,
        chunk_id: &ChunkId,
        fence_missing: bool,
    ) -> Result<Chunk, LifecycleError> {
        self.check_range(chunk_id)?;
        if fence_missing && !matches!(chunk_id.high >> 56, 2 | 3) {
            return Err(LifecycleError::InvalidRequest(
                "allocation fencing requires a tree chunk identity".into(),
            ));
        }
        let mut guard = if let Some(locks) = &self.locks {
            Some(if fence_missing {
                locks
                    .acquire_for_create(chunk_id, &LockPolicy::default(), CacheHint::Cache)
                    .await?
            } else {
                locks
                    .acquire(chunk_id, &self.store, &LockPolicy::default(), CacheHint::Cache)
                    .await?
            })
        } else {
            None
        };

        let chunk = if fence_missing {
            match self.store.get_chunk(chunk_id).await {
                Ok(chunk) => chunk,
                Err(StoreError::ChunkNotFound) => {
                    let chunk = Chunk {
                        id: Some(*chunk_id),
                        modify_ts: 1,
                        state: ProtoChunkState::Deleted as i32,
                        create_ts_ms: unix_time_ms(),
                        chunk_type: if chunk_id.high >> 56 == 2 { 2 } else { 3 },
                        ..Default::default()
                    };
                    self.store.put_chunk(&chunk).await?;
                    if let Some(ref mut guard) = guard {
                        guard.refresh(chunk.clone());
                    }
                    return Ok(chunk);
                }
                Err(error) => return Err(error.into()),
            }
        } else {
            match &guard {
                Some(guard) => guard
                    .chunk()
                    .unwrap_or_else(|| unreachable!("acquire guarantees a chunk"))
                    .clone(),
                None => self.store.get_chunk(chunk_id).await?,
            }
        };
        self.finish_deletion(chunk_id, chunk, guard).await
    }

    async fn finish_deletion(
        &self,
        chunk_id: &ChunkId,
        mut chunk: Chunk,
        mut guard: Option<ChunkGuard>,
    ) -> Result<Chunk, LifecycleError> {
        let current_state = ChunkState::from_proto(chunk.state);
        if current_state == ChunkState::Deleted {
            return Ok(chunk);
        }

        current_state.check_can_delete()?;

        let reservations = self.cancel_seal_reservations(chunk_id, &chunk).await?;
        self.rollback_reserved_resources(&reservations.strips, reservations.parity, &reservations.groups)
            .await?;
        for group in &reservations.groups {
            if let Some(id) = group.group_id {
                self.store.delete_reservation_group(chunk_id, &id).await?;
            }
        }

        // One mutation makes the chunk Deleted, takes every strip out of it
        // and leaves the segments in a cleanup intent. They stay allocated
        // until a write issued for the chunk can no longer be admitted, and
        // the cleanup task of the chunk frees them then.
        let mut all_segments: Vec<_> = chunk.strips.iter().flat_map(extract_segments).collect();
        for group in &reservations.attached {
            all_segments.extend_from_slice(&group.parity_segments);
        }
        chunk.state = ProtoChunkState::Deleted as i32;
        chunk.strips.clear();
        chunk.capacity = 0;
        if !all_segments.is_empty() {
            self.retire_segments(chunk_id, &mut chunk, None, all_segments)
                .await?;
        }
        chunk.modify_ts = chunk.modify_ts.saturating_add(1);
        if reservations.attached.is_empty() {
            self.store.put_chunk(&chunk).await?;
        } else {
            self.store
                .put_chunk_and_remove_groups(&chunk, &reservations.attached, &[])
                .await
                .map_err(|error| {
                    if let Some(guard) = &guard {
                        guard.invalidate();
                    }
                    error
                })?;
            for group in &reservations.attached {
                self.release_reservation_parity_usage(group);
            }
        }
        if let Some(ref mut g) = guard {
            g.refresh(chunk.clone());
        }
        info!(chunk_id = ?chunk_id, "chunk deleted");
        Ok(chunk)
    }
}
