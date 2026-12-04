// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Exact byte sealing and retirement of unused strips.

use super::{
    extract_segments, reservation, seal_written_strips, unix_time_ms, CacheHint, Chunk, ChunkId, ChunkState,
    LifecycleError, LifecycleHandler, LockPolicy, ProtoChunkState, Segment, StripReservationState,
};
use crowdb_protocol::chunkdb::rpc::{ChunkStrip, StripReservationGroup};
use std::collections::HashSet;
use tracing::info;

impl LifecycleHandler {
    /// Seal a chunk at its exact written byte boundary.
    pub async fn seal_chunk_bytes(
        &self,
        chunk_id: &ChunkId,
        seal_bytes: u64,
    ) -> Result<Chunk, LifecycleError> {
        self.seal_chunk_at_boundary(chunk_id, seal_bytes, None, &[]).await
    }

    /// Seal only the exact metadata snapshot whose physical bytes were observed.
    /// The caller must independently establish writer exclusion and IO completion.
    pub async fn seal_observed_chunk(
        &self,
        observed: &Chunk,
        seal_bytes: u64,
    ) -> Result<Chunk, LifecycleError> {
        self.seal_observed_replicas(observed, seal_bytes, &[]).await
    }

    pub(crate) async fn seal_observed_replicas(
        &self,
        observed: &Chunk,
        seal_bytes: u64,
        corrupt: &[Segment],
    ) -> Result<Chunk, LifecycleError> {
        let chunk_id = observed
            .id
            .as_ref()
            .ok_or_else(|| LifecycleError::InvalidRequest("observed chunk has no identity".into()))?;
        self.seal_chunk_at_boundary(chunk_id, seal_bytes, Some(observed), corrupt)
            .await
    }

    async fn seal_chunk_at_boundary(
        &self,
        chunk_id: &ChunkId,
        seal_bytes: u64,
        observed: Option<&Chunk>,
        corrupt: &[Segment],
    ) -> Result<Chunk, LifecycleError> {
        let seal_length = u32::try_from(seal_bytes.div_ceil(1024))
            .map_err(|_| LifecycleError::InvalidRequest("seal size exceeds capacity field".into()))?;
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
            Some(g) => g
                .chunk()
                .unwrap_or_else(|| unreachable!("acquire guarantees chunk on Ok"))
                .clone(),
            None => self.store.get_chunk(chunk_id).await?,
        };
        if observed.is_some_and(|observed| observed != &chunk) {
            return Err(LifecycleError::StateConflict);
        }
        let current_state = ChunkState::from_proto(chunk.state);
        if is_replayed_seal(&chunk, seal_bytes, seal_length) {
            // Metadata publication can outlive a failed block cleanup or reply.
            // Resume the exact seal without changing its durable byte boundary.
            self.finish_seal_cleanup(&mut chunk).await?;
            if let Some(ref mut g) = guard {
                g.refresh(chunk.clone());
            }
            return Ok(chunk);
        }
        current_state.check_can_seal()?;
        validate_seal_bounds(&chunk, seal_bytes, seal_length)?;

        self.mark_damaged_members(&mut chunk, corrupt).await?;
        let reservations = self.cancel_seal_reservations(chunk_id, &chunk).await?;

        let previously_closed = chunk.closed_strip_sequence;
        let now_ms = unix_time_ms();
        let (mut unused_segments, cleanup_operation, trimmed_capacity) =
            trim_sealed_strips(&mut chunk, chunk_id, seal_length);

        chunk.state = ProtoChunkState::Sealed as i32;
        chunk.modify_ts = chunk.modify_ts.saturating_add(1);
        chunk.sealed_length = seal_length;
        crowdb_protocol::chunk_bitmap::confirm_written(&mut chunk, seal_bytes);
        chunk.sealed_ts_ms = now_ms;
        chunk.capacity = chunk.capacity.saturating_sub(trimmed_capacity);
        for group in &reservations.attached {
            unused_segments.extend_from_slice(&group.parity_segments);
        }
        if !unused_segments.is_empty() {
            // The writer may have issued writes into the trimmed strips, so
            // they wait for the reuse time like any other retired segment.
            self.retire_segments(chunk_id, &mut chunk, cleanup_operation, unused_segments)
                .await?;
        }
        self.rollback_reserved_resources(&reservations.strips, reservations.parity, &reservations.groups)
            .await?;
        for group in &reservations.groups {
            if let Some(group_id) = group.group_id {
                self.store.delete_reservation_group(chunk_id, &group_id).await?;
            }
        }
        seal_written_strips(&mut chunk, seal_length, now_ms);
        close_acknowledged_strips(&mut chunk, now_ms);
        // Strips whose every unit was retired while the chunk was Active.
        self.retire_empty_strips(chunk_id, &mut chunk, true, None).await?;

        if reservations.attached.is_empty() {
            self.store.put_chunk(&chunk).await?;
        } else {
            let tasks = conversion_tasks(
                &self.store,
                &chunk,
                &reservations.attached,
                previously_closed,
                now_ms,
            )
            .await?;
            self.store
                .put_chunk_and_remove_groups(&chunk, &reservations.attached, &tasks)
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
        self.finish_seal_cleanup(&mut chunk).await?;
        if let Some(ref mut g) = guard {
            g.refresh(chunk.clone());
        }
        info!(chunk_id = ?chunk_id, seal_length, "chunk sealed");
        Ok(chunk)
    }

    async fn mark_damaged_members(
        &self,
        chunk: &mut Chunk,
        corrupt: &[Segment],
    ) -> Result<(), LifecycleError> {
        if !corrupt.is_empty() {
            self.allocator
                .pool()
                .mark_blocks_corrupt(corrupt.to_vec())
                .await
                .map_err(LifecycleError::Commit)?;
            for strip in &mut chunk.strips {
                for member in extract_segments(strip) {
                    if corrupt.contains(&member) && !strip.unavailable_segments.contains(&member) {
                        strip.unavailable_segments.push(member);
                    }
                }
            }
        }
        Ok(())
    }

    pub(super) async fn finish_seal_cleanup(&self, chunk: &mut Chunk) -> Result<(), LifecycleError> {
        let now_ms = unix_time_ms();
        let current_segments: HashSet<_> = chunk.strips.iter().flat_map(extract_segments).collect();
        let mut pending = Vec::new();
        for intent in &chunk.cleanup_intents {
            if intent.not_before_ms > now_ms {
                pending.push(intent.clone());
                continue;
            }
            let retired = intent
                .retired_segments
                .iter()
                .filter(|segment| !current_segments.contains(segment))
                .copied()
                .collect();
            self.allocator
                .pool()
                .free_blocks(retired)
                .await
                .map_err(LifecycleError::Cleanup)?;
        }
        if pending.len() != chunk.cleanup_intents.len() {
            chunk.cleanup_intents = pending;
            chunk.modify_ts = chunk.modify_ts.saturating_add(1);
            self.store.put_chunk(chunk).await?;
        }
        Ok(())
    }

    pub(super) async fn cancel_seal_reservations(
        &self,
        chunk_id: &ChunkId,
        chunk: &Chunk,
    ) -> Result<SealReservations, LifecycleError> {
        let reservation_groups = self.store.list_reservation_groups(chunk_id).await?;
        if reservation_groups
            .iter()
            .any(|group| group.states.contains(&(StripReservationState::Consumed as i32)))
        {
            return Err(LifecycleError::StateConflict);
        }
        let mut reserved_strips = Vec::new();
        let mut reserved_parity = Vec::new();
        let mut reserved_parity_groups = Vec::new();
        let mut attached = Vec::new();
        for mut group in reservation_groups {
            reservation::validate_group_shape(&group)?;
            if reservation::attached_conversion(chunk, &group) {
                attached.push(group);
                continue;
            }
            reserved_parity.extend_from_slice(&group.parity_segments);
            for (index, state) in group.states.iter_mut().enumerate() {
                if *state == StripReservationState::Reserved as i32 {
                    *state = StripReservationState::Cancelled as i32;
                    reserved_strips.push(group.strips[index].clone());
                } else if *state == StripReservationState::Cancelled as i32 {
                    reserved_strips.push(group.strips[index].clone());
                }
            }
            self.store.put_reservation_group(&group).await?;
            reserved_parity_groups.push(group);
        }

        Ok(SealReservations {
            strips: reserved_strips,
            parity: reserved_parity,
            groups: reserved_parity_groups,
            attached,
        })
    }
}

pub(super) struct SealReservations {
    pub(super) attached: Vec<StripReservationGroup>,
    pub(super) strips: Vec<ChunkStrip>,
    pub(super) parity: Vec<Segment>,
    pub(super) groups: Vec<StripReservationGroup>,
}

async fn conversion_tasks(
    store: &crate::storage::ChunkStore,
    chunk: &Chunk,
    groups: &[StripReservationGroup],
    previously_closed: Option<u32>,
    now_ms: u64,
) -> Result<Vec<crowdb_protocol::chunk_task::ChunkTaskValue>, LifecycleError> {
    let mut tasks = Vec::new();
    for group in groups {
        let Some(first) = group.strips.first() else {
            continue;
        };
        let Some(start) = chunk
            .strips
            .iter()
            .position(|strip| strip.strip_sequence == first.strip_sequence)
        else {
            continue;
        };
        let Some(strips) = chunk.strips.get(start..start + group.strips.len()) else {
            continue;
        };
        let last = strips.last().expect("nonempty group");
        if !strips.iter().zip(&group.strips).all(|(strip, reserved)| {
            strip.strip_sequence == reserved.strip_sequence
                && matches!(
                    strip.strip,
                    Some(crowdb_protocol::chunkdb::rpc::Strip::MirrorStrip(_))
                )
        }) || (u64::from(last.chunk_offset) + u64::from(last.capacity)) * 1024 > chunk.acknowledged_cursor
        {
            continue;
        }
        let task = crate::conversion::pending_conversion(
            chunk,
            start,
            strips,
            group.data_num,
            group.code_num,
            now_ms,
        )
        .map_err(|error| LifecycleError::InvalidRequest(error.to_string()))?;
        if previously_closed.is_some_and(|closed| closed >= last.strip_sequence) {
            // An older writer could already have exposed this group to the conversion scanner.
            // Use its canonical task CAS so a live claim can never be replaced by Pending.
            store.admit_previously_closed_conversion(&task).await?;
        } else {
            tasks.push(task);
        }
    }
    Ok(tasks)
}

fn trim_sealed_strips(
    chunk: &mut Chunk,
    chunk_id: &ChunkId,
    seal_length: u32,
) -> (Vec<Segment>, Option<ChunkId>, u32) {
    let first_unused = chunk
        .strips
        .iter()
        .position(|strip| strip.chunk_offset >= seal_length)
        .unwrap_or(chunk.strips.len());
    let unused_strips = chunk.strips.split_off(first_unused);
    let unused_segments: Vec<_> = unused_strips.iter().flat_map(extract_segments).collect();
    let operation = (!unused_segments.is_empty()).then_some(ChunkId {
        high: chunk_id.high ^ chunk.modify_ts,
        low: chunk_id.low ^ u64::from(seal_length),
    });
    let trimmed_capacity = unused_strips.iter().map(|strip| strip.capacity).sum();
    (unused_segments, operation, trimmed_capacity)
}

fn validate_seal_bounds(chunk: &Chunk, seal_bytes: u64, seal_length: u32) -> Result<(), LifecycleError> {
    // The persisted cursor is the length readers were already told is valid,
    // and a reader may be using it on a chunk nobody has sealed yet. A seal
    // never goes below it, whatever the chunk type and whoever asks.
    if seal_bytes < chunk.acknowledged_cursor {
        return Err(LifecycleError::InvalidRequest(format!(
            "seal boundary {seal_bytes} precedes persisted cursor {}",
            chunk.acknowledged_cursor
        )));
    }
    if seal_length > chunk.capacity {
        return Err(LifecycleError::InvalidRequest(format!(
            "seal_length {seal_length} exceeds chunk capacity {}",
            chunk.capacity
        )));
    }

    Ok(())
}

fn close_acknowledged_strips(chunk: &mut Chunk, now_ms: u64) {
    if chunk.writer_epoch == 0 || chunk.acknowledged_cursor == 0 {
        return;
    }
    let cursor = chunk.acknowledged_cursor;
    let mut last_closed = chunk.closed_strip_sequence;
    for strip in &mut chunk.strips {
        let start = u64::from(strip.chunk_offset) * 1024;
        if cursor <= start {
            break;
        }
        let end = u64::from(strip.chunk_offset.saturating_add(strip.capacity)) * 1024;
        let length = cursor.min(end).saturating_sub(start);
        strip.sealed_length = u32::try_from(length.div_ceil(1024)).unwrap_or(u32::MAX);
        strip.sealed_ts_ms = now_ms;
        last_closed = last_closed.max(Some(strip.strip_sequence));
        if cursor < end {
            break;
        }
    }
    chunk.closed_strip_sequence = last_closed;
}

fn is_replayed_seal(chunk: &Chunk, seal_bytes: u64, seal_length: u32) -> bool {
    let current_state = ChunkState::from_proto(chunk.state);
    (current_state == ChunkState::Sealed
        || (current_state == ChunkState::Deleted
            && chunk.bitmap_unit_bytes != 0
            && chunk.sealed_ts_ms != 0
            && chunk.sealed_length == seal_length))
        && chunk.acknowledged_cursor == seal_bytes
}
