// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Lifecycle allocation, atomic publication, safe rollback, and concurrent
//! range-delete merging for sealed shared-chunk compaction.

use std::collections::HashSet;

use crowdb_protocol::chunk_bitmap;
use crowdb_protocol::chunkdb::rpc::{Chunk, ChunkState, ChunkStrip, ChunkType};
use crowdb_protocol::common::ChunkId;
use crowdb_protocol::diskdb::rpc::Segment;

use super::super::replacement::validate_compacted_replacement;
use super::{
    extract_segments, info, CacheHint, LifecycleError, LifecycleHandler, LockPolicy, StripAllocType,
};
use crate::compaction::{CompactionTargetLayout, CompactionTargetSpec};

impl LifecycleHandler {
    #[must_use]
    pub fn deployment_mode(&self) -> Option<crate::chunkdb_config::DeploymentMode> {
        self.deployment_mode
    }

    #[must_use]
    pub fn max_node_failures(&self) -> u32 {
        self.max_node_failures
    }

    /// Check whether `strip_type` can be placed on `snap` under ChunkDB's
    /// authoritative placement constraints without allocating blocks.
    #[must_use]
    pub fn can_place_strip(
        &self,
        snap: &crate::topology::TopologySnapshot,
        strip_type: StripAllocType,
        unit_count: u32,
    ) -> bool {
        self.allocator
            .can_place(snap, strip_type, unit_count, &self.placement_constraints())
    }

    /// Atomically mark one or more silently corrupted segments on an untouched
    /// strip as unavailable under the chunk lock (validating state and
    /// membership before quarantining in DiskDB) and bump `chunk.modify_ts` so
    /// `RepairStrip` never reads an unmarked corrupt peer.
    pub async fn report_corrupt_strip_segments(
        &self,
        chunk_id: &ChunkId,
        strip_sequence: u16,
        segments: &[Segment],
    ) -> Result<Chunk, LifecycleError> {
        self.check_range(chunk_id)?;
        if segments.is_empty() {
            return self.store.get_chunk(chunk_id).await.map_err(Into::into);
        }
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
            None => self.store.get_chunk(chunk_id).await?,
        };
        if chunk.state != ChunkState::Active as i32 && chunk.state != ChunkState::Sealed as i32 {
            return Ok(chunk);
        }
        let Some(strip) = chunk
            .strips
            .iter_mut()
            .find(|strip| strip.strip_sequence == strip_sequence)
        else {
            return Ok(chunk);
        };
        let members = extract_segments(strip);
        let mut to_mark = Vec::new();
        for &seg in segments {
            if members.contains(&seg) && !strip.unavailable_segments.contains(&seg) && !to_mark.contains(&seg)
            {
                to_mark.push(seg);
            }
        }
        if to_mark.is_empty() {
            return Ok(chunk);
        }
        if let Err(err) = self.allocator.pool().mark_blocks_corrupt(to_mark.clone()).await {
            tracing::warn!(chunk_id = ?chunk_id, strip_sequence, %err, "mark_blocks_corrupt RPC failed");
        }
        strip.unavailable_segments.extend(to_mark);
        strip.unavailable_segments.sort_by_key(|seg| {
            let disk = seg.disk_id.unwrap_or_default();
            (
                disk.high,
                disk.low,
                seg.zone_index,
                seg.unit_offset,
                seg.unit_count,
            )
        });
        chunk.modify_ts = chunk.modify_ts.saturating_add(1);
        self.store.put_chunk(&chunk).await.map_err(|error| {
            if let Some(guard) = &guard {
                guard.invalidate();
            }
            error
        })?;
        if let Some(current) = &mut guard {
            current.refresh(chunk.clone());
        }
        Ok(chunk)
    }

    /// Return whether `chunk_id` has a `Failed` compaction task fenced on
    /// `modify_ts`.
    pub async fn has_fenced_failed_compaction(&self, chunk_id: &ChunkId, modify_ts: u64) -> bool {
        let Some(tasks) = &self.placement_tasks else {
            return false;
        };
        tasks
            .get(
                chunk_id,
                crowdb_protocol::chunk_task::TASK_KIND_COMPACT_CHUNK,
                chunk_id,
            )
            .await
            .ok()
            .flatten()
            .is_some_and(|task| {
                task.state == crowdb_protocol::chunk_task::ChunkTaskState::Failed
                    && task.source_revision == modify_ts
            })
    }

    /// Advance `chunk.modify_ts` by one under the chunk lock only if the chunk
    /// is still `Sealed` at `expected_modify_ts`, lifting any `Failed`
    /// compaction fence without mutating `Deleted` tombstones or `Active`
    /// writer fences.
    pub async fn touch_chunk_modify_ts(
        &self,
        chunk_id: &ChunkId,
        expected_modify_ts: u64,
    ) -> Result<Chunk, LifecycleError> {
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
            None => self.store.get_chunk(chunk_id).await?,
        };
        if chunk.state != ChunkState::Sealed as i32 || chunk.modify_ts != expected_modify_ts {
            return Ok(chunk);
        }
        chunk.modify_ts = chunk.modify_ts.saturating_add(1);
        self.store.put_chunk(&chunk).await.map_err(|error| {
            if let Some(guard) = &guard {
                guard.invalidate();
            }
            error
        })?;
        if let Some(current) = &mut guard {
            current.refresh(chunk.clone());
        }
        Ok(chunk)
    }

    /// Allocate fresh target segments for a compaction plan using ChunkDB's
    /// standard placement selector and allocator without relaxing protection.
    pub async fn allocate_compaction_strips(
        &self,
        chunk_id: &ChunkId,
        bitmap_unit_bytes: u32,
        expected_unit_kb: u32,
        start_sequence: u16,
        targets: &[CompactionTargetSpec],
    ) -> Result<Vec<ChunkStrip>, LifecycleError> {
        self.check_range(chunk_id)?;
        if targets.is_empty() || bitmap_unit_bytes == 0 || bitmap_unit_bytes % 1024 != 0 {
            return Err(LifecycleError::InvalidRequest(
                "compaction target allocation requires non-empty targets and bitmap unit".into(),
            ));
        }
        let snap = self.topology.snapshot();
        if expected_unit_kb != 0 && snap.unit_size_bytes() / 1024 != expected_unit_kb {
            return Err(LifecycleError::InvalidRequest(
                "compaction strip unit size differs from current topology".into(),
            ));
        }
        let constraints = self.placement_constraints();
        let mut strips = Vec::with_capacity(targets.len());
        let mut sequence = start_sequence;
        let now_ms = super::unix_time_ms();

        for target in targets {
            if sequence == u16::MAX {
                let _ = self.allocator.rollback_strips(&strips).await;
                return Err(LifecycleError::InvalidRequest(
                    "strip sequence space exhausted during compaction".into(),
                ));
            }
            let alloc_type = match target.layout {
                CompactionTargetLayout::Ec { data_num, code_num } => StripAllocType::Ec {
                    data_num: data_num as usize,
                    code_num: code_num as usize,
                },
                CompactionTargetLayout::Mirror { copy_count } => StripAllocType::Mirror {
                    copy_count: copy_count as usize,
                },
            };
            let allocated = self
                .allocator
                .allocate_strip(
                    &snap,
                    chunk_id,
                    alloc_type,
                    target.unit_count,
                    sequence,
                    &constraints,
                )
                .await;
            let mut strip = match allocated {
                Ok(strip) => strip,
                Err(err) => {
                    let _ = self.allocator.rollback_strips(&strips).await;
                    return Err(err.into());
                }
            };
            if let Err(err) = init_compacted_target_strip(&mut strip, target, bitmap_unit_bytes, now_ms) {
                let _ = self.allocator.rollback_strips(&strips).await;
                let _ = self.allocator.rollback_strips(&[strip]).await;
                return Err(err);
            }
            strips.push(strip);
            sequence = sequence.saturating_add(1);
        }
        Ok(strips)
    }

    /// Safely release unpublished tentative compaction strips after checking
    /// under the chunk lock that none are referenced in `strips` or
    /// `cleanup_intents`.
    pub async fn rollback_compaction_strips(
        &self,
        chunk_id: &ChunkId,
        strips: &[ChunkStrip],
    ) -> Result<(), LifecycleError> {
        if strips.is_empty() {
            return Ok(());
        }
        self.check_range(chunk_id)?;
        let segments: Vec<_> = strips.iter().flat_map(extract_segments).collect();
        if segments.is_empty() {
            return Ok(());
        }
        if segments
            .iter()
            .any(|segment| segment.owner_chunk.as_ref() != Some(chunk_id))
        {
            return Err(LifecycleError::InvalidRequest(
                "compaction rollback segments do not belong to chunk".into(),
            ));
        }
        let _guard = if let Some(locks) = &self.locks {
            Some(
                locks
                    .acquire(chunk_id, &self.store, &LockPolicy::default(), CacheHint::NoCache)
                    .await?,
            )
        } else {
            None
        };
        if let Ok(chunk) = self.store.get_chunk(chunk_id).await {
            if segments_referenced_in_chunk(&chunk, &segments) {
                return Err(LifecycleError::StateConflict);
            }
        }
        self.allocator
            .pool()
            .free_blocks(segments)
            .await
            .map_err(LifecycleError::Cleanup)
    }

    /// Confirm newly published compaction target segments in DiskDB.
    pub async fn confirm_compaction_segments(&self, strips: &[ChunkStrip]) -> Result<(), LifecycleError> {
        let segments: Vec<_> = strips.iter().flat_map(extract_segments).collect();
        if segments.is_empty() {
            return Ok(());
        }
        self.confirm_tentative_segments(segments).await
    }

    /// Report silently corrupted source segments discovered during compaction
    /// verification so DiskDB quarantines them.
    pub async fn mark_corrupt_segments(&self, segments: Vec<Segment>) -> Result<(), String> {
        if segments.is_empty() {
            return Ok(());
        }
        self.allocator.pool().mark_blocks_corrupt(segments).await
    }

    /// Atomically publish compacted strips, merging any concurrent
    /// `DeleteChunkRange` clears that landed while compaction was in flight.
    /// Tentative target segments are confirmed only after Paxos-KV commits.
    pub async fn publish_compacted_strip_range(
        &self,
        chunk_id: &ChunkId,
        source_sequences: &[u16],
        source_snapshot: &[ChunkStrip],
        replacement_strips: &[ChunkStrip],
        operation_id: ChunkId,
    ) -> Result<Chunk, LifecycleError> {
        self.check_range(chunk_id)?;
        if source_sequences.is_empty()
            || source_sequences.len() != source_snapshot.len()
            || replacement_strips.is_empty()
        {
            return Err(LifecycleError::InvalidRequest(
                "compaction publication requires matching non-empty strip sets".into(),
            ));
        }
        self.validate_replacement_layouts(replacement_strips)?;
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
            None => self.store.get_chunk(chunk_id).await?,
        };
        let new_segments_vec: Vec<_> = replacement_strips.iter().flat_map(extract_segments).collect();
        if chunk.last_strip_replacement == Some(operation_id)
            || segments_referenced_in_chunk(&chunk, &new_segments_vec)
        {
            drop(guard);
            let _ = self.confirm_tentative_segments(new_segments_vec).await;
            return Ok(chunk);
        }
        if chunk.state != ChunkState::Sealed as i32
            || chunk.bitmap_unit_bytes == 0
            || !ChunkType::try_from(chunk.chunk_type).is_ok_and(ChunkType::is_shared_object)
        {
            return Err(LifecycleError::StateConflict);
        }
        let unit_bytes = chunk.bitmap_unit_bytes;
        let Some((start, end)) = locate_contiguous_sequences(&chunk, source_sequences) else {
            return Err(LifecycleError::StateConflict);
        };
        let current_source = &chunk.strips[start..end];
        if !chunk_bitmap::same_layout(current_source, source_snapshot) {
            return Err(LifecycleError::StateConflict);
        }
        validate_compacted_replacement(current_source, replacement_strips, chunk_id, unit_bytes)?;
        let next_strip_sequence = validate_compacted_sequences(&chunk, replacement_strips)?;

        let planned_live = collect_live_set(source_snapshot, unit_bytes)?;
        let current_live = collect_live_set(current_source, unit_bytes)?;
        if !current_live.is_subset(&planned_live) {
            return Err(LifecycleError::StateConflict);
        }

        let old_segments: HashSet<_> = current_source.iter().flat_map(extract_segments).collect();
        let new_segments: HashSet<_> = new_segments_vec.iter().copied().collect();
        let new_only: Vec<_> = new_segments.difference(&old_segments).copied().collect();
        let old_only: Vec<_> = old_segments.difference(&new_segments).copied().collect();

        let mut replacement = replacement_strips.to_vec();
        apply_concurrent_clears(&mut replacement, unit_bytes, &planned_live, &current_live)?;

        chunk.strips.splice(start..end, replacement);
        chunk.next_strip_sequence = next_strip_sequence;
        chunk.modify_ts = chunk.modify_ts.saturating_add(1);
        chunk.last_strip_replacement = Some(operation_id);
        if !old_only.is_empty() {
            self.retire_segments(chunk_id, &mut chunk, Some(operation_id), old_only)
                .await?;
        }
        self.retire_empty_strips(chunk_id, &mut chunk, false, None)
            .await?;
        self.store.put_chunk(&chunk).await.map_err(|error| {
            if let Some(guard) = &guard {
                guard.invalidate();
            }
            error
        })?;
        if let Some(current) = &mut guard {
            current.refresh(chunk.clone());
        }
        drop(guard);
        // Confirm target segments after KV publication; any transient error is
        // harmless because published strips are already Referenced in ChunkInfo
        // and SegmentOwnerResolver protects them until confirmation succeeds.
        if let Err(error) = self.confirm_tentative_segments(new_only).await {
            tracing::warn!(chunk_id = ?chunk_id, %error, "post-publish compaction segment confirmation deferred");
        }
        info!(chunk_id = ?chunk_id, replaced = source_sequences.len(), "shared chunk strips compacted");
        Ok(chunk)
    }
}

fn init_compacted_target_strip(
    strip: &mut ChunkStrip,
    target: &CompactionTargetSpec,
    bitmap_unit_bytes: u32,
    now_ms: u64,
) -> Result<(), LifecycleError> {
    let Some((chunk_offset_kb, logical_unit_count, stored_bitmap)) =
        chunk_bitmap::build_stored_bitmap(&target.logical_units, bitmap_unit_bytes)
    else {
        return Err(LifecycleError::InvalidRequest(
            "invalid logical units for compacted target".into(),
        ));
    };
    let stored_units = u32::try_from(target.logical_units.len())
        .map_err(|_| LifecycleError::InvalidRequest("compacted target unit count overflows u32".into()))?;
    let Some(cap_units) = chunk_bitmap::bit_count(strip.capacity, bitmap_unit_bytes) else {
        return Err(LifecycleError::InvalidRequest(
            "compacted target capacity is misaligned to bitmap unit".into(),
        ));
    };
    if stored_units == 0 || stored_units > cap_units {
        return Err(LifecycleError::InvalidRequest(
            "compacted target stored units exceed strip capacity".into(),
        ));
    }
    let Some(mut usage_bitmap) = chunk_bitmap::zeroed(strip.capacity, bitmap_unit_bytes) else {
        return Err(LifecycleError::InvalidRequest(
            "compacted target capacity cannot build usage bitmap".into(),
        ));
    };
    for phys_bit in 0..stored_units {
        usage_bitmap[(phys_bit / 8) as usize] |= 1_u8 << (phys_bit % 8);
    }
    strip.chunk_offset = chunk_offset_kb;
    strip.logical_unit_count = logical_unit_count;
    strip.stored_bitmap = stored_bitmap;
    strip.usage_bitmap = usage_bitmap;
    strip.sealed_length = stored_units.saturating_mul(bitmap_unit_bytes / 1024);
    strip.sealed_ts_ms = now_ms;
    Ok(())
}

pub(crate) fn segments_referenced_in_chunk(chunk: &Chunk, segments: &[Segment]) -> bool {
    if segments.is_empty() {
        return false;
    }
    let live: HashSet<_> = chunk.strips.iter().flat_map(extract_segments).collect();
    if segments.iter().any(|segment| live.contains(segment)) {
        return true;
    }
    chunk
        .cleanup_intents
        .iter()
        .any(|intent| segments.iter().any(|seg| intent.retired_segments.contains(seg)))
}

fn locate_contiguous_sequences(chunk: &Chunk, sequences: &[u16]) -> Option<(usize, usize)> {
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

fn validate_compacted_sequences(chunk: &Chunk, replacement: &[ChunkStrip]) -> Result<u16, LifecycleError> {
    let mut next = chunk.next_strip_sequence;
    for (idx, strip) in replacement.iter().enumerate() {
        if strip.strip_sequence == u16::MAX
            || strip.strip_sequence < chunk.next_strip_sequence
            || (idx > 0 && strip.strip_sequence <= replacement[idx - 1].strip_sequence)
        {
            return Err(LifecycleError::StateConflict);
        }
        next = strip
            .strip_sequence
            .checked_add(1)
            .map(|candidate| next.max(candidate))
            .ok_or_else(|| {
                LifecycleError::InvalidRequest("compaction strip sequence space exhausted".into())
            })?;
    }
    Ok(next)
}

fn collect_live_set(strips: &[ChunkStrip], unit_bytes: u32) -> Result<HashSet<u32>, LifecycleError> {
    let mut set = HashSet::new();
    for strip in strips {
        let units = chunk_bitmap::strip_live_logical_units(strip, unit_bytes).ok_or_else(|| {
            LifecycleError::InvalidRequest("source strip has malformed bitmap during compaction".into())
        })?;
        set.extend(units);
    }
    Ok(set)
}

fn apply_concurrent_clears(
    replacement: &mut [ChunkStrip],
    unit_bytes: u32,
    planned_live: &HashSet<u32>,
    current_live: &HashSet<u32>,
) -> Result<(), LifecycleError> {
    let unit_u64 = u64::from(unit_bytes);
    let mut total_mapped = 0_usize;
    for strip in replacement.iter_mut() {
        let Some((logical_start, _)) = chunk_bitmap::strip_logical_bytes(strip, unit_bytes) else {
            return Err(LifecycleError::InvalidRequest(
                "invalid compacted target range".into(),
            ));
        };
        let base_unit = u32::try_from(logical_start / unit_u64).map_err(|_| {
            LifecycleError::InvalidRequest("compacted target logical offset overflows u32".into())
        })?;
        let mut phys = 0_u32;
        for rel in 0..strip.logical_unit_count {
            if !chunk_bitmap::bit_is_set(&strip.stored_bitmap, rel) {
                continue;
            }
            let logical_unit = base_unit.saturating_add(rel);
            if !planned_live.contains(&logical_unit) {
                return Err(LifecycleError::InvalidRequest(
                    "compacted target contains unit outside planned live set".into(),
                ));
            }
            total_mapped += 1;
            if !current_live.contains(&logical_unit) {
                let (byte, mask) = ((phys / 8) as usize, 1_u8 << (phys % 8));
                if let Some(slot) = strip.usage_bitmap.get_mut(byte) {
                    *slot &= !mask;
                }
            }
            phys = phys.saturating_add(1);
        }
    }
    if total_mapped != planned_live.len() {
        return Err(LifecycleError::InvalidRequest(
            "compacted replacement drops planned live units".into(),
        ));
    }
    Ok(())
}
