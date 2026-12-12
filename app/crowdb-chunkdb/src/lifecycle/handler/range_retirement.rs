// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::{CacheHint, LifecycleError, LifecycleHandler, LockPolicy};
use crowdb_protocol::chunk_bitmap;
use crowdb_protocol::chunkdb::rpc::{
    Chunk, ChunkState, ChunkType, DeleteChunkRangeRequest, DeleteChunkRangeResponse, MAX_DELETE_CHUNK_RANGES,
};

impl LifecycleHandler {
    /// Durably clears the bitmap units of confirmed logical ranges of one
    /// chunk. The caller has proven the ranges have no live or future
    /// reference. Only bitmap chunks accept range deletion; each offset must
    /// sit on a unit boundary and each tail is rounded up to the unit that
    /// the same allocation owns.
    ///
    /// The ranges are one request because every call persists the chunk
    /// record: they are validated together, one invalid range rejects them
    /// all before any bit changes, and the valid set is cleared by a single
    /// metadata mutation. Repeated and overlapping ranges are harmless.
    pub async fn delete_chunk_range(
        &self,
        request: &DeleteChunkRangeRequest,
    ) -> Result<DeleteChunkRangeResponse, LifecycleError> {
        let id = request
            .chunk_id
            .ok_or_else(|| LifecycleError::InvalidRequest("missing chunk identity".into()))?;
        self.check_range(&id)?;
        if request.ranges.is_empty() {
            return Err(LifecycleError::InvalidRequest("no range".into()));
        }
        if request.ranges.len() > MAX_DELETE_CHUNK_RANGES {
            return Err(LifecycleError::InvalidRequest("too many ranges".into()));
        }
        if request.ranges.iter().any(|range| range.size == 0) {
            return Err(LifecycleError::InvalidRequest("empty range".into()));
        }
        let mut guard = if let Some(locks) = &self.locks {
            Some(
                locks
                    .acquire(&id, &self.store, &LockPolicy::default(), CacheHint::Cache)
                    .await?,
            )
        } else {
            None
        };
        let mut chunk = match &guard {
            Some(guard) => guard
                .chunk()
                .unwrap_or_else(|| unreachable!("acquire guarantees chunk on Ok"))
                .clone(),
            None => self.store.get_chunk(&id).await?,
        };
        if chunk.state == ChunkState::Deleted as i32 {
            return Ok(DeleteChunkRangeResponse {
                reclaimed: chunk.strips.is_empty() && chunk.cleanup_intents.is_empty(),
                chunk: Some(chunk),
            });
        }
        let unit = validated_bitmap_unit(&chunk)?;
        // The owner of an open chunk keeps its write position in memory and
        // tells ChunkDB only when the record is updated anyway, as it is
        // here. What it knows to be written is recorded first; if no unit
        // changes, nothing is persisted and the record stays as it was.
        let mut recorded = None;
        if chunk.state == ChunkState::Active as i32 && request.valid_length > chunk.acknowledged_cursor {
            if request.valid_length > u64::from(chunk.capacity).saturating_mul(1024) {
                return Err(LifecycleError::InvalidRequest(
                    "valid length exceeds the chunk's capacity".into(),
                ));
            }
            recorded = Some(chunk.clone());
            chunk_bitmap::confirm_written(&mut chunk, request.valid_length);
        }
        // Only a recorded range can be retired, on active and sealed chunks
        // alike: a zero bit beyond the recorded length means unwritten.
        let confirmed = chunk_bitmap::align_up(chunk.acknowledged_cursor, unit);
        let mut spans = Vec::with_capacity(request.ranges.len());
        for range in &request.ranges {
            let start = u64::from(range.offset);
            if start % u64::from(unit) != 0 {
                return Err(LifecycleError::InvalidRequest(
                    "range offset is not on a bitmap unit boundary".into(),
                ));
            }
            let end = chunk_bitmap::align_up(start + u64::from(range.size), unit);
            if end > confirmed {
                return Err(LifecycleError::StateConflict);
            }
            spans.push((start, end));
        }
        let mut changed = false;
        for (start, end) in spans {
            changed |= chunk_bitmap::clear_range(&mut chunk, start, end);
        }
        if !changed {
            // Every unit was already clear: repeating a retirement is a no-op.
            return Ok(DeleteChunkRangeResponse {
                reclaimed: false,
                chunk: Some(recorded.unwrap_or(chunk)),
            });
        }
        if request.expected_modify_ts != 0 && chunk.modify_ts != request.expected_modify_ts {
            return Err(LifecycleError::StateConflict);
        }
        close_confirmed_tree_strips(&mut chunk);
        self.retire_empty_strips(&id, &mut chunk, false, None).await?;
        chunk.modify_ts = chunk.modify_ts.saturating_add(1);
        self.store.put_chunk(&chunk).await.map_err(|error| {
            if let Some(guard) = &guard {
                guard.invalidate();
            }
            error
        })?;
        if let Some(ref mut guard) = guard {
            guard.refresh(chunk.clone());
        }
        drop(guard);
        self.maybe_admit_compaction(&id, &chunk).await;
        Ok(DeleteChunkRangeResponse {
            reclaimed: false,
            chunk: Some(chunk),
        })
    }

    async fn maybe_admit_compaction(&self, id: &crowdb_protocol::common::ChunkId, chunk: &Chunk) {
        if chunk.state != ChunkState::Sealed as i32
            || !ChunkType::try_from(chunk.chunk_type).is_ok_and(ChunkType::is_shared_object)
        {
            return;
        }
        let (Some(tasks), Some(config)) = (&self.placement_tasks, &self.compaction_config) else {
            return;
        };
        if let Err(error) = crate::compaction::admit_chunk_if_eligible(
            self,
            tasks,
            chunk,
            self.compaction_ec_scheme.0,
            self.compaction_ec_scheme.1,
            config,
            self.metrics.as_ref().map(|m| m.compaction.as_ref()),
            self.compaction_wake.as_deref(),
            super::unix_time_ms(),
        )
        .await
        {
            tracing::warn!(chunk_id = ?id, %error, "compaction admission after range delete failed");
        }
    }
}

fn validated_bitmap_unit(chunk: &Chunk) -> Result<u32, LifecycleError> {
    let unit = chunk.bitmap_unit_bytes;
    if unit == 0
        || !ChunkType::try_from(chunk.chunk_type).is_ok_and(|kind| kind.supports_bitmap_unit(unit))
        || chunk.strips.iter().any(|strip| {
            u64::from(strip.chunk_offset) * 1024 % u64::from(unit) != 0
                || !chunk_bitmap::is_well_formed(&strip.usage_bitmap, strip.capacity, unit)
                || !chunk_bitmap::is_compacted_strip_well_formed(strip, unit)
        })
    {
        return Err(LifecycleError::InvalidRequest(
            "range deletion requires valid bitmap geometry".into(),
        ));
    }
    Ok(unit)
}

fn close_confirmed_tree_strips(chunk: &mut Chunk) {
    // Tree packs append non-overlapping ranges in order. Once the owner has
    // published a member past a full strip, it can never append within that strip again.
    if chunk.state == ChunkState::Active as i32
        && matches!(
            ChunkType::try_from(chunk.chunk_type),
            Ok(ChunkType::BtreePage | ChunkType::PageIndex)
        )
    {
        if let Some(last) = chunk.strips.iter().rev().find(|strip| {
            (u64::from(strip.chunk_offset) + u64::from(strip.capacity)) * 1024 <= chunk.acknowledged_cursor
        }) {
            chunk.closed_strip_sequence = chunk.closed_strip_sequence.max(Some(last.strip_sequence));
        }
    }
}
