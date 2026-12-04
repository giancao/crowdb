// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::{CacheHint, LifecycleError, LifecycleHandler, LockPolicy};
use crowdb_protocol::chunk_bitmap;
use crowdb_protocol::chunkdb::rpc::{
    ChunkState, DeleteChunkRangeRequest, DeleteChunkRangeResponse, MAX_DELETE_CHUNK_RANGES,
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
        let unit = chunk.bitmap_unit_bytes;
        if unit == 0 {
            return Err(LifecycleError::InvalidRequest(
                "range deletion requires a bitmap chunk".into(),
            ));
        }
        // Only a confirmed range can be retired, on active and sealed chunks
        // alike: a zero bit beyond the cursor means unwritten.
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
                chunk: Some(chunk),
            });
        }
        if request.expected_modify_ts != 0 && chunk.modify_ts != request.expected_modify_ts {
            return Err(LifecycleError::StateConflict);
        }
        self.retire_empty_strips(&id, &mut chunk).await?;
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
        Ok(DeleteChunkRangeResponse {
            reclaimed: false,
            chunk: Some(chunk),
        })
    }
}
