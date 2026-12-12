// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Known-size strip planning and revision-aware metadata append.

use crowdb_protocol::chunkdb::rpc::{AppendChunkRequest, Chunk, Strip, StripType};

use crate::traits::ChunkAllocator;
use crate::{IoError, Result};

/// Count strips that fit the remaining byte budget at the width of the next append.
fn prefetch_count(
    chunk: &Chunk,
    append_bytes: u64,
    target: Option<u64>,
    limit: u64,
    batch: Option<u32>,
) -> u32 {
    let allocated = u64::from(chunk.capacity) * 1024;
    let limit = limit.min(u64::from(u32::MAX) * 1024);
    let room = limit.saturating_sub(allocated) / append_bytes;
    let needed = target.map(|bytes| bytes.saturating_sub(allocated).div_ceil(append_bytes));
    let batch = batch.unwrap_or_else(|| {
        if needed.is_some_and(|count| count > 4) {
            2
        } else {
            1
        }
    });
    u32::try_from(room.min(needed.unwrap_or(room)).min(u64::from(batch))).unwrap_or(batch)
}

/// Keep the first member width and the tail redundancy, as in the append request.
fn append_geometry(chunk: &Chunk) -> Result<(AppendChunkRequest, u64)> {
    let chunk_id = chunk
        .id
        .ok_or_else(|| IoError::AllocationFailed("append_chunk: chunk missing id".into()))?;
    let first = chunk
        .strips
        .first()
        .ok_or_else(|| IoError::AllocationFailed("append_chunk: missing first strip".into()))?;
    let unit_count = match first.strip.as_ref() {
        Some(Strip::EcStrip(ec)) => ec.segments.first(),
        Some(Strip::MirrorStrip(mirror)) => mirror.segments.first(),
        None => None,
    }
    .map(|segment| segment.unit_count)
    .filter(|count| *count > 0)
    .ok_or_else(|| {
        IoError::AllocationFailed("append_chunk: existing strip has no segment geometry".into())
    })?;
    let (strip_type, data_num, code_num, copy_count) =
        match chunk.strips.last().and_then(|strip| strip.strip.as_ref()) {
            Some(Strip::MirrorStrip(mirror)) => (
                StripType::Mirror as i32,
                0,
                0,
                u32::try_from(mirror.segments.len()).unwrap_or(u32::MAX),
            ),
            Some(Strip::EcStrip(ec)) => (StripType::Ec as i32, ec.data_num, ec.code_num, 0),
            None => {
                return Err(IoError::AllocationFailed(
                    "append_chunk: missing strip layout".into(),
                ))
            }
        };
    let capacity_kb = first
        .unit_kb
        .checked_mul(unit_count)
        .and_then(|member| member.checked_mul(data_num.max(1)))
        .filter(|capacity| *capacity > 0)
        .ok_or_else(|| IoError::AllocationFailed("append_chunk: invalid strip capacity".into()))?;
    Ok((
        AppendChunkRequest {
            chunk_id: Some(chunk_id),
            modify_ts: chunk.modify_ts,
            strip_size: unit_count,
            strip_count: 1,
            strip_type,
            data_num,
            code_num,
            copy_count,
        },
        u64::from(capacity_kb) * 1024,
    ))
}

/// Size one homogeneous append batch against the actual unit and remaining
/// encoded bytes. A short final group consumes the fewest whole units possible.
fn plan_append(
    chunk: &Chunk,
    target: Option<u64>,
    limit: u64,
    batch: Option<u32>,
    member_limit: Option<usize>,
) -> Result<AppendChunkRequest> {
    let (mut request, mut bytes) = append_geometry(chunk)?;
    if let Some(target) = target {
        let allocated = u64::from(chunk.capacity) * 1024;
        let room = limit.min(u64::from(u32::MAX) * 1024).saturating_sub(allocated);
        let need = target.saturating_sub(allocated);
        let stripe_unit = bytes / u64::from(request.strip_size);
        let member_unit = u64::from(chunk.strips[0].unit_kb) * 1024;
        let cap = member_limit.map_or(u64::from(request.strip_size), |limit| {
            (limit as u64 / member_unit).max(1)
        });
        let width = cap.min(room / stripe_unit).min(need.div_ceil(stripe_unit));
        request.strip_size = u32::try_from(width).unwrap_or(u32::MAX);
        if request.strip_size == 0 {
            request.strip_count = 0;
            return Ok(request);
        }
        bytes = u64::from(request.strip_size) * stripe_unit;
        // Leave a partial last member for the following, narrower append.
        let full = (need / bytes).max(1);
        request.strip_count = prefetch_count(chunk, bytes, Some(target), limit, batch)
            .min(u32::try_from(full).unwrap_or(u32::MAX));
    } else {
        request.strip_count = prefetch_count(chunk, bytes, None, limit, batch);
    }
    Ok(request)
}

/// A concurrent append can already supply the next strip. A metadata-only
/// refresh needs a new plan using the current redundancy and revision.
pub(super) async fn append_strips(
    chunkdb: &dyn ChunkAllocator,
    mut chunk: Chunk,
    target: Option<u64>,
    limit: u64,
    batch: Option<u32>,
    member_limit: &mut Option<usize>,
) -> Result<Option<Chunk>> {
    for attempt in 0..2 {
        let request = plan_append(&chunk, target, limit, batch, *member_limit)?;
        if request.strip_count == 0 {
            return Ok((attempt != 0).then_some(chunk));
        }
        let resp = match chunkdb.append_chunk(request.clone()).await {
            Err(IoError::NoSpace(_)) if target.is_some() && request.strip_size > 1 => {
                *member_limit = Some(chunk.strips[0].unit_kb as usize * 1024);
                chunkdb
                    .append_chunk(AppendChunkRequest {
                        strip_size: 1,
                        strip_count: 1,
                        ..request
                    })
                    .await?
            }
            result => result?,
        };
        if let Some(current) = resp.chunk {
            if current.id != chunk.id {
                return Err(IoError::AllocationFailed(
                    "append_chunk refresh returned a different chunk".into(),
                ));
            }
            if current.capacity > chunk.capacity && current.strips.len() > chunk.strips.len() {
                return Ok(Some(current));
            }
            chunk = current;
            if attempt == 0 {
                continue;
            }
            return Err(IoError::AllocationFailed(
                "append_chunk revision changed twice".into(),
            ));
        }
        if resp.strips.is_empty() {
            return Err(IoError::AllocationFailed(
                "append_chunk response missing appended strips".into(),
            ));
        }
        chunk.modify_ts = resp.modify_ts;
        chunk.capacity = resp.strips.iter().try_fold(chunk.capacity, |capacity, strip| {
            capacity
                .checked_add(strip.capacity)
                .ok_or_else(|| IoError::AllocationFailed("append_chunk: capacity overflow".into()))
        })?;
        chunk.strips.extend(resp.strips);
        return Ok(Some(chunk));
    }
    unreachable!()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crowdb_protocol::chunkdb::rpc::ChunkStrip;

    #[test]
    fn next_append_uses_first_member_width_and_tail_redundancy() {
        use crowdb_protocol::chunkdb::rpc::{EcStrip, MirrorStrip};
        use crowdb_protocol::diskdb::rpc::Segment;
        let member = Segment {
            unit_count: 4,
            ..Default::default()
        };
        let mirror = ChunkStrip {
            unit_kb: 1024,
            capacity: 4096,
            strip: Some(Strip::MirrorStrip(MirrorStrip {
                segments: vec![member; 2],
            })),
            ..Default::default()
        };
        let ec = ChunkStrip {
            unit_kb: 1024,
            capacity: 8 * 4096,
            strip: Some(Strip::EcStrip(EcStrip {
                data_num: 8,
                code_num: 4,
                segments: vec![member; 12],
                ..Default::default()
            })),
            ..Default::default()
        };
        let mut chunk = Chunk {
            id: Some(crowdb_protocol::common::ChunkId::default()),
            capacity: 36 * 1024,
            strips: vec![mirror, ec],
            ..Default::default()
        };
        let mib = 1024 * 1024;
        let (request, bytes) = append_geometry(&chunk).unwrap();
        assert_eq!((request.strip_size, request.data_num, bytes), (4, 8, 32 * mib));
        assert_eq!(prefetch_count(&chunk, bytes, None, 68 * mib - 1, Some(8)), 0);
        assert_eq!(
            prefetch_count(&chunk, bytes, Some(68 * mib), 128 * mib, Some(8)),
            1
        );
        chunk.strips.reverse();
        let (request, bytes) = append_geometry(&chunk).unwrap();
        assert_eq!((request.strip_size, request.copy_count, bytes), (4, 2, 4 * mib));
        assert_eq!(
            prefetch_count(&chunk, bytes, Some(68 * mib), 128 * mib, Some(8)),
            8
        );
    }

    #[test]
    fn mixed_width_prefetch_counts_only_unallocated_bytes() {
        let mut chunk = Chunk::default();
        for units in [1, 4, 12] {
            let capacity = units * 1024;
            chunk.strips.push(ChunkStrip {
                chunk_offset: chunk.capacity,
                capacity,
                ..ChunkStrip::default()
            });
            chunk.capacity += capacity;
        }
        let mib = 1024 * 1024;
        assert_eq!(prefetch_count(&chunk, mib, Some(17 * mib), 32 * mib, Some(8)), 0);
        assert_eq!(
            prefetch_count(&chunk, mib, Some(17 * mib + 1), 32 * mib, Some(8)),
            1
        );
        assert_eq!(prefetch_count(&chunk, mib, Some(24 * mib), 32 * mib, Some(8)), 7);
        assert_eq!(prefetch_count(&chunk, mib, None, 18 * mib - 1, None), 0);
        assert_eq!(prefetch_count(&chunk, mib, None, 19 * mib, None), 1);
        assert_eq!(prefetch_count(&chunk, mib, Some(24 * mib), 19 * mib, None), 2);
    }
}
