// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Recover complete prefixes and locate disagreements in the retained bytes.

use std::sync::Arc;
use std::time::Duration;

use crowdb_chunk_client::{select_frame_prefix, FrameWindowReader, MAX_FRAME_OBSERVATION_REPLICAS};
use crowdb_protocol::chunk_stream::chunk_owner_key_matches_type;
use crowdb_protocol::chunkdb::rpc::{Chunk, ChunkType, Strip};
use crowdb_protocol::diskdb::rpc::Segment;
use crowdb_protocol::frame::{FrameScanConfig, FrameScanMode, MAX_FRAME_SCAN_INPUT_BYTES};
use tokio::time::Instant;

use crate::conversion::io::ConversionDiskIo;

mod damage;
mod drain;
mod read;
use read::FinalizerWindowReader;

pub(super) async fn complete_boundary(
    io: Arc<ConversionDiskIo>,
    chunk: Arc<Chunk>,
) -> Result<(u64, Vec<Segment>), String> {
    let chunk_id = chunk.id.ok_or("finalizer chunk has no identity")?;
    let purpose = ChunkType::try_from(chunk.chunk_type).map_err(|()| "invalid finalizer chunk type")?;
    if chunk_id.high >> 56 != purpose as u64 || !chunk_owner_key_matches_type(purpose, &chunk.owner_key) {
        return Err("finalizer chunk identity or owner does not match purpose".into());
    }
    if !purpose.supports_bitmap_unit(chunk.bitmap_unit_bytes) {
        return Err("finalizer chunk bitmap geometry does not match its type".into());
    }
    let grouped = [ChunkType::Stream as i32, ChunkType::Wal as i32].contains(&chunk.chunk_type);
    if chunk.strips.is_empty() && chunk.capacity == 0 && chunk.acknowledged_cursor == 0 {
        return Ok((0, Vec::new()));
    }
    let (capacity, replicas) = layout_bounds(&chunk)?;
    let started = Instant::now();
    let deadline = started + Duration::from_secs(30);
    drain::drain_layout(&io, &chunk, started + Duration::from_secs(15))
        .await
        .map_err(|error| {
            format!(
                "chunk {chunk_id:?}: cannot drain prior writes before observing acknowledged cursor {}: {error}",
                chunk.acknowledged_cursor
            )
        })?;
    let config = FrameScanConfig {
        chunk_id,
        mode: if grouped {
            FrameScanMode::Grouped
        } else {
            FrameScanMode::Ordinary
        },
        physical_start: 0,
        physical_limit: capacity,
        required_end: chunk.acknowledged_cursor,
        logical_start: 0,
        max_append_bytes: capacity,
        align: if grouped { 0 } else { chunk.bitmap_unit_bytes },
    };
    let readers: Vec<Arc<dyn FrameWindowReader>> = (0..replicas)
        .map(|replica| {
            Arc::new(FinalizerWindowReader::new(
                Arc::clone(&io),
                Arc::clone(&chunk),
                replica,
            )) as _
        })
        .collect();
    let window = u32::try_from(MAX_FRAME_SCAN_INPUT_BYTES).expect("bounded observation window");
    let selected = select_frame_prefix(&readers, config, window, deadline)
        .await
        .map_err(|error| {
            format!(
                "chunk {chunk_id:?}: cannot prove complete prefix covering acknowledged cursor {}: {error}",
                chunk.acknowledged_cursor
            )
        })?;
    let end = selected.observation().summary().physical_end;
    let corrupt = damage::damaged_segments(&chunk, &readers, &selected, config, window, deadline).await?;
    Ok((end, corrupt))
}

fn layout_bounds(chunk: &Chunk) -> Result<(u64, usize), String> {
    let unit = chunk.bitmap_unit_bytes;
    let capacity = u64::from(chunk.capacity) * 1024;
    let confirmed_gap = |end: u64, start: u64| {
        end < start
            && unit != 0
            && chunk.closed_strip_sequence.is_some()
            && end % u64::from(unit) == 0
            && start % u64::from(unit) == 0
            && start <= chunk.acknowledged_cursor
    };
    let mut end = 0;
    let mut replicas = 1;
    for strip in &chunk.strips {
        let start = u64::from(strip.chunk_offset) * 1024;
        let length = u64::from(strip.capacity) * 1024;
        if (start != end && !confirmed_gap(end, start))
            || length == 0
            || strip.unit_kb == 0
            || (unit != 0
                && (!crowdb_protocol::chunk_bitmap::is_well_formed(
                    &strip.usage_bitmap,
                    strip.capacity,
                    unit,
                ) || start % u64::from(unit) != 0))
            || (unit == 0 && !strip.usage_bitmap.is_empty())
        {
            return Err("finalizer layout has gaps, overlaps or empty strips".into());
        }
        let segments = match &strip.strip {
            Some(Strip::MirrorStrip(mirror)) => {
                if mirror.segments.is_empty() || mirror.segments.len() > MAX_FRAME_OBSERVATION_REPLICAS {
                    return Err("finalizer mirror count is invalid".into());
                }
                replicas = replicas.max(mirror.segments.len());
                &mirror.segments
            }
            Some(Strip::EcStrip(ec)) if ec.data_num > 0 && ec.segments.len() >= ec.data_num as usize => {
                &ec.segments
            }
            _ => return Err("finalizer strip has no valid physical layout".into()),
        };
        for segment in segments {
            if segment.disk_id.is_none() || segment.owner_chunk != chunk.id || segment.allocation_ts == 0 {
                return Err("finalizer segment has invalid allocation identity".into());
            }
        }
        end = start.checked_add(length).ok_or("finalizer layout overflows")?;
    }
    if capacity == 0
        || chunk.acknowledged_cursor > capacity
        || (end != capacity && !confirmed_gap(end, capacity))
    {
        return Err("finalizer checkpoint or capacity exceeds physical layout".into());
    }
    Ok((capacity, replicas))
}
