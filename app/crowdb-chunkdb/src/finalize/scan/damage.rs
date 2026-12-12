// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Identify damaged segments by comparing only encoded bytes of a proven prefix.

use crowdb_chunk_client::{FrameReplicaSelection, FrameWindowReader};
use crowdb_protocol::chunkdb::rpc::{Chunk, Strip};
use crowdb_protocol::diskdb::rpc::Segment;
use crowdb_protocol::frame::{FramePrefixScanner, FrameScanConfig, MAX_FRAME_SCAN_EXTENTS};
use futures::future::join_all;
use std::sync::Arc;
use tokio::time::{timeout_at, Instant};

pub(super) async fn damaged_segments(
    chunk: &Chunk,
    readers: &[Arc<dyn FrameWindowReader>],
    selected: &FrameReplicaSelection,
    mut config: FrameScanConfig,
    window: u32,
    deadline: Instant,
) -> Result<Vec<Segment>, String> {
    let expected = selected.observation().summary();
    let end = expected.physical_end;
    let suspects: Vec<_> = selected
        .valid_ends()
        .iter()
        .copied()
        .chain(selected.invalid_prefixes().iter().map(|&i| (i, 0)))
        .filter(|&(_, start)| start < end)
        .collect();
    if suspects.is_empty() {
        return Ok(Vec::new());
    }

    let reference = &readers[selected.selected_index()];
    config.physical_limit = end;
    config.required_end = end;
    let mut scanner = FramePrefixScanner::new(config).map_err(|e| e.to_string())?;
    let mut pos = 0;
    let mut damaged = Vec::new();
    while pos < end {
        let mut stop = (pos + u64::from(window)).min(end);
        if let Some(hole) = reference.retired_range(pos, stop) {
            if hole.start == pos {
                scanner.skip_retired(hole.end).map_err(|e| e.to_string())?;
                pos = hole.end;
                continue;
            }
            stop = hole.start;
        }
        let index = chunk
            .strips
            .partition_point(|s| u64::from(s.chunk_offset) * 1024 <= pos);
        let strip = index
            .checked_sub(1)
            .and_then(|i| chunk.strips.get(i))
            .ok_or("no strip for observed frame")?;
        stop = stop.min((u64::from(strip.chunk_offset) + u64::from(strip.capacity)) * 1024);
        if stop <= pos {
            return Err("observed frame crosses a missing strip".into());
        }
        let count = u32::try_from(stop - pos).map_err(|e| e.to_string())?;
        let mut probes = Vec::new();
        if let Some(Strip::MirrorStrip(m)) = &strip.strip {
            for &(replica, start) in &suspects {
                if let Some(&segment) = m.segments.get(replica) {
                    if start < stop
                        && !strip.unavailable_segments.contains(&segment)
                        && !damaged.contains(&segment)
                    {
                        let offset = usize::try_from(start.saturating_sub(pos)).map_err(|e| e.to_string())?;
                        let reader = &readers[replica];
                        probes.push(async move {
                            let bytes = reader
                                .read_window(pos, count)
                                .await
                                .ok()
                                .filter(|b| b.len() == count as usize);
                            (segment, offset, bytes)
                        });
                    }
                }
            }
        }
        let (good, others) = timeout_at(deadline, async {
            tokio::join!(reference.read_window(pos, count), join_all(probes))
        })
        .await
        .map_err(|_| "damage comparison deadline expired")?;
        let good = good.map_err(|e| e.to_string())?;
        if good.len() != count as usize {
            return Err("short read of the proven prefix".into());
        }
        compare_window(&mut scanner, pos, &good, &others, &mut damaged)?;
        pos = stop;
    }
    let checked = scanner.finish().map_err(|e| e.to_string())?;
    if checked.physical_end != end || checked.digest != expected.digest {
        return Err("proven frame prefix changed during comparison".into());
    }
    Ok(damaged)
}

fn compare_window(
    scanner: &mut FramePrefixScanner,
    pos: u64,
    good: &[u8],
    others: &[(Segment, usize, Option<bytes::Bytes>)],
    damaged: &mut Vec<Segment>,
) -> Result<(), String> {
    let mut consumed = 0;
    while consumed < good.len() {
        let batch = scanner
            .push_with_encoded_ranges(
                pos + consumed as u64,
                &good[consumed..],
                MAX_FRAME_SCAN_EXTENTS,
                |r| {
                    for (segment, start, bytes) in others {
                        let a = (consumed + r.start).max(*start);
                        let b = consumed + r.end;
                        if let Some(other) = bytes {
                            if a < b && good[a..b] != other[a..b] && !damaged.contains(segment) {
                                damaged.push(*segment);
                            }
                        }
                    }
                },
            )
            .map_err(|e| e.to_string())?;
        if batch.consumed == 0 {
            return Err("proven frame prefix changed during comparison".into());
        }
        consumed += batch.consumed;
    }
    Ok(())
}
