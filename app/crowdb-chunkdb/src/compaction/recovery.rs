// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Redundant mirror/EC bitrot recovery during compaction frame verification.

use bytes::Bytes;
use crowdb_protocol::chunk_bitmap;
use crowdb_protocol::chunkdb::rpc::{Chunk, ChunkStrip, Strip};
use crowdb_protocol::common::ChunkId;
use crowdb_protocol::diskdb::rpc::Segment;

use super::io::{flatten_units, read_strip_range, verify_live_run_frames, CompactionIo, CompactionIoError};

pub(super) struct RecoveredRun {
    pub units: Vec<Bytes>,
    pub source_suspects: Vec<Segment>,
    pub neighbor_suspects: Vec<(u16, Segment)>,
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn recover_corrupt_run(
    io: &dyn CompactionIo,
    chunk: &Chunk,
    range: std::ops::Range<usize>,
    prefix_units: &[(usize, u32)],
    prefix: &[u8],
    run_units: &[(u32, Bytes)],
    suffix_units: &[(usize, u32)],
    suffix: &[u8],
    bytes_read: &mut u64,
) -> Result<RecoveredRun, CompactionIoError> {
    let chunk_id = chunk
        .id
        .ok_or_else(|| CompactionIoError::InvalidGeometry("chunk missing id".into()))?;
    let unit_bytes = chunk.bitmap_unit_bytes;
    let unit_usize = usize::try_from(unit_bytes).unwrap_or(0);
    let first_byte = u64::from(run_units[0].0) * u64::from(unit_bytes);
    let last_byte = u64::from(run_units.last().expect("non-empty").0 + 1) * u64::from(unit_bytes);
    let mut last_io_err: Option<CompactionIoError> = None;

    for strip in &chunk.strips[range.clone()] {
        let Some((s_start, s_end)) = chunk_bitmap::strip_logical_bytes(strip, unit_bytes) else {
            continue;
        };
        if s_end <= first_byte || s_start >= last_byte {
            continue;
        }
        if let Some((units, source_suspects)) = try_recover_strip_in_run(
            io,
            chunk_id,
            strip,
            unit_bytes,
            unit_usize,
            prefix,
            run_units,
            suffix,
            bytes_read,
            &mut last_io_err,
        )
        .await
        {
            return Ok(RecoveredRun {
                units,
                source_suspects,
                neighbor_suspects: Vec::new(),
            });
        }
    }

    let run_buf = flatten_units(run_units, unit_usize);
    if !prefix_units.is_empty() {
        if let Some(neighbor_suspects) = recover_boundary_peek(
            io,
            chunk_id,
            &chunk.strips,
            prefix_units,
            prefix,
            unit_bytes,
            unit_usize,
            true,
            &run_buf,
            suffix,
            bytes_read,
            &mut last_io_err,
        )
        .await
        {
            return Ok(RecoveredRun {
                units: run_units.iter().map(|(_, b)| b.clone()).collect(),
                source_suspects: Vec::new(),
                neighbor_suspects,
            });
        }
    }
    if !suffix_units.is_empty() {
        let shifted: Vec<(usize, u32)> = suffix_units
            .iter()
            .map(|&(rel, u)| (range.end + rel, u))
            .collect();
        if let Some(neighbor_suspects) = recover_boundary_peek(
            io,
            chunk_id,
            &chunk.strips,
            &shifted,
            suffix,
            unit_bytes,
            unit_usize,
            false,
            &run_buf,
            prefix,
            bytes_read,
            &mut last_io_err,
        )
        .await
        {
            return Ok(RecoveredRun {
                units: run_units.iter().map(|(_, b)| b.clone()).collect(),
                source_suspects: Vec::new(),
                neighbor_suspects,
            });
        }
    }

    if let Some(io_err) = last_io_err {
        return Err(io_err);
    }
    Err(CompactionIoError::CorruptData(
        "redundant reconstruction failed frame verification".into(),
    ))
}

#[allow(clippy::too_many_arguments)]
async fn try_recover_strip_in_run(
    io: &dyn CompactionIo,
    chunk_id: ChunkId,
    strip: &ChunkStrip,
    unit_bytes: u32,
    unit_usize: usize,
    prefix: &[u8],
    run_units: &[(u32, Bytes)],
    suffix: &[u8],
    bytes_read: &mut u64,
    last_io_err: &mut Option<CompactionIoError>,
) -> Option<(Vec<Bytes>, Vec<Segment>)> {
    let (s_start, s_end) = chunk_bitmap::strip_logical_bytes(strip, unit_bytes)?;
    match &strip.strip {
        Some(Strip::MirrorStrip(mirror)) => {
            let mut crc_failed_replicas = Vec::new();
            for replica_idx in 0..mirror.segments.len() {
                let segment = mirror.segments[replica_idx];
                if strip.unavailable_segments.contains(&segment) {
                    continue;
                }
                match rereading_strip_units(
                    io,
                    strip,
                    unit_bytes,
                    s_start..s_end,
                    run_units,
                    Some(replica_idx),
                    &[],
                    bytes_read,
                )
                .await
                {
                    Ok(candidate) => {
                        let buf = flatten_units_raw(&candidate, unit_usize);
                        if verify_live_run_frames(chunk_id, unit_usize, prefix, &buf, suffix).is_ok() {
                            return Some((candidate, crc_failed_replicas));
                        }
                        crc_failed_replicas.push(segment);
                    }
                    Err(err @ CompactionIoError::Io(_)) => *last_io_err = Some(err),
                    Err(_) => {}
                }
            }
            None
        }
        Some(Strip::EcStrip(ec)) => {
            try_recover_ec_strip_in_run(
                io,
                chunk_id,
                strip,
                ec,
                unit_bytes,
                unit_usize,
                s_start..s_end,
                prefix,
                run_units,
                suffix,
                bytes_read,
                last_io_err,
            )
            .await
        }
        None => None,
    }
}

#[allow(clippy::too_many_arguments)]
async fn try_recover_ec_strip_in_run(
    io: &dyn CompactionIo,
    chunk_id: ChunkId,
    strip: &ChunkStrip,
    ec: &crowdb_protocol::chunkdb::rpc::EcStrip,
    unit_bytes: u32,
    unit_usize: usize,
    strip_bounds: std::ops::Range<u64>,
    prefix: &[u8],
    run_units: &[(u32, Bytes)],
    suffix: &[u8],
    bytes_read: &mut u64,
    last_io_err: &mut Option<CompactionIoError>,
) -> Option<(Vec<Bytes>, Vec<Segment>)> {
    let data_num = usize::try_from(ec.data_num).ok()?;
    let total = ec.segments.len();
    let touched = intersecting_ec_data_shards(strip, unit_bytes, &strip_bounds, run_units, data_num);

    let mut crc_failed_single = Vec::new();
    for &bad_data in &touched {
        match rereading_strip_units(
            io,
            strip,
            unit_bytes,
            strip_bounds.clone(),
            run_units,
            None,
            &[bad_data],
            bytes_read,
        )
        .await
        {
            Ok(candidate) => {
                let buf = flatten_units_raw(&candidate, unit_usize);
                if verify_live_run_frames(chunk_id, unit_usize, prefix, &buf, suffix).is_ok() {
                    let mut suspects = Vec::new();
                    if confirm_ec_data_shard_corrupt(
                        io,
                        strip,
                        ec,
                        unit_bytes,
                        &strip_bounds,
                        run_units,
                        &candidate,
                        bad_data,
                    )
                    .await
                    {
                        suspects.push(ec.segments[bad_data]);
                    }
                    return Some((candidate, suspects));
                }
                crc_failed_single.push(bad_data);
            }
            Err(err @ CompactionIoError::Io(_)) => *last_io_err = Some(err),
            Err(_) => {}
        }
    }

    for bad_data in crc_failed_single {
        for parity_idx in data_num..total {
            if ec
                .segments
                .get(parity_idx)
                .is_some_and(|seg| strip.unavailable_segments.contains(seg))
            {
                continue;
            }
            match rereading_strip_units(
                io,
                strip,
                unit_bytes,
                strip_bounds.clone(),
                run_units,
                None,
                &[bad_data, parity_idx],
                bytes_read,
            )
            .await
            {
                Ok(candidate) => {
                    let buf = flatten_units_raw(&candidate, unit_usize);
                    if verify_live_run_frames(chunk_id, unit_usize, prefix, &buf, suffix).is_ok() {
                        let mut suspects = Vec::new();
                        if let Some(&seg) = ec.segments.get(parity_idx) {
                            suspects.push(seg);
                        }
                        if confirm_ec_data_shard_corrupt(
                            io,
                            strip,
                            ec,
                            unit_bytes,
                            &strip_bounds,
                            run_units,
                            &candidate,
                            bad_data,
                        )
                        .await
                        {
                            suspects.push(ec.segments[bad_data]);
                        }
                        return Some((candidate, suspects));
                    }
                }
                Err(err @ CompactionIoError::Io(_)) => *last_io_err = Some(err),
                Err(_) => {}
            }
        }
    }
    None
}

#[allow(clippy::too_many_arguments)]
async fn confirm_ec_data_shard_corrupt(
    io: &dyn CompactionIo,
    strip: &ChunkStrip,
    ec: &crowdb_protocol::chunkdb::rpc::EcStrip,
    unit_bytes: u32,
    strip_bounds: &std::ops::Range<u64>,
    run_units: &[(u32, Bytes)],
    verified: &[Bytes],
    shard_idx: usize,
) -> bool {
    let Some(&segment) = ec.segments.get(shard_idx) else {
        return false;
    };
    if strip.unavailable_segments.contains(&segment) {
        return false;
    }
    let Some(shard_bytes) = ec_shard_bytes(strip) else {
        return false;
    };
    let strip_unit_bytes = u64::from(strip.unit_kb) * 1024;
    let unit_u64 = u64::from(unit_bytes);
    for (&(logical_unit, _), expected) in run_units.iter().zip(verified) {
        let u_start = u64::from(logical_unit) * unit_u64;
        if u_start < strip_bounds.start || u_start >= strip_bounds.end {
            continue;
        }
        let Some((phys_start, _)) =
            chunk_bitmap::logical_range_to_physical(strip, unit_bytes, u_start, u_start + unit_u64)
        else {
            continue;
        };
        if usize::try_from(phys_start / shard_bytes).ok() != Some(shard_idx) {
            continue;
        }
        let local_offset = phys_start % shard_bytes;
        if let Ok(direct) = io
            .read_range(&segment, strip_unit_bytes, local_offset, unit_bytes)
            .await
        {
            if direct.as_ref() != expected.as_ref() {
                return true;
            }
        }
    }
    false
}

#[allow(clippy::too_many_arguments)]
async fn recover_boundary_peek(
    io: &dyn CompactionIo,
    chunk_id: ChunkId,
    strips: &[ChunkStrip],
    unit_refs: &[(usize, u32)],
    original_peek: &[u8],
    unit_bytes: u32,
    unit_usize: usize,
    is_prefix: bool,
    run_buf: &[u8],
    other_boundary: &[u8],
    bytes_read: &mut u64,
    last_io_err: &mut Option<CompactionIoError>,
) -> Option<Vec<(u16, Segment)>> {
    let groups = split_peek_by_strip(unit_refs, original_peek, unit_usize)?;
    for group in groups {
        let strip = &strips[group.strip_idx];
        let unit_u64 = u64::from(unit_bytes);
        let (phys_start, phys_end) = chunk_bitmap::logical_range_to_physical(
            strip,
            unit_bytes,
            u64::from(group.first_u) * unit_u64,
            u64::from(group.last_u + 1) * unit_u64,
        )?;
        let len = u32::try_from(phys_end - phys_start).ok()?;
        let check = |cand: &[u8]| {
            let mut full = original_peek.to_vec();
            full[group.byte_start..group.byte_end].copy_from_slice(cand);
            if is_prefix {
                verify_live_run_frames(chunk_id, unit_usize, &full, run_buf, other_boundary).is_ok()
            } else {
                verify_live_run_frames(chunk_id, unit_usize, other_boundary, run_buf, &full).is_ok()
            }
        };
        if let Some(suspects) =
            try_recover_boundary_strip(io, strip, phys_start, len, bytes_read, last_io_err, check).await
        {
            return Some(
                suspects
                    .into_iter()
                    .map(|seg| (strip.strip_sequence, seg))
                    .collect(),
            );
        }
    }
    None
}

async fn try_recover_boundary_strip(
    io: &dyn CompactionIo,
    strip: &ChunkStrip,
    phys_start: u64,
    len: u32,
    bytes_read: &mut u64,
    last_io_err: &mut Option<CompactionIoError>,
    check: impl Fn(&[u8]) -> bool,
) -> Option<Vec<Segment>> {
    match &strip.strip {
        Some(Strip::MirrorStrip(mirror)) => {
            let mut crc_failed = Vec::new();
            for replica_idx in 0..mirror.segments.len() {
                let seg = mirror.segments[replica_idx];
                if strip.unavailable_segments.contains(&seg) {
                    continue;
                }
                match read_strip_range(io, strip, phys_start, len, Some(replica_idx), &[]).await {
                    Ok(bytes) => {
                        *bytes_read = bytes_read.saturating_add(u64::from(len));
                        if check(&bytes) {
                            return Some(crc_failed);
                        }
                        crc_failed.push(seg);
                    }
                    Err(err @ CompactionIoError::Io(_)) => *last_io_err = Some(err),
                    Err(_) => {}
                }
            }
            None
        }
        Some(Strip::EcStrip(ec)) => {
            try_recover_boundary_ec(io, strip, ec, phys_start, len, bytes_read, last_io_err, check).await
        }
        None => None,
    }
}

#[allow(clippy::too_many_arguments)]
async fn try_recover_boundary_ec(
    io: &dyn CompactionIo,
    strip: &ChunkStrip,
    ec: &crowdb_protocol::chunkdb::rpc::EcStrip,
    phys_start: u64,
    len: u32,
    bytes_read: &mut u64,
    last_io_err: &mut Option<CompactionIoError>,
    check: impl Fn(&[u8]) -> bool,
) -> Option<Vec<Segment>> {
    let data_num = usize::try_from(ec.data_num).ok()?;
    let total = ec.segments.len();
    let shard_bytes = ec_shard_bytes(strip)?;
    let first_shard = usize::try_from(phys_start / shard_bytes).ok()?;
    let last_shard = usize::try_from((phys_start + u64::from(len).saturating_sub(1)) / shard_bytes)
        .ok()?
        .min(data_num.saturating_sub(1));

    let strip_unit_bytes = u64::from(strip.unit_kb) * 1024;
    let mut crc_failed_single = Vec::new();
    for bad_data in first_shard..=last_shard {
        match read_strip_range(io, strip, phys_start, len, None, &[bad_data]).await {
            Ok(bytes) => {
                *bytes_read = bytes_read.saturating_add(u64::from(len));
                if check(&bytes) {
                    let mut suspects = Vec::new();
                    if confirm_boundary_ec_data_corrupt(
                        io,
                        strip,
                        ec,
                        strip_unit_bytes,
                        shard_bytes,
                        phys_start,
                        &bytes,
                        bad_data,
                    )
                    .await
                    {
                        suspects.push(ec.segments[bad_data]);
                    }
                    return Some(suspects);
                }
                crc_failed_single.push(bad_data);
            }
            Err(err @ CompactionIoError::Io(_)) => *last_io_err = Some(err),
            Err(_) => {}
        }
    }
    for bad_data in crc_failed_single {
        for parity_idx in data_num..total {
            if ec
                .segments
                .get(parity_idx)
                .is_some_and(|seg| strip.unavailable_segments.contains(seg))
            {
                continue;
            }
            match read_strip_range(io, strip, phys_start, len, None, &[bad_data, parity_idx]).await {
                Ok(bytes) => {
                    *bytes_read = bytes_read.saturating_add(u64::from(len));
                    if check(&bytes) {
                        let mut suspects = Vec::new();
                        if let Some(&seg) = ec.segments.get(parity_idx) {
                            suspects.push(seg);
                        }
                        if confirm_boundary_ec_data_corrupt(
                            io,
                            strip,
                            ec,
                            strip_unit_bytes,
                            shard_bytes,
                            phys_start,
                            &bytes,
                            bad_data,
                        )
                        .await
                        {
                            suspects.push(ec.segments[bad_data]);
                        }
                        return Some(suspects);
                    }
                }
                Err(err @ CompactionIoError::Io(_)) => *last_io_err = Some(err),
                Err(_) => {}
            }
        }
    }
    None
}

#[allow(clippy::too_many_arguments)]
async fn confirm_boundary_ec_data_corrupt(
    io: &dyn CompactionIo,
    strip: &ChunkStrip,
    ec: &crowdb_protocol::chunkdb::rpc::EcStrip,
    strip_unit_bytes: u64,
    shard_bytes: u64,
    phys_start: u64,
    verified: &[u8],
    shard_idx: usize,
) -> bool {
    let Some(&segment) = ec.segments.get(shard_idx) else {
        return false;
    };
    if strip.unavailable_segments.contains(&segment) {
        return false;
    }
    let shard_start = (shard_idx as u64).saturating_mul(shard_bytes);
    let shard_end = shard_start.saturating_add(shard_bytes);
    let phys_end = phys_start.saturating_add(verified.len() as u64);
    let overlap_start = phys_start.max(shard_start);
    let overlap_end = phys_end.min(shard_end);
    if overlap_start >= overlap_end {
        return false;
    }
    let local_offset = overlap_start - shard_start;
    let Ok(read_len) = u32::try_from(overlap_end - overlap_start) else {
        return false;
    };
    let slice_start = usize::try_from(overlap_start - phys_start).unwrap_or(0);
    let slice_end = slice_start + read_len as usize;
    if let Ok(direct) = io
        .read_range(&segment, strip_unit_bytes, local_offset, read_len)
        .await
    {
        return direct.as_ref() != &verified[slice_start..slice_end];
    }
    false
}

struct PeekStripGroup {
    strip_idx: usize,
    first_u: u32,
    last_u: u32,
    byte_start: usize,
    byte_end: usize,
}

fn split_peek_by_strip(
    unit_refs: &[(usize, u32)],
    peek: &[u8],
    unit_usize: usize,
) -> Option<Vec<PeekStripGroup>> {
    if unit_refs.len().checked_mul(unit_usize) != Some(peek.len()) {
        return None;
    }
    let mut groups = Vec::new();
    let mut i = 0_usize;
    while i < unit_refs.len() {
        let (strip_idx, first_u) = unit_refs[i];
        let mut j = i + 1;
        while j < unit_refs.len() && unit_refs[j].0 == strip_idx && unit_refs[j].1 == unit_refs[j - 1].1 + 1 {
            j += 1;
        }
        groups.push(PeekStripGroup {
            strip_idx,
            first_u,
            last_u: unit_refs[j - 1].1,
            byte_start: i * unit_usize,
            byte_end: j * unit_usize,
        });
        i = j;
    }
    Some(groups)
}

fn intersecting_ec_data_shards(
    strip: &ChunkStrip,
    unit_bytes: u32,
    strip_bounds: &std::ops::Range<u64>,
    run_units: &[(u32, Bytes)],
    data_num: usize,
) -> Vec<usize> {
    let Some(shard_bytes) = ec_shard_bytes(strip) else {
        return Vec::new();
    };
    let unit_u64 = u64::from(unit_bytes);
    let mut shards = Vec::new();
    for &(logical_unit, _) in run_units {
        let u_start = u64::from(logical_unit) * unit_u64;
        if u_start < strip_bounds.start || u_start >= strip_bounds.end {
            continue;
        }
        let Some((phys_start, _)) =
            chunk_bitmap::logical_range_to_physical(strip, unit_bytes, u_start, u_start + unit_u64)
        else {
            continue;
        };
        let shard_idx = usize::try_from(phys_start / shard_bytes).unwrap_or(usize::MAX);
        if shard_idx < data_num && !shards.contains(&shard_idx) {
            shards.push(shard_idx);
        }
    }
    shards
}

#[allow(clippy::too_many_arguments)]
async fn rereading_strip_units(
    io: &dyn CompactionIo,
    strip: &ChunkStrip,
    unit_bytes: u32,
    strip_bounds: std::ops::Range<u64>,
    run_units: &[(u32, Bytes)],
    specific_replica: Option<usize>,
    excluded_ec_shards: &[usize],
    bytes_read: &mut u64,
) -> Result<Vec<Bytes>, CompactionIoError> {
    let unit_u64 = u64::from(unit_bytes);
    let shard_bytes = ec_shard_bytes(strip);
    let mut out = Vec::with_capacity(run_units.len());
    let mut i = 0_usize;
    while i < run_units.len() {
        let (logical_unit, ref existing) = run_units[i];
        let u_start = u64::from(logical_unit) * unit_u64;
        if u_start < strip_bounds.start || u_start >= strip_bounds.end {
            out.push(existing.clone());
            i += 1;
            continue;
        }
        let (phys_start, _) =
            chunk_bitmap::logical_range_to_physical(strip, unit_bytes, u_start, u_start + unit_u64)
                .ok_or_else(|| CompactionIoError::InvalidGeometry("unit outside strip".into()))?;
        if let Some(sb) = shard_bytes {
            let shard_idx = usize::try_from(phys_start / sb).unwrap_or(usize::MAX);
            if !excluded_ec_shards.contains(&shard_idx) {
                out.push(existing.clone());
                i += 1;
                continue;
            }
        }
        let batch = contiguous_recovery_batch(
            strip,
            unit_bytes,
            &strip_bounds,
            &run_units[i..],
            phys_start,
            shard_bytes,
            excluded_ec_shards,
        );
        let len = u32::try_from((batch as u64) * unit_u64)
            .map_err(|_| CompactionIoError::InvalidGeometry("recovery batch exceeds u32".into()))?;
        let data = read_strip_range(io, strip, phys_start, len, specific_replica, excluded_ec_shards).await?;
        *bytes_read = bytes_read.saturating_add(u64::from(len));
        for k in 0..batch {
            let s = k * unit_bytes as usize;
            out.push(data.slice(s..s + unit_bytes as usize));
        }
        i += batch;
    }
    Ok(out)
}

fn contiguous_recovery_batch(
    strip: &ChunkStrip,
    unit_bytes: u32,
    strip_bounds: &std::ops::Range<u64>,
    tail: &[(u32, Bytes)],
    phys_start: u64,
    shard_bytes: Option<u64>,
    excluded_ec_shards: &[usize],
) -> usize {
    let unit_u64 = u64::from(unit_bytes);
    let mut batch = 1_usize;
    while batch < tail.len() {
        let next_u = u64::from(tail[batch].0) * unit_u64;
        if next_u >= strip_bounds.end {
            break;
        }
        let Some((next_phys, _)) =
            chunk_bitmap::logical_range_to_physical(strip, unit_bytes, next_u, next_u + unit_u64)
        else {
            break;
        };
        if next_phys != phys_start + (batch as u64) * unit_u64 {
            break;
        }
        if let Some(sb) = shard_bytes {
            let next_shard = usize::try_from(next_phys / sb).unwrap_or(usize::MAX);
            if !excluded_ec_shards.contains(&next_shard) {
                break;
            }
        }
        batch += 1;
    }
    batch
}

fn ec_shard_bytes(strip: &ChunkStrip) -> Option<u64> {
    let Strip::EcStrip(ec) = strip.strip.as_ref()? else {
        return None;
    };
    let first = ec.segments.first()?;
    let bytes = u64::from(first.unit_count).checked_mul(u64::from(strip.unit_kb) * 1024)?;
    (bytes > 0).then_some(bytes)
}

fn flatten_units_raw(units: &[Bytes], unit_usize: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(units.len() * unit_usize);
    for block in units {
        out.extend_from_slice(block);
    }
    out
}
