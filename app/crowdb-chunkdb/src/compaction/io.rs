// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Disk I/O, Write Frame CRC32C verification (including bounded cross-strip
//! boundary peeks), and EC/Mirror target encoding for chunk compaction.

use std::future::Future;
use std::pin::Pin;

use bytes::Bytes;
use crowdb_common::ec::{decode, EcScheme, IncrementalParity};
use crowdb_protocol::chunk_bitmap;
use crowdb_protocol::chunkdb::rpc::{Chunk, ChunkStrip, EcState, Strip};
use crowdb_protocol::common::ChunkId;
use crowdb_protocol::diskdb::rpc::Segment;
use crowdb_protocol::frame::{parse_frame_views, MAX_FRAME_BYTES};

use crate::conversion::io::{ConversionDiskIo, ConversionIoError};

use super::recovery::recover_corrupt_run;

/// Async segment I/O abstraction used by compaction; production binds to
/// [`ConversionDiskIo`].
pub trait CompactionIo: Send + Sync + 'static {
    fn read_range<'a>(
        &'a self,
        segment: &'a Segment,
        unit_bytes: u64,
        offset: u64,
        length: u32,
    ) -> Pin<Box<dyn Future<Output = Result<Bytes, ConversionIoError>> + Send + 'a>>;

    fn write_and_sync<'a>(
        &'a self,
        segment: &'a Segment,
        unit_bytes: u64,
        data: Bytes,
    ) -> Pin<Box<dyn Future<Output = Result<(), ConversionIoError>> + Send + 'a>>;
}

impl CompactionIo for ConversionDiskIo {
    fn read_range<'a>(
        &'a self,
        segment: &'a Segment,
        unit_bytes: u64,
        offset: u64,
        length: u32,
    ) -> Pin<Box<dyn Future<Output = Result<Bytes, ConversionIoError>> + Send + 'a>> {
        Box::pin(self.read_segment_range(segment, unit_bytes, offset, length))
    }

    fn write_and_sync<'a>(
        &'a self,
        segment: &'a Segment,
        unit_bytes: u64,
        data: Bytes,
    ) -> Pin<Box<dyn Future<Output = Result<(), ConversionIoError>> + Send + 'a>> {
        Box::pin(async move {
            self.write_segment(segment, unit_bytes, data).await?;
            self.fsync_segment(segment).await
        })
    }
}

#[derive(Debug, thiserror::Error)]
pub enum CompactionIoError {
    #[error("disk I/O error: {0}")]
    Io(#[from] ConversionIoError),
    #[error("compaction source data failed Write Frame CRC verification: {0}")]
    CorruptData(String),
    #[error("compaction EC encode/decode error: {0}")]
    Ec(String),
    #[error("invalid compaction strip geometry: {0}")]
    InvalidGeometry(String),
}

/// Verified payload units gathered across the source strip slice, together
/// with any silently corrupted segments isolated during recovery.
pub(crate) struct VerifiedLiveData {
    /// `(chunk_logical_unit, unit_bytes_payload)` in strictly increasing logical order.
    pub units: Vec<(u32, Bytes)>,
    pub bytes_read: u64,
    /// Corrupt segments on source strips being replaced by this compaction.
    pub corrupt_source_segments: Vec<Segment>,
    /// Corrupt `(strip_sequence, segment)` discovered on untouched neighbor
    /// strips during boundary peeks; these need `unavailable_segments` + RepairStrip.
    pub corrupt_neighbor_segments: Vec<(u16, Segment)>,
}

/// Verify Write Frame header, CRC32C, and `ChunkId` across one contiguous live
/// run `[run]`, optionally bounded by up to `<= 60 KiB` of live prefix/suffix
/// bytes from neighboring strips.
pub fn verify_live_run_frames(
    chunk_id: ChunkId,
    unit_bytes: usize,
    prefix: &[u8],
    run: &[u8],
    suffix: &[u8],
) -> Result<(), String> {
    if run.is_empty() || unit_bytes == 0 || run.len() % unit_bytes != 0 {
        return Err("live run is empty or misaligned to bitmap unit".into());
    }
    if prefix.len() % unit_bytes != 0 || suffix.len() % unit_bytes != 0 {
        return Err("boundary peek buffer is misaligned to bitmap unit".into());
    }
    let mut combined = Vec::with_capacity(prefix.len() + run.len() + suffix.len());
    combined.extend_from_slice(prefix);
    combined.extend_from_slice(run);
    combined.extend_from_slice(suffix);
    let run_start = prefix.len();
    let run_end = run_start + run.len();

    let max_back_units = prefix.len() / unit_bytes;
    for back in 0..=max_back_units {
        let start = run_start - back * unit_bytes;
        if verify_frame_chain(&combined, start, run_start, run_end, unit_bytes, chunk_id) {
            return Ok(());
        }
    }
    Err(format!(
        "no valid Write Frame chain covers {} bytes (tried {} boundary offsets)",
        run.len(),
        max_back_units + 1
    ))
}

fn verify_frame_chain(
    combined: &[u8],
    start: usize,
    run_start: usize,
    run_end: usize,
    unit_bytes: usize,
    chunk_id: ChunkId,
) -> bool {
    let mut pos = start;
    let mut first = true;
    while pos < run_end {
        let Ok(parsed) = parse_frame_views(&[&combined[pos..]], chunk_id) else {
            return false;
        };
        let span = parsed
            .header
            .encoded_length()
            .saturating_add(usize::from(parsed.header.padding_length));
        if span == 0 || span > MAX_FRAME_BYTES || span % unit_bytes != 0 {
            return false;
        }
        let next = pos.saturating_add(span);
        if next > combined.len() {
            return false;
        }
        if first && next <= run_start {
            return false;
        }
        first = false;
        pos = next;
    }
    true
}

async fn read_source_units(
    io: &dyn CompactionIo,
    strips: &[ChunkStrip],
    unit_bytes: u32,
    unit_usize: usize,
    bytes_read: &mut u64,
) -> Result<Vec<(u32, Bytes)>, CompactionIoError> {
    let mut units = Vec::new();
    for strip in strips {
        let live = chunk_bitmap::strip_live_logical_units(strip, unit_bytes)
            .ok_or_else(|| CompactionIoError::InvalidGeometry("invalid source strip bitmap".into()))?;
        for (phys_offset, run_units) in group_physical_runs(strip, unit_bytes, &live)? {
            let len = u32::try_from(run_units.len().saturating_mul(unit_usize))
                .map_err(|_| CompactionIoError::InvalidGeometry("run exceeds u32".into()))?;
            let data = read_strip_range(io, strip, phys_offset, len, None, &[]).await?;
            *bytes_read = bytes_read.saturating_add(u64::from(len));
            for (idx, &logical_unit) in run_units.iter().enumerate() {
                let start = idx * unit_usize;
                units.push((logical_unit, data.slice(start..start + unit_usize)));
            }
        }
    }
    Ok(units)
}

/// Read all live units of `chunk.strips[start_index..end_index]`, verify every
/// Write Frame (using bounded live neighbor peeks at strip boundaries), and
/// recover corrupted mirror/EC slices when redundancy permits.
pub(crate) async fn read_and_verify_source_range(
    io: &dyn CompactionIo,
    chunk: &Chunk,
    start_index: usize,
    end_index: usize,
) -> Result<VerifiedLiveData, CompactionIoError> {
    let chunk_id = chunk
        .id
        .ok_or_else(|| CompactionIoError::InvalidGeometry("chunk missing id".into()))?;
    let unit_bytes = chunk.bitmap_unit_bytes;
    let unit_usize = usize::try_from(unit_bytes)
        .map_err(|_| CompactionIoError::InvalidGeometry("unit_bytes exceeds usize".into()))?;
    let mut bytes_read = 0_u64;
    let mut units = read_source_units(
        io,
        &chunk.strips[start_index..end_index],
        unit_bytes,
        unit_usize,
        &mut bytes_read,
    )
    .await?;
    let mut corrupt_source_segments = Vec::new();
    let mut corrupt_neighbor_segments = Vec::new();

    let max_peek_units = (MAX_FRAME_BYTES / unit_usize).saturating_sub(1);
    let mut run_start_idx = 0_usize;
    while run_start_idx < units.len() {
        let mut run_end_idx = run_start_idx + 1;
        while run_end_idx < units.len() && units[run_end_idx].0 == units[run_end_idx - 1].0 + 1 {
            run_end_idx += 1;
        }
        let prefix_units = if run_start_idx == 0 && start_index > 0 {
            collect_live_prefix_units(
                &chunk.strips[..start_index],
                unit_bytes,
                units[run_start_idx].0,
                max_peek_units,
            )
        } else {
            Vec::new()
        };
        let suffix_units = if run_end_idx == units.len() && end_index < chunk.strips.len() {
            collect_live_suffix_units(
                &chunk.strips[end_index..],
                unit_bytes,
                units[run_end_idx - 1].0,
                max_peek_units,
            )
        } else {
            Vec::new()
        };
        let prefix = read_unit_list(io, &chunk.strips, unit_bytes, &prefix_units, &mut bytes_read).await?;
        let suffix = read_unit_list(
            io,
            &chunk.strips[end_index..],
            unit_bytes,
            &suffix_units,
            &mut bytes_read,
        )
        .await?;
        let run_buf = flatten_units(&units[run_start_idx..run_end_idx], unit_usize);

        if let Err(err) = verify_live_run_frames(chunk_id, unit_usize, &prefix, &run_buf, &suffix) {
            let recovered = recover_corrupt_run(
                io,
                chunk,
                start_index..end_index,
                &prefix_units,
                &prefix,
                &units[run_start_idx..run_end_idx],
                &suffix_units,
                &suffix,
                &mut bytes_read,
            )
            .await
            .map_err(|rec_err| match rec_err {
                CompactionIoError::CorruptData(_) => CompactionIoError::CorruptData(err),
                other => other,
            })?;
            for (slot, bytes) in units[run_start_idx..run_end_idx].iter_mut().zip(recovered.units) {
                slot.1 = bytes;
            }
            for seg in recovered.source_suspects {
                if !corrupt_source_segments.contains(&seg) {
                    corrupt_source_segments.push(seg);
                }
            }
            for item in recovered.neighbor_suspects {
                if !corrupt_neighbor_segments.contains(&item) {
                    corrupt_neighbor_segments.push(item);
                }
            }
        }
        run_start_idx = run_end_idx;
    }

    Ok(VerifiedLiveData {
        units,
        bytes_read,
        corrupt_source_segments,
        corrupt_neighbor_segments,
    })
}

/// Encode and write all target strips to their newly allocated segments and
/// fsync every written segment. Returns total bytes written.
pub(crate) async fn write_compacted_targets(
    io: &dyn CompactionIo,
    replacement_strips: &mut [ChunkStrip],
    units: &[(u32, Bytes)],
    unit_bytes: u32,
) -> Result<u64, CompactionIoError> {
    let unit_usize = usize::try_from(unit_bytes)
        .map_err(|_| CompactionIoError::InvalidGeometry("unit_bytes exceeds usize".into()))?;
    if unit_usize == 0 {
        return Err(CompactionIoError::InvalidGeometry("unit_bytes is zero".into()));
    }
    let mut cursor = 0_usize;
    let mut bytes_written = 0_u64;

    for strip in replacement_strips.iter_mut() {
        let stored_units = chunk_bitmap::popcount(&strip.stored_bitmap) as usize;
        if cursor + stored_units > units.len() {
            return Err(CompactionIoError::InvalidGeometry(
                "target stored_bitmap exceeds verified unit count".into(),
            ));
        }
        let strip_units = &units[cursor..cursor + stored_units];
        cursor += stored_units;
        let strip_unit_bytes = u64::from(strip.unit_kb) * 1024;
        let strip_seq = strip.strip_sequence;

        match strip.strip.as_mut() {
            Some(Strip::MirrorStrip(mirror)) => {
                let payload = Bytes::from(flatten_units(strip_units, unit_usize));
                for segment in &mirror.segments {
                    io.write_and_sync(segment, strip_unit_bytes, payload.clone())
                        .await?;
                    bytes_written = bytes_written.saturating_add(payload.len() as u64);
                }
            }
            Some(Strip::EcStrip(ec)) => {
                let written =
                    write_ec_target(io, strip_seq, ec, strip_units, unit_usize, strip_unit_bytes).await?;
                bytes_written = bytes_written.saturating_add(written);
                ec.ec_state = EcState::Parity as i32;
            }
            None => {
                return Err(CompactionIoError::InvalidGeometry(
                    "target strip has no body".into(),
                ));
            }
        }
    }
    if cursor != units.len() {
        return Err(CompactionIoError::InvalidGeometry(
            "verified units do not match target stored_bitmap totals".into(),
        ));
    }
    Ok(bytes_written)
}

async fn write_ec_target(
    io: &dyn CompactionIo,
    strip_sequence: u16,
    ec: &crowdb_protocol::chunkdb::rpc::EcStrip,
    strip_units: &[(u32, Bytes)],
    unit_usize: usize,
    strip_unit_bytes: u64,
) -> Result<u64, CompactionIoError> {
    let data_num = usize::try_from(ec.data_num)
        .map_err(|_| CompactionIoError::InvalidGeometry("data_num overflows usize".into()))?;
    let code_num = usize::try_from(ec.code_num)
        .map_err(|_| CompactionIoError::InvalidGeometry("code_num overflows usize".into()))?;
    if data_num == 0 || code_num == 0 || ec.segments.len() != data_num.saturating_add(code_num) {
        return Err(CompactionIoError::InvalidGeometry(
            "EC target segment count does not match data_num + code_num".into(),
        ));
    }
    let shard_bytes = usize::try_from(u64::from(ec.segments[0].unit_count).saturating_mul(strip_unit_bytes))
        .map_err(|_| CompactionIoError::InvalidGeometry("shard_bytes overflows usize".into()))?;
    let units_per_shard = shard_bytes / unit_usize;
    if shard_bytes == 0
        || units_per_shard == 0
        || strip_units.len() > data_num.saturating_mul(units_per_shard)
    {
        return Err(CompactionIoError::InvalidGeometry(
            "EC target unit count exceeds strip shard geometry".into(),
        ));
    }
    let mut parity = IncrementalParity::new(EcScheme::new(data_num, code_num))
        .map_err(|err| CompactionIoError::Ec(err.to_string()))?;
    let mut bytes_written = 0_u64;

    for (shard_idx, chunk_units) in strip_units.chunks(units_per_shard).enumerate() {
        let buf = flatten_units(chunk_units, unit_usize);
        if buf.len() == shard_bytes {
            parity
                .push(&buf)
                .map_err(|err| CompactionIoError::Ec(err.to_string()))?;
        } else {
            parity
                .push_partial(&buf)
                .map_err(|err| CompactionIoError::Ec(err.to_string()))?;
        }
        let data = Bytes::from(buf);
        io.write_and_sync(&ec.segments[shard_idx], strip_unit_bytes, data.clone())
            .await?;
        bytes_written = bytes_written.saturating_add(data.len() as u64);
    }

    let parity_shards = parity
        .finish()
        .map_err(|err| CompactionIoError::Ec(err.to_string()))?;
    if parity_shards.len() != code_num {
        return Err(CompactionIoError::Ec(format!(
            "strip {strip_sequence} generated {} parity shards, expected {code_num}",
            parity_shards.len()
        )));
    }
    for (idx, shard) in parity_shards.into_iter().enumerate() {
        let data = Bytes::from(shard);
        io.write_and_sync(&ec.segments[data_num + idx], strip_unit_bytes, data.clone())
            .await?;
        bytes_written = bytes_written.saturating_add(data.len() as u64);
    }
    Ok(bytes_written)
}

pub(super) fn flatten_units(units: &[(u32, Bytes)], unit_usize: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(units.len() * unit_usize);
    for (_, block) in units {
        out.extend_from_slice(block);
    }
    out
}

fn group_physical_runs(
    strip: &ChunkStrip,
    unit_bytes: u32,
    live_units: &[u32],
) -> Result<Vec<(u64, Vec<u32>)>, CompactionIoError> {
    let unit_u64 = u64::from(unit_bytes);
    let mut runs: Vec<(u64, Vec<u32>)> = Vec::new();
    let mut next_expected_phys = 0_u64;
    for &logical_unit in live_units {
        let byte_start = u64::from(logical_unit) * unit_u64;
        let (phys_start, _) =
            chunk_bitmap::logical_range_to_physical(strip, unit_bytes, byte_start, byte_start + unit_u64)
                .ok_or_else(|| {
                    CompactionIoError::InvalidGeometry("live unit failed logical-to-physical lookup".into())
                })?;
        if let Some(last) = runs.last_mut() {
            if phys_start == next_expected_phys {
                last.1.push(logical_unit);
                next_expected_phys += unit_u64;
                continue;
            }
        }
        runs.push((phys_start, vec![logical_unit]));
        next_expected_phys = phys_start + unit_u64;
    }
    Ok(runs)
}

fn collect_live_prefix_units(
    prefix_strips: &[ChunkStrip],
    unit_bytes: u32,
    first_unit: u32,
    max_units: usize,
) -> Vec<(usize, u32)> {
    if first_unit == 0 || max_units == 0 {
        return Vec::new();
    }
    let mut result = Vec::new();
    let mut cursor = first_unit - 1;
    let mut strip_idx = prefix_strips.len();
    let unit_u64 = u64::from(unit_bytes);
    while result.len() < max_units && strip_idx > 0 {
        strip_idx -= 1;
        let strip = &prefix_strips[strip_idx];
        let Some(live) = chunk_bitmap::strip_live_logical_units(strip, unit_bytes) else {
            break;
        };
        let Some((s_start, s_end)) = chunk_bitmap::strip_logical_bytes(strip, unit_bytes) else {
            break;
        };
        if u64::from(cursor) * unit_u64 >= s_end {
            break;
        }
        while result.len() < max_units {
            let byte_pos = u64::from(cursor) * unit_u64;
            if byte_pos < s_start {
                break;
            }
            if live.binary_search(&cursor).is_err() {
                result.reverse();
                return result;
            }
            result.push((strip_idx, cursor));
            if cursor == 0 {
                result.reverse();
                return result;
            }
            cursor -= 1;
        }
    }
    result.reverse();
    result
}

fn collect_live_suffix_units(
    suffix_strips: &[ChunkStrip],
    unit_bytes: u32,
    last_unit: u32,
    max_units: usize,
) -> Vec<(usize, u32)> {
    if max_units == 0 {
        return Vec::new();
    }
    let mut result = Vec::new();
    let mut cursor = last_unit.saturating_add(1);
    let unit_u64 = u64::from(unit_bytes);
    for (rel_idx, strip) in suffix_strips.iter().enumerate() {
        let Some(live) = chunk_bitmap::strip_live_logical_units(strip, unit_bytes) else {
            break;
        };
        let Some((s_start, s_end)) = chunk_bitmap::strip_logical_bytes(strip, unit_bytes) else {
            break;
        };
        if u64::from(cursor) * unit_u64 < s_start {
            break;
        }
        while result.len() < max_units {
            let byte_pos = u64::from(cursor) * unit_u64;
            if byte_pos >= s_end {
                break;
            }
            if live.binary_search(&cursor).is_err() {
                return result;
            }
            result.push((rel_idx, cursor));
            cursor = cursor.saturating_add(1);
        }
        if result.len() >= max_units {
            break;
        }
    }
    result
}

async fn read_unit_list(
    io: &dyn CompactionIo,
    strips: &[ChunkStrip],
    unit_bytes: u32,
    unit_refs: &[(usize, u32)],
    bytes_read: &mut u64,
) -> Result<Vec<u8>, CompactionIoError> {
    if unit_refs.is_empty() {
        return Ok(Vec::new());
    }
    let unit_u64 = u64::from(unit_bytes);
    let mut out = Vec::with_capacity(unit_refs.len() * unit_bytes as usize);
    let mut i = 0_usize;
    while i < unit_refs.len() {
        let (strip_idx, first_u) = unit_refs[i];
        let strip = &strips[strip_idx];
        let mut j = i + 1;
        while j < unit_refs.len() && unit_refs[j].0 == strip_idx && unit_refs[j].1 == unit_refs[j - 1].1 + 1 {
            j += 1;
        }
        let start = u64::from(first_u) * unit_u64;
        let end = u64::from(unit_refs[j - 1].1 + 1) * unit_u64;
        let (phys_start, phys_end) = chunk_bitmap::logical_range_to_physical(strip, unit_bytes, start, end)
            .ok_or_else(|| {
            CompactionIoError::InvalidGeometry("neighbor peek outside stored range".into())
        })?;
        let len = u32::try_from(phys_end - phys_start)
            .map_err(|_| CompactionIoError::InvalidGeometry("neighbor peek exceeds u32".into()))?;
        let data = read_strip_range(io, strip, phys_start, len, None, &[]).await?;
        *bytes_read = bytes_read.saturating_add(u64::from(len));
        out.extend_from_slice(&data);
        i = j;
    }
    Ok(out)
}

pub(super) async fn read_strip_range(
    io: &dyn CompactionIo,
    strip: &ChunkStrip,
    phys_offset: u64,
    length: u32,
    specific_replica: Option<usize>,
    excluded_ec_shards: &[usize],
) -> Result<Bytes, CompactionIoError> {
    let strip_unit_bytes = u64::from(strip.unit_kb) * 1024;
    match &strip.strip {
        Some(Strip::MirrorStrip(mirror)) => {
            if let Some(idx) = specific_replica {
                let segment = mirror.segments.get(idx).ok_or_else(|| {
                    CompactionIoError::InvalidGeometry("mirror replica index out of bounds".into())
                })?;
                if strip.unavailable_segments.contains(segment) {
                    return Err(CompactionIoError::Io(ConversionIoError::Io(
                        "requested mirror replica is unavailable".into(),
                    )));
                }
                return io
                    .read_range(segment, strip_unit_bytes, phys_offset, length)
                    .await
                    .map_err(CompactionIoError::Io);
            }
            let mut last_err = None;
            for segment in &mirror.segments {
                if strip.unavailable_segments.contains(segment) {
                    continue;
                }
                match io
                    .read_range(segment, strip_unit_bytes, phys_offset, length)
                    .await
                {
                    Ok(data) => return Ok(data),
                    Err(err) => last_err = Some(err),
                }
            }
            Err(CompactionIoError::Io(last_err.unwrap_or_else(|| {
                ConversionIoError::Io("no available mirror replica".into())
            })))
        }
        Some(Strip::EcStrip(ec)) => {
            read_ec_range(
                io,
                strip,
                ec,
                strip_unit_bytes,
                phys_offset,
                length,
                excluded_ec_shards,
            )
            .await
        }
        None => Err(CompactionIoError::InvalidGeometry("strip has no body".into())),
    }
}

async fn read_ec_range(
    io: &dyn CompactionIo,
    strip: &ChunkStrip,
    ec: &crowdb_protocol::chunkdb::rpc::EcStrip,
    strip_unit_bytes: u64,
    phys_offset: u64,
    length: u32,
    excluded_shards: &[usize],
) -> Result<Bytes, CompactionIoError> {
    let data_num = usize::try_from(ec.data_num)
        .map_err(|_| CompactionIoError::InvalidGeometry("data_num overflows".into()))?;
    let code_num = usize::try_from(ec.code_num)
        .map_err(|_| CompactionIoError::InvalidGeometry("code_num overflows".into()))?;
    if data_num == 0 || code_num == 0 || ec.segments.len() != data_num.saturating_add(code_num) {
        return Err(CompactionIoError::InvalidGeometry(
            "EC strip segment count does not match data_num + code_num".into(),
        ));
    }
    let shard_bytes = u64::from(ec.segments[0].unit_count).saturating_mul(strip_unit_bytes);
    if shard_bytes == 0 {
        return Err(CompactionIoError::InvalidGeometry("EC shard size is zero".into()));
    }
    let end = phys_offset
        .checked_add(u64::from(length))
        .ok_or_else(|| CompactionIoError::InvalidGeometry("EC read end overflows".into()))?;
    let mut output = Vec::with_capacity(length as usize);
    let mut cursor = phys_offset;
    while cursor < end {
        let shard_idx = usize::try_from(cursor / shard_bytes)
            .map_err(|_| CompactionIoError::InvalidGeometry("shard index overflows".into()))?;
        if shard_idx >= data_num {
            return Err(CompactionIoError::InvalidGeometry(
                "EC physical offset exceeds data shard count".into(),
            ));
        }
        let local_start = cursor % shard_bytes;
        let part_len = u32::try_from((end - cursor).min(shard_bytes - local_start))
            .map_err(|_| CompactionIoError::InvalidGeometry("slice overflows u32".into()))?;
        let segment = &ec.segments[shard_idx];
        let (direct, direct_io_err) =
            if excluded_shards.contains(&shard_idx) || strip.unavailable_segments.contains(segment) {
                (None, None)
            } else {
                match io
                    .read_range(segment, strip_unit_bytes, local_start, part_len)
                    .await
                {
                    Ok(data) => (Some(data), None),
                    Err(err) => (None, Some(err)),
                }
            };
        if let Some(data) = direct {
            output.extend_from_slice(&data);
        } else {
            let recovered = decode_ec_slice(
                io,
                strip,
                ec,
                strip_unit_bytes,
                shard_bytes,
                shard_idx,
                local_start,
                part_len,
                excluded_shards,
                direct_io_err,
            )
            .await?;
            output.extend_from_slice(&recovered);
        }
        cursor += u64::from(part_len);
    }
    Ok(Bytes::from(output))
}

#[allow(clippy::too_many_arguments)]
async fn decode_ec_slice(
    io: &dyn CompactionIo,
    strip: &ChunkStrip,
    ec: &crowdb_protocol::chunkdb::rpc::EcStrip,
    strip_unit_bytes: u64,
    shard_bytes: u64,
    target: usize,
    offset: u64,
    length: u32,
    excluded_shards: &[usize],
    direct_io_err: Option<ConversionIoError>,
) -> Result<Vec<u8>, CompactionIoError> {
    if ec.ec_state != EcState::Parity as i32 {
        if let Some(io_err) = direct_io_err {
            return Err(CompactionIoError::Io(io_err));
        }
        return Err(CompactionIoError::Ec("EC strip has no durable parity".into()));
    }
    let data_num = usize::try_from(ec.data_num)
        .map_err(|_| CompactionIoError::InvalidGeometry("data_num overflows".into()))?;
    let code_num = usize::try_from(ec.code_num)
        .map_err(|_| CompactionIoError::InvalidGeometry("code_num overflows".into()))?;
    let scheme = EcScheme::new(data_num, code_num);
    let sealed_bytes = if strip.sealed_length != 0 {
        u64::from(strip.sealed_length) * 1024
    } else {
        u64::from(strip.capacity) * 1024
    };
    let mut shards: Vec<Option<Vec<u8>>> = vec![None; scheme.total_blocks()];
    let mut available = 0_usize;
    let mut last_io_err = direct_io_err;
    for (idx, segment) in ec.segments.iter().enumerate() {
        if available >= data_num {
            break;
        }
        if idx == target || excluded_shards.contains(&idx) || strip.unavailable_segments.contains(segment) {
            continue;
        }
        let actual = if idx < data_num {
            sealed_bytes
                .saturating_sub(idx as u64 * shard_bytes)
                .min(shard_bytes)
        } else {
            sealed_bytes.min(shard_bytes)
        };
        if offset >= actual {
            shards[idx] = Some(vec![0; length as usize]);
            available += 1;
            continue;
        }
        let phys_len = u32::try_from(u64::from(length).min(actual - offset)).unwrap_or(length);
        match io.read_range(segment, strip_unit_bytes, offset, phys_len).await {
            Ok(data) => {
                let mut slice = vec![0; length as usize];
                slice[..data.len()].copy_from_slice(&data);
                shards[idx] = Some(slice);
                available += 1;
            }
            Err(err) => last_io_err = Some(err),
        }
    }
    if available < data_num {
        if let Some(io_err) = last_io_err {
            return Err(CompactionIoError::Io(io_err));
        }
        return Err(CompactionIoError::Ec(
            "insufficient shards for EC recovery".into(),
        ));
    }
    let decoded = decode(scheme, shards).map_err(|err| CompactionIoError::Ec(err.to_string()))?;
    Ok(decoded[target].clone())
}
