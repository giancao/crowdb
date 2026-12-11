// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Public self-validating write frame encoding and location arithmetic.

use super::{
    frame_id_type, frame_length, ChunkId, FrameCodec, FrameError, FrameExtension, FrameHeader, FrameType,
    FRAME_FLAG_CONTINUATION, FRAME_FLAG_EXTENDED, FRAME_FLAG_PADDED, FRAME_FOOTER_BYTES, FRAME_HEADER_BYTES,
    FRAME_MAGIC, MAX_FRAME_PAYLOAD_BYTES,
};

/// Encode one untransformed frame without a clear part or frame extension.
///
/// # Errors
///
/// Returns [`FrameError::PayloadTooLarge`] when `payload` cannot fit one frame.
pub fn encode_frame(
    frame_type: FrameType,
    chunk_id: ChunkId,
    payload: &[u8],
    write_time_debug_ms: u64,
) -> Result<Vec<u8>, FrameError> {
    let mut header = [0; FRAME_HEADER_BYTES];
    let mut footer = [0; FRAME_FOOTER_BYTES];
    encode_frame_regions(
        frame_type,
        chunk_id,
        payload,
        write_time_debug_ms,
        &mut header,
        &mut footer,
    )?;
    let mut frame = Vec::with_capacity(header.len() + payload.len() + footer.len());
    frame.extend_from_slice(&header);
    frame.extend_from_slice(payload);
    frame.extend_from_slice(&footer);
    Ok(frame)
}

/// Encode one frame whose payload starts with a clear part. With `compress`,
/// the remaining body is stored as LZ4 only when that is strictly smaller.
///
/// # Errors
/// Returns an error when the parts cannot be one frame's payload or the type
/// disagrees with a chunk id.
pub fn encode_frame_parts(
    frame_type: FrameType,
    extension: FrameExtension,
    chunk_id: ChunkId,
    clear: &[u8],
    body: &[u8],
    compress: bool,
    write_time_debug_ms: u64,
) -> Result<Vec<u8>, FrameError> {
    let capacity = super::MAX_FRAME_BYTES
        - FRAME_FOOTER_BYTES
        - match extension {
            FrameExtension::None => FRAME_HEADER_BYTES,
            _ => super::FRAME_EXTENDED_HEADER_BYTES,
        };
    let logical = clear
        .len()
        .checked_add(body.len())
        .ok_or(FrameError::LengthOverflow)?;
    if logical > capacity {
        return Err(FrameError::PayloadTooLarge);
    }
    let packed = if compress && !body.is_empty() {
        let packed = lz4_flex::block::compress(body);
        (packed.len() < body.len()).then_some(packed)
    } else {
        None
    };
    let stored = packed.as_deref().unwrap_or(body);
    let header = FrameHeader {
        frame_type,
        extension,
        codec: if packed.is_some() {
            FrameCodec::Lz4
        } else {
            FrameCodec::None
        },
        stored_bytes: u16::try_from(clear.len() + stored.len()).map_err(|_| FrameError::PayloadTooLarge)?,
        clear_bytes: u16::try_from(clear.len()).map_err(|_| FrameError::PayloadTooLarge)?,
        raw_bytes: u16::try_from(body.len()).map_err(|_| FrameError::PayloadTooLarge)?,
        padding_length: 0,
    };
    encode_stored_frame(header, chunk_id, clear, stored, write_time_debug_ms)
}

/// Encode a frame from an already transformed body described by `header`.
///
/// # Errors
/// Returns an error when the header disagrees with the supplied parts or id.
pub fn encode_stored_frame(
    header: FrameHeader,
    chunk_id: ChunkId,
    clear: &[u8],
    stored_body: &[u8],
    write_time_debug_ms: u64,
) -> Result<Vec<u8>, FrameError> {
    if usize::from(header.clear_bytes) != clear.len()
        || usize::from(header.stored_bytes) != clear.len() + stored_body.len()
    {
        return Err(FrameError::InvalidPayloadLengths);
    }
    super::validate_header(&header)?;
    check_id_type(header.frame_type, chunk_id)?;
    let length = frame_length(header)?;
    let mut frame = vec![0; header.header_bytes()];
    frame.reserve_exact(length - frame.len());
    write_header_region(&mut frame, &header);
    frame.extend_from_slice(clear);
    frame.extend_from_slice(stored_body);
    let checksum = crc32c_parts([frame.as_slice()]);
    let mut footer = [0; FRAME_FOOTER_BYTES];
    write_frame_footer(checksum, chunk_id, write_time_debug_ms, &mut footer)?;
    frame.extend_from_slice(&footer);
    frame.resize(length, 0);
    Ok(frame)
}

/// Encode one canonical frame into caller-owned header and footer regions.
///
/// The payload is read in place and is never copied. Native receive owners use
/// this to fill framing bytes reserved around socket-written payload.
///
/// # Errors
///
/// Returns an error for an oversized payload or incorrectly sized regions.
pub fn encode_frame_regions(
    frame_type: FrameType,
    chunk_id: ChunkId,
    payload: &[u8],
    write_time_debug_ms: u64,
    header_region: &mut [u8],
    footer_region: &mut [u8],
) -> Result<(), FrameError> {
    check_id_type(frame_type, chunk_id)?;
    prepare_frame_regions(
        frame_type,
        payload,
        write_time_debug_ms,
        header_region,
        footer_region,
    )?;
    set_frame_chunk_id(chunk_id, footer_region)
}

/// Prepare the frame header, CRC and write time before its destination chunk
/// is known. The CRC covers the header and payload; the id is checked
/// separately against the expected location when the frame is read. The
/// frame type must be the type of the chunk that finally receives the frame.
///
/// # Errors
/// Returns an error for an oversized payload or incorrectly sized regions.
pub fn prepare_frame_regions(
    frame_type: FrameType,
    payload: &[u8],
    write_time_debug_ms: u64,
    header_region: &mut [u8],
    footer_region: &mut [u8],
) -> Result<(), FrameError> {
    if frame_type == FrameType::Stream {
        return Err(FrameError::InvalidExtension);
    }
    if header_region.len() != FRAME_HEADER_BYTES || footer_region.len() != FRAME_FOOTER_BYTES {
        return Err(FrameError::InvalidRegionLength);
    }
    if payload.len() > MAX_FRAME_PAYLOAD_BYTES {
        return Err(FrameError::PayloadTooLarge);
    }
    let header = FrameHeader::plain(frame_type, FrameExtension::None, payload.len())?;
    write_header_region(header_region, &header);
    let checksum = crc32c_parts([&*header_region, payload]);
    footer_region[..4].copy_from_slice(&checksum.to_le_bytes());
    set_frame_write_time(write_time_debug_ms, footer_region)
}

/// Frame payload views without copying their bytes into a contiguous allocation.
///
/// # Errors
/// Returns an error when the total payload cannot fit one canonical frame.
pub fn encode_frame_views(
    frame_type: FrameType,
    chunk_id: ChunkId,
    payload: Vec<bytes::Bytes>,
    write_time_debug_ms: u64,
) -> Result<Vec<bytes::Bytes>, FrameError> {
    encode_frame_views_with_padding(frame_type, chunk_id, payload, write_time_debug_ms, 0)
}

/// Encode the header, payload views and footer. The caller supplies the declared trailing
/// padding separately when submitting the allocation to disk.
/// # Errors
/// Rejects invalid frame geometry or identity.
pub fn encode_frame_views_with_padding(
    frame_type: FrameType,
    chunk_id: ChunkId,
    payload: Vec<bytes::Bytes>,
    write_time_debug_ms: u64,
    padding_length: u16,
) -> Result<Vec<bytes::Bytes>, FrameError> {
    if frame_type == FrameType::Stream {
        return Err(FrameError::InvalidExtension);
    }
    check_id_type(frame_type, chunk_id)?;
    let length = payload.iter().try_fold(0usize, |total, view| {
        total.checked_add(view.len()).ok_or(FrameError::LengthOverflow)
    })?;
    if length > MAX_FRAME_PAYLOAD_BYTES {
        return Err(FrameError::PayloadTooLarge);
    }
    let mut header = FrameHeader::plain(frame_type, FrameExtension::None, length)?;
    header.padding_length = padding_length;
    super::validate_header(&header)?;
    let mut header_region = [0; FRAME_HEADER_BYTES];
    let mut footer_region = [0; FRAME_FOOTER_BYTES];
    write_header_region(&mut header_region, &header);
    let checksum = crc32c_parts(
        std::iter::once(header_region.as_slice()).chain(payload.iter().map(bytes::Bytes::as_ref)),
    );
    write_frame_footer(checksum, chunk_id, write_time_debug_ms, &mut footer_region)?;
    let mut views = Vec::with_capacity(payload.len() + 2);
    views.push(bytes::Bytes::copy_from_slice(&header_region));
    views.extend(payload);
    views.push(bytes::Bytes::copy_from_slice(&footer_region));
    Ok(views)
}

/// Add padding to a prepared ordinary Shared frame before its views are published.
/// The change to the header CRC is shifted past the existing payload without rereading it.
/// # Errors
/// Rejects invalid frame regions or an out-of-range disk span.
pub fn set_prepared_frame_padding(
    header: &mut [u8],
    footer: &mut [u8],
    padding_length: u16,
) -> Result<(), FrameError> {
    if header.len() != FRAME_HEADER_BYTES || footer.len() != FRAME_FOOTER_BYTES {
        return Err(FrameError::InvalidRegionLength);
    }
    let mut fields = super::parse_header(header)?;
    if fields.padding_length == padding_length {
        return Ok(());
    }
    fields.padding_length = padding_length;
    super::validate_header(&fields)?;
    let old_header_crc = crc32c_parts([&*header]);
    write_header_region(header, &fields);
    let delta = old_header_crc ^ crc32c_parts([&*header]);
    let crc = u32::from_le_bytes([footer[0], footer[1], footer[2], footer[3]]);
    let updated = crowdb_common::ec_isal::crc32c_combine(delta, 0, u64::from(fields.stored_bytes)) ^ crc;
    footer[..4].copy_from_slice(&updated.to_le_bytes());
    Ok(())
}

/// Set the destination id after the frame header and CRC are prepared.
///
/// # Errors
/// Returns an error for an incorrectly sized footer region.
pub fn set_frame_chunk_id(chunk_id: ChunkId, footer_region: &mut [u8]) -> Result<(), FrameError> {
    if footer_region.len() != FRAME_FOOTER_BYTES {
        return Err(FrameError::InvalidRegionLength);
    }
    footer_region[4..12].copy_from_slice(&chunk_id.high.to_be_bytes());
    footer_region[12..20].copy_from_slice(&chunk_id.low.to_be_bytes());
    Ok(())
}

/// Set the writer's time, the low 48 bits of its Unix time in milliseconds.
/// No CRC covers it: each writer of the same header and payload fills its
/// own when it places the frame.
///
/// # Errors
/// Returns an error for an incorrectly sized footer region.
pub fn set_frame_write_time(write_time_debug_ms: u64, footer_region: &mut [u8]) -> Result<(), FrameError> {
    if footer_region.len() != FRAME_FOOTER_BYTES {
        return Err(FrameError::InvalidRegionLength);
    }
    footer_region[20..26].copy_from_slice(&(write_time_debug_ms & super::WRITE_TIME_MASK).to_le_bytes()[..6]);
    Ok(())
}

/// Encode an object as its consecutive frame sequence.
///
/// Every interior frame has the maximum payload and the final frame is
/// variable sized. An empty payload has no frame because it has no durable
/// object location.
///
/// # Errors
///
/// Returns an error if an individual frame cannot be encoded.
pub fn encode_frames(
    frame_type: FrameType,
    chunk_id: ChunkId,
    payload: &[u8],
    write_time_debug_ms: u64,
) -> Result<Vec<Vec<u8>>, FrameError> {
    payload
        .chunks(MAX_FRAME_PAYLOAD_BYTES)
        .map(|part| encode_frame(frame_type, chunk_id, part, write_time_debug_ms))
        .collect()
}

/// Write a validated header into a caller-owned region of exactly
/// `header.header_bytes()` bytes. Writers that keep the payload in place use
/// this with [`write_frame_footer`] and compute the CRC themselves.
///
/// # Errors
/// Returns an error for an inconsistent header or an incorrectly sized region.
pub fn write_frame_header(header: &FrameHeader, region: &mut [u8]) -> Result<(), FrameError> {
    if region.len() != header.header_bytes() {
        return Err(FrameError::InvalidRegionLength);
    }
    super::validate_header(header)?;
    write_header_region(region, header);
    Ok(())
}

/// Write the CRC32C of the header and stored payload, then the owner id and
/// the writer's time.
///
/// # Errors
/// Returns an error for an incorrectly sized footer region.
pub fn write_frame_footer(
    crc: u32,
    id: ChunkId,
    write_time_debug_ms: u64,
    footer_region: &mut [u8],
) -> Result<(), FrameError> {
    set_frame_chunk_id(id, footer_region)?;
    set_frame_write_time(write_time_debug_ms, footer_region)?;
    footer_region[..4].copy_from_slice(&crc.to_le_bytes());
    Ok(())
}

/// A frame on a chunk carries that chunk's type; a local id leaves it to the writer.
pub(super) fn check_id_type(frame_type: FrameType, id: ChunkId) -> Result<(), FrameError> {
    match frame_id_type(id) {
        Ok(None) => Ok(()),
        Ok(Some(id_type)) if id_type == frame_type => Ok(()),
        _ => Err(FrameError::TypeMismatch),
    }
}

/// `region` is exactly `header.header_bytes()` long.
pub(super) fn write_header_region(region: &mut [u8], header: &FrameHeader) {
    region[0..2].copy_from_slice(&FRAME_MAGIC);
    region[2] = header.frame_type as u8;
    region[3] = match header.extension {
        FrameExtension::None => 0,
        FrameExtension::First { .. } => FRAME_FLAG_EXTENDED,
        FrameExtension::Continuation { .. } => FRAME_FLAG_EXTENDED | FRAME_FLAG_CONTINUATION,
    };
    if header.padding_length != 0 {
        region[3] |= FRAME_FLAG_PADDED;
    }
    region[4] = header.codec as u8;
    region[5..7].copy_from_slice(&header.stored_bytes.to_le_bytes());
    let clear_or_padding = if header.padding_length == 0 {
        header.clear_bytes
    } else {
        header.padding_length
    };
    region[7..9].copy_from_slice(&clear_or_padding.to_le_bytes());
    region[9..11].copy_from_slice(&header.raw_bytes.to_le_bytes());
    let (value, number) = match header.extension {
        FrameExtension::None => return,
        FrameExtension::First {
            total_bytes,
            frame_count,
        } => (total_bytes, frame_count),
        FrameExtension::Continuation {
            first_offset,
            ordinal,
        } => (first_offset, ordinal),
    };
    region[11..19].copy_from_slice(&value.to_le_bytes());
    region[19..23].copy_from_slice(&number.to_le_bytes());
}

pub(super) fn crc32c_parts<'a>(parts: impl IntoIterator<Item = &'a [u8]>) -> u32 {
    let mut crc = 0_u32;
    for bytes in parts {
        crc = crowdb_common::ec_isal::crc32c_update(crc, bytes);
    }
    crc
}
