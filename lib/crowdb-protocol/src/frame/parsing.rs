// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Public self-validating write frame encoding and location arithmetic.

use std::borrow::Cow;

use super::encoding::{check_id_type, crc32c_parts};
use super::{
    frame_type_from, ChunkId, FrameCodec, FrameError, FrameExtension, FrameHeader, ParsedFrame,
    ParsedFrameViews, FRAME_EXTENDED_HEADER_BYTES, FRAME_FLAG_CONTINUATION, FRAME_FLAG_EXTENDED,
    FRAME_FLAG_PADDED, FRAME_FOOTER_BYTES, FRAME_HEADER_BYTES, FRAME_HEADER_PREFIX_BYTES, FRAME_MAGIC,
    MAX_FRAME_BYTES,
};

impl ParsedFrame<'_> {
    /// Leading payload bytes that were stored as written.
    #[must_use]
    pub fn clear_part(&self) -> &[u8] {
        &self.payload[..usize::from(self.header.clear_bytes)]
    }

    /// The payload after its clear part, as stored.
    #[must_use]
    pub fn stored_body(&self) -> &[u8] {
        &self.payload[usize::from(self.header.clear_bytes)..]
    }

    /// The payload with its transformed part decoded.
    ///
    /// # Errors
    /// Returns an error when the stored bytes do not decode to the recorded length.
    pub fn decode(&self) -> Result<Cow<'_, [u8]>, FrameError> {
        if self.header.codec == FrameCodec::None {
            return Ok(Cow::Borrowed(self.payload));
        }
        let clear = self.clear_part();
        let mut decoded = vec![0; self.header.decoded_bytes()];
        decoded[..clear.len()].copy_from_slice(clear);
        let written = lz4_flex::block::decompress_into(self.stored_body(), &mut decoded[clear.len()..])
            .map_err(|_| FrameError::CorruptPayload)?;
        if written != usize::from(self.header.raw_bytes) {
            return Err(FrameError::CorruptPayload);
        }
        Ok(Cow::Owned(decoded))
    }
}

/// Verify a frame over ordered views without assembling its payload.
///
/// # Errors
/// Returns an error for an incomplete, malformed, or corrupt frame.
pub fn parse_frame_views(
    views: &[&[u8]],
    expected_chunk_id: ChunkId,
) -> Result<ParsedFrameViews, FrameError> {
    parse_views(views, expected_chunk_id, true)
}

/// Verify location-addressed views through the footer without fetching padding.
/// # Errors
/// Rejects incomplete encoded content, bad geometry, identity or CRC.
pub fn parse_frame_content_views(
    views: &[&[u8]],
    expected_chunk_id: ChunkId,
) -> Result<ParsedFrameViews, FrameError> {
    parse_views(views, expected_chunk_id, false)
}

fn parse_views(
    views: &[&[u8]],
    expected_chunk_id: ChunkId,
    require_padding: bool,
) -> Result<ParsedFrameViews, FrameError> {
    let mut prefix = [0_u8; FRAME_HEADER_PREFIX_BYTES];
    copy_view_range(views, 0, &mut prefix)?;
    let length = frame_length_from_prefix(&prefix)?;
    let mut header_bytes = [0_u8; FRAME_EXTENDED_HEADER_BYTES];
    let header_size = header_size_of(prefix[3]);
    copy_view_range(views, 0, &mut header_bytes[..header_size])?;
    let header = parse_header(&header_bytes[..header_size])?;
    let available = views
        .iter()
        .fold(0_usize, |total, view| total.saturating_add(view.len()));
    let required_bytes = if require_padding {
        length
    } else {
        header.encoded_length()
    };
    if available < required_bytes {
        return Err(FrameError::Incomplete { required_bytes });
    }
    let footer_start = header.encoded_length() - FRAME_FOOTER_BYTES;
    let mut footer = [0_u8; FRAME_FOOTER_BYTES];
    copy_view_range(views, footer_start, &mut footer)?;
    let mut crc = 0_u32;
    let mut cursor = 0_usize;
    for view in views {
        let included = footer_start.saturating_sub(cursor).min(view.len());
        if included > 0 {
            crc = crowdb_common::ec_isal::crc32c_update(crc, &view[..included]);
        }
        cursor = cursor.saturating_add(view.len());
        if cursor >= footer_start {
            break;
        }
    }
    let (chunk_id, write_time_debug_ms) = check_footer(&footer, crc, &header, expected_chunk_id)?;
    Ok(ParsedFrameViews {
        header,
        chunk_id,
        write_time_debug_ms,
        physical_length: length,
    })
}

fn copy_view_range(views: &[&[u8]], start: usize, target: &mut [u8]) -> Result<(), FrameError> {
    let required_bytes = start.saturating_add(target.len());
    let mut cursor = 0_usize;
    let mut copied = 0_usize;
    for view in views {
        let view_end = cursor.saturating_add(view.len());
        if view_end > start && copied < target.len() {
            let from = start.saturating_sub(cursor);
            let count = (view.len() - from).min(target.len() - copied);
            target[copied..copied + count].copy_from_slice(&view[from..from + count]);
            copied += count;
        }
        cursor = view_end;
        if copied == target.len() {
            return Ok(());
        }
    }
    Err(FrameError::Incomplete { required_bytes })
}

/// CRC first, then the id and the type it implies. Returns the id and the
/// writer's time, which nothing checks.
fn check_footer(
    footer: &[u8],
    crc: u32,
    header: &FrameHeader,
    expected_chunk_id: ChunkId,
) -> Result<(ChunkId, u64), FrameError> {
    if crc != u32::from_le_bytes([footer[0], footer[1], footer[2], footer[3]]) {
        return Err(FrameError::ChecksumMismatch);
    }
    let mut high = [0; 8];
    let mut low = [0; 8];
    high.copy_from_slice(&footer[4..12]);
    low.copy_from_slice(&footer[12..20]);
    let chunk_id = ChunkId {
        high: u64::from_be_bytes(high),
        low: u64::from_be_bytes(low),
    };
    if chunk_id != expected_chunk_id {
        return Err(FrameError::ChunkIdMismatch);
    }
    check_id_type(header.frame_type, chunk_id)?;
    let mut time = [0; 8];
    time[..6].copy_from_slice(&footer[20..26]);
    Ok((chunk_id, u64::from_le_bytes(time)))
}

/// Parse and verify one complete frame. The expected id is mandatory so
/// a valid frame copied from a different chunk is rejected. The payload is
/// returned as stored; nothing is decompressed here.
///
/// # Errors
///
/// Returns an error when the frame is incomplete, malformed, belongs to a
/// different id, or fails its CRC32C verification.
pub fn parse_frame(bytes: &[u8], expected_chunk_id: ChunkId) -> Result<ParsedFrame<'_>, FrameError> {
    let frame = parse_frame_content(bytes, expected_chunk_id)?;
    if bytes.len() < frame.physical_length {
        return Err(FrameError::Incomplete {
            required_bytes: frame.physical_length,
        });
    }
    Ok(frame)
}

/// Verify the bytes through the footer of a location-addressed frame.
/// The returned physical length includes any trailing on-disk padding.
/// # Errors
/// Rejects incomplete encoded content, bad geometry, identity or CRC.
pub fn parse_frame_content(bytes: &[u8], expected_chunk_id: ChunkId) -> Result<ParsedFrame<'_>, FrameError> {
    let header = parse_header(bytes)?;
    let length = header.encoded_length();
    if bytes.len() < length {
        return Err(FrameError::Incomplete {
            required_bytes: length,
        });
    }
    let footer_start = length - FRAME_FOOTER_BYTES;
    let crc = crc32c_parts([&bytes[..footer_start]]);
    let (chunk_id, write_time_debug_ms) =
        check_footer(&bytes[footer_start..length], crc, &header, expected_chunk_id)?;
    Ok(ParsedFrame {
        header,
        payload: &bytes[header.header_bytes()..footer_start],
        chunk_id,
        write_time_debug_ms,
        physical_length: length + usize::from(header.padding_length),
    })
}

const fn header_size_of(flags: u8) -> usize {
    if flags & FRAME_FLAG_EXTENDED == 0 {
        FRAME_HEADER_BYTES
    } else {
        FRAME_EXTENDED_HEADER_BYTES
    }
}

/// Physical length of the frame that starts with these bytes. Only the magic,
/// type, flags, stored length and padding length are read, so a scanner can size its read.
///
/// # Errors
/// Returns an error when fewer than [`FRAME_HEADER_PREFIX_BYTES`] are present
/// or they cannot start a frame.
pub fn frame_length_from_prefix(bytes: &[u8]) -> Result<usize, FrameError> {
    frame_lengths_from_prefix(bytes).map(|(_, physical)| physical)
}

// Returns the length through the footer and the length through the trailing padding.
pub(super) fn frame_lengths_from_prefix(bytes: &[u8]) -> Result<(usize, usize), FrameError> {
    if bytes.len() < FRAME_HEADER_PREFIX_BYTES {
        return Err(FrameError::Incomplete {
            required_bytes: FRAME_HEADER_PREFIX_BYTES,
        });
    }
    if bytes[0..2] != FRAME_MAGIC {
        return Err(FrameError::UnknownMagic);
    }
    let frame_type = frame_type_from(bytes[2])?;
    let flags = bytes[3];
    let padding = if flags & FRAME_FLAG_PADDED != 0 {
        let length = u16::from_le_bytes([bytes[7], bytes[8]]);
        if flags != FRAME_FLAG_PADDED || !frame_type.is_shared_object() || length == 0 {
            return Err(FrameError::InvalidFlags(flags));
        }
        usize::from(length)
    } else {
        if flags & !(FRAME_FLAG_EXTENDED | FRAME_FLAG_CONTINUATION) != 0 || flags == FRAME_FLAG_CONTINUATION {
            return Err(FrameError::InvalidFlags(flags));
        }
        0
    };
    let encoded =
        header_size_of(flags) + usize::from(u16::from_le_bytes([bytes[5], bytes[6]])) + FRAME_FOOTER_BYTES;
    let physical = encoded + padding;
    if physical > MAX_FRAME_BYTES {
        return Err(FrameError::FrameTooLarge);
    }
    Ok((encoded, physical))
}

/// Parse and range-check a complete header, including its frame extension.
///
/// # Errors
///
/// Returns an error when the header is incomplete or any field is outside
/// the format.
pub fn parse_header(bytes: &[u8]) -> Result<FrameHeader, FrameError> {
    frame_length_from_prefix(bytes)?;
    let flags = bytes[3];
    let size = header_size_of(flags);
    if bytes.len() < size {
        return Err(FrameError::Incomplete { required_bytes: size });
    }
    let codec = match bytes[4] {
        0 => FrameCodec::None,
        1 => FrameCodec::Lz4,
        other => return Err(FrameError::UnsupportedTransform(other)),
    };
    let extension = if flags & FRAME_FLAG_EXTENDED == 0 {
        FrameExtension::None
    } else {
        let mut value = [0; 8];
        value.copy_from_slice(&bytes[11..19]);
        let value = u64::from_le_bytes(value);
        let number = u32::from_le_bytes([bytes[19], bytes[20], bytes[21], bytes[22]]);
        if flags & FRAME_FLAG_CONTINUATION == 0 {
            FrameExtension::First {
                total_bytes: value,
                frame_count: number,
            }
        } else {
            FrameExtension::Continuation {
                first_offset: value,
                ordinal: number,
            }
        }
    };
    let word = u16::from_le_bytes([bytes[7], bytes[8]]);
    let (clear_bytes, padding_length) = if flags & FRAME_FLAG_PADDED != 0 {
        (0, word)
    } else {
        (word, 0)
    };
    let header = FrameHeader {
        frame_type: frame_type_from(bytes[2])?,
        extension,
        codec,
        stored_bytes: u16::from_le_bytes([bytes[5], bytes[6]]),
        clear_bytes,
        padding_length,
        raw_bytes: u16::from_le_bytes([bytes[9], bytes[10]]),
    };
    validate_header(&header)?;
    Ok(header)
}

/// Relations between header fields that hold for every frame.
pub(super) fn validate_header(header: &FrameHeader) -> Result<(), FrameError> {
    let capacity = MAX_FRAME_BYTES - header.header_bytes() - FRAME_FOOTER_BYTES;
    let stored = usize::from(header.stored_bytes);
    let clear = usize::from(header.clear_bytes);
    let raw = usize::from(header.raw_bytes);
    if header.padding_length != 0
        && (!header.frame_type.is_shared_object() || header.extension != FrameExtension::None || clear != 0)
    {
        return Err(FrameError::InvalidExtension);
    }
    if stored + usize::from(header.padding_length) > capacity {
        return Err(FrameError::FrameTooLarge);
    }
    let consistent = clear <= stored
        && match header.codec {
            FrameCodec::None => raw == stored - clear,
            FrameCodec::Lz4 => raw > stored - clear && clear + raw <= capacity,
        };
    if !consistent {
        return Err(FrameError::InvalidPayloadLengths);
    }
    match header.extension {
        FrameExtension::First {
            total_bytes,
            frame_count,
        } if total_bytes == 0 || frame_count == 0 => Err(FrameError::InvalidGroup),
        FrameExtension::Continuation { ordinal: 0, .. } => Err(FrameError::InvalidGroup),
        _ => Ok(()),
    }
}

///
/// # Errors
///
/// Returns an error when the encoded length overflows or exceeds 64 KiB.
pub fn frame_length(header: FrameHeader) -> Result<usize, FrameError> {
    let length = header.encoded_length() + usize::from(header.padding_length);
    if length > MAX_FRAME_BYTES {
        return Err(FrameError::FrameTooLarge);
    }
    Ok(length)
}
