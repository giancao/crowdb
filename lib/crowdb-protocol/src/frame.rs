// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Public self-validating write frame encoding and location arithmetic.

use thiserror::Error;

use crate::common::ChunkId;
mod scan;
pub use scan::{
    FramePrefixScanner, FrameScanBatch, FrameScanConfig, FrameScanError, FrameScanMode, FrameScanStop,
    FrameScanSummary, ScannedFrameExtent, MAX_FRAME_SCAN_EXTENTS, MAX_FRAME_SCAN_INPUT_BYTES,
};

/// The origin of a write, with the same values as the chunk type.
pub type FrameType = crate::chunkdb::rpc::ChunkType;

/// Fixed signature at the start of every write frame.
pub const FRAME_MAGIC: [u8; 2] = [0xC3, 0xCA];
/// Bytes that determine a frame's physical length.
pub const FRAME_HEADER_PREFIX_BYTES: usize = 9;
pub const FRAME_HEADER_BYTES: usize = 11;
pub const FRAME_EXTENSION_BYTES: usize = 12;
pub const FRAME_EXTENDED_HEADER_BYTES: usize = FRAME_HEADER_BYTES + FRAME_EXTENSION_BYTES;
/// CRC32C, owner id, then the writer's time. The CRC covers neither the id
/// nor the time: a writer fills both when it places the frame.
pub const FRAME_FOOTER_BYTES: usize = 26;
pub const MAX_FRAME_BYTES: usize = 64 * 1024;
pub const MAX_FRAME_PAYLOAD_BYTES: usize = MAX_FRAME_BYTES - FRAME_HEADER_BYTES - FRAME_FOOTER_BYTES;
pub const MAX_FRAME_EXTENDED_PAYLOAD_BYTES: usize =
    MAX_FRAME_BYTES - FRAME_EXTENDED_HEADER_BYTES - FRAME_FOOTER_BYTES;
pub const FRAME_FLAG_EXTENDED: u8 = 1 << 0;
pub const FRAME_FLAG_CONTINUATION: u8 = 1 << 1;
/// A Shared object's tail uses the clear-length word for its trailing padding.
pub const FRAME_FLAG_PADDED: u8 = 1 << 2;
/// Highest byte of a footer id that does not name a chunk. No chunk has this type.
pub const LOCAL_FRAME_ID_TYPE: u8 = 0xFF;
pub(crate) const WRITE_TIME_MASK: u64 = (1 << 48) - 1;

/// Transformation of the payload after its clear part.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum FrameCodec {
    #[default]
    None = 0,
    Lz4 = 1,
}

/// A record of several frames whose total length no external metadata holds.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum FrameExtension {
    #[default]
    None,
    First {
        total_bytes: u64,
        frame_count: u32,
    },
    Continuation {
        first_offset: u64,
        ordinal: u32,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FrameHeader {
    pub frame_type: FrameType,
    pub extension: FrameExtension,
    pub codec: FrameCodec,
    /// Payload bytes stored in this frame, clear part included.
    pub stored_bytes: u16,
    /// Leading payload bytes stored as written.
    pub clear_bytes: u16,
    /// Length of the remaining payload before its transformation.
    pub raw_bytes: u16,
    /// Bytes following the footer on disk, outside the CRC.
    pub padding_length: u16,
}

impl FrameHeader {
    /// An untransformed frame without a clear part.
    ///
    /// # Errors
    /// Returns an error when `payload_bytes` cannot be one frame's payload.
    pub fn plain(
        frame_type: FrameType,
        extension: FrameExtension,
        payload_bytes: usize,
    ) -> Result<Self, FrameError> {
        let stored_bytes = u16::try_from(payload_bytes).map_err(|_| FrameError::PayloadTooLarge)?;
        Ok(Self {
            frame_type,
            extension,
            codec: FrameCodec::None,
            stored_bytes,
            clear_bytes: 0,
            raw_bytes: stored_bytes,
            padding_length: 0,
        })
    }

    #[must_use]
    pub const fn header_bytes(&self) -> usize {
        match self.extension {
            FrameExtension::None => FRAME_HEADER_BYTES,
            _ => FRAME_EXTENDED_HEADER_BYTES,
        }
    }

    /// Bytes through the end of the footer, excluding allocation padding.
    #[must_use]
    pub const fn encoded_length(&self) -> usize {
        self.header_bytes() + self.stored_bytes as usize + FRAME_FOOTER_BYTES
    }

    /// Payload length once the transformed part is decoded.
    #[must_use]
    pub const fn decoded_bytes(&self) -> usize {
        self.clear_bytes as usize + self.raw_bytes as usize
    }
}

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum FrameError {
    #[error("frame is incomplete: requires {required_bytes} bytes")]
    Incomplete { required_bytes: usize },
    #[error("frame magic does not match")]
    UnknownMagic,
    #[error("frame type {0} is not a chunk type")]
    UnknownType(u8),
    #[error("frame flags {0:#04x} are invalid")]
    InvalidFlags(u8),
    #[error("frame codec or cipher {0:#04x} is not supported")]
    UnsupportedTransform(u8),
    #[error("frame payload lengths are inconsistent")]
    InvalidPayloadLengths,
    #[error("frame payload is too large")]
    PayloadTooLarge,
    #[error("frame length overflows")]
    LengthOverflow,
    #[error("frame length exceeds 64 KiB")]
    FrameTooLarge,
    #[error("frame header or footer region has an invalid length")]
    InvalidRegionLength,
    #[error("frame id does not match the expected id")]
    ChunkIdMismatch,
    #[error("frame type does not match the chunk type of its id")]
    TypeMismatch,
    #[error("frame CRC32C does not match")]
    ChecksumMismatch,
    #[error("frame payload does not decode to its recorded length")]
    CorruptPayload,
    #[error("location range is invalid")]
    InvalidLocationRange,
    #[error("locations are not physically contiguous")]
    NonContiguousLocation,
    #[error("frame extension is invalid for this frame")]
    InvalidExtension,
    #[error("append group is inconsistent or incomplete")]
    InvalidGroup,
}

pub struct ParsedFrame<'a> {
    pub header: FrameHeader,
    /// Stored payload: the clear part followed by the transformed part.
    pub payload: &'a [u8],
    pub chunk_id: ChunkId,
    /// Low 48 bits of the writer's Unix time in milliseconds. Debug
    /// information only: no CRC covers it and nothing may depend on it.
    pub write_time_debug_ms: u64,
    pub physical_length: usize,
}

/// Verified frame metadata when the physical bytes span several buffers.
pub struct ParsedFrameViews {
    pub header: FrameHeader,
    pub chunk_id: ChunkId,
    /// See [`ParsedFrame::write_time_debug_ms`].
    pub write_time_debug_ms: u64,
    pub physical_length: usize,
}

/// A footer id for data that is not on a chunk. `high` keeps its low 56 bits.
#[must_use]
pub const fn local_frame_id(high: u64, low: u64) -> ChunkId {
    ChunkId {
        high: ((LOCAL_FRAME_ID_TYPE as u64) << 56) | (high & ((1 << 56) - 1)),
        low,
    }
}

/// The chunk type recorded in a chunk id; `None` for a local id.
///
/// # Errors
/// Returns an error when the id's type byte is neither a chunk type nor the local marker.
pub fn frame_id_type(id: ChunkId) -> Result<Option<FrameType>, FrameError> {
    let value = (id.high >> 56) as u8;
    if value == LOCAL_FRAME_ID_TYPE {
        return Ok(None);
    }
    frame_type_from(value).map(Some)
}

/// The type a frame written to this chunk must carry.
///
/// # Errors
/// Returns an error for a local id or an id without a chunk type.
pub fn chunk_frame_type(chunk_id: ChunkId) -> Result<FrameType, FrameError> {
    frame_id_type(chunk_id)?.ok_or(FrameError::TypeMismatch)
}

/// Types of the chunks that hold complete appends: Stream chunks and Wal chunks.
#[must_use]
pub const fn is_stream_frame_type(frame_type: FrameType) -> bool {
    matches!(frame_type, FrameType::Stream | FrameType::Wal)
}

/// Types written by the S3, Iceberg and Dataset access paths.
#[must_use]
pub const fn is_repo_frame_type(frame_type: FrameType) -> bool {
    matches!(
        frame_type,
        FrameType::S3Dedicated
            | FrameType::S3Shared
            | FrameType::IcebergTableDedicated
            | FrameType::IcebergTableShared
            | FrameType::DatasetDedicated
            | FrameType::DatasetShared
    )
}

pub(crate) fn frame_type_from(value: u8) -> Result<FrameType, FrameError> {
    FrameType::try_from(i32::from(value)).map_err(|()| FrameError::UnknownType(value))
}

mod encoding;
mod geometry;
mod group;
mod parsing;

pub use encoding::*;
pub use geometry::*;
pub use group::*;
pub use parsing::*;
