// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Strict versioned persistence codec for `Chunk` metadata records.

use bincode::Options;

use crate::chunkdb::rpc::Chunk;

const MAGIC: &[u8; 4] = b"CCHK";
const VERSION: u16 = 3;
const HEADER: usize = 12;

#[derive(Debug, thiserror::Error)]
#[error("chunk metadata codec: {0}")]
pub struct ChunkRecordCodecError(String);

/// Encode a `Chunk` metadata record into the `CCHK` v3 envelope.
///
/// # Errors
/// Returns [`ChunkRecordCodecError`] if serialization fails or the body length
/// exceeds `u32::MAX`.
pub fn encode_chunk_record(chunk: &Chunk) -> Result<Vec<u8>, ChunkRecordCodecError> {
    let body = bincode::serialize(chunk).map_err(codec_error)?;
    let length = u32::try_from(body.len()).map_err(codec_error)?;
    let mut bytes = Vec::with_capacity(HEADER + body.len());
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&VERSION.to_le_bytes());
    bytes.extend_from_slice(&[0, 0]);
    bytes.extend_from_slice(&length.to_le_bytes());
    bytes.extend_from_slice(&body);
    Ok(bytes)
}

/// Decode a `CCHK` v3 envelope back into a `Chunk` metadata record.
///
/// # Errors
/// Returns [`ChunkRecordCodecError`] if the header, version, length, or
/// bincode payload is malformed.
pub fn decode_chunk_record(bytes: &[u8]) -> Result<Chunk, ChunkRecordCodecError> {
    let header = bytes
        .get(..HEADER)
        .ok_or_else(|| codec_error("incomplete chunk envelope"))?;
    let version = u16::from_le_bytes([header[4], header[5]]);
    let length = u32::from_le_bytes(header[8..12].try_into().map_err(codec_error)?);
    if &header[..4] != MAGIC
        || version != VERSION
        || header[6..8] != [0, 0]
        || usize::try_from(length).ok() != Some(bytes.len() - HEADER)
    {
        return Err(codec_error("unsupported or malformed chunk envelope"));
    }
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_limit(u64::from(length))
        .reject_trailing_bytes()
        .deserialize(&bytes[HEADER..])
        .map_err(codec_error)
}

fn codec_error(error: impl std::fmt::Display) -> ChunkRecordCodecError {
    ChunkRecordCodecError(error.to_string())
}
