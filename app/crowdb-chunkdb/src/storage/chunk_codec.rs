// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Strict versioned chunk metadata records.

use super::{Result, StoreError};
use crowdb_protocol::chunkdb::rpc::Chunk;

pub(super) fn encode_chunk(chunk: &Chunk) -> Result<Vec<u8>> {
    crowdb_protocol::encode_chunk_record(chunk).map_err(|error| StoreError::Serde(error.to_string()))
}

pub(super) fn decode_chunk(bytes: &[u8]) -> Result<Chunk> {
    crowdb_protocol::decode_chunk_record(bytes).map_err(|error| StoreError::Serde(error.to_string()))
}
