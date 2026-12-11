// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Verified frame reads under a persisted or owner-synchronized prefix.

use super::frame_views::extract_physical_range;
use super::{ChunkId, ChunkReader};
use crate::{ReadError, ReadResult};
use bytes::Bytes;
use crowdb_protocol::chunkdb::rpc::ChunkState;
use crowdb_protocol::frame::{
    parse_frame_content, FrameType, FRAME_FOOTER_BYTES, FRAME_HEADER_PREFIX_BYTES, MAX_FRAME_BYTES,
};
use std::time::Instant;

impl ChunkReader {
    /// Read and verify a frame under the persisted chunk boundary. The requested
    /// range must contain the footer and may omit trailing allocation padding.
    /// # Errors
    /// Returns invalid geometry, unavailable IO or failed frame verification.
    pub async fn read_verified_frame(
        &self,
        chunk_id: ChunkId,
        offset: u64,
        length: u64,
        magic: FrameType,
    ) -> ReadResult<Bytes> {
        self.read_verified_frame_bounded(chunk_id, offset, length, magic, None)
            .await
    }

    /// Read a frame from an already synchronized Stream/Wal prefix supplied by
    /// its owning stream. This bound is local to this call and never enters the
    /// ordinary reader's layout cache or persisted metadata.
    /// # Errors
    /// Rejects a non-stream chunk, an invalid bound or failed frame verification.
    pub async fn read_synchronized_stream_frame(
        &self,
        chunk_id: ChunkId,
        offset: u64,
        length: u64,
        synchronized_end: u64,
    ) -> ReadResult<Bytes> {
        use crowdb_protocol::chunk_stream::StreamPurpose;
        if !StreamPurpose::Stream.matches(chunk_id) && !StreamPurpose::Wal.matches(chunk_id) {
            return Err(ReadError::InvalidLocations(
                "local stream boundary has a different chunk purpose".into(),
            ));
        }
        self.read_verified_frame_bounded(
            chunk_id,
            offset,
            length,
            crowdb_protocol::frame::chunk_frame_type(chunk_id)
                .map_err(|error| ReadError::InvalidLocations(error.to_string()))?,
            Some(synchronized_end),
        )
        .await
    }

    async fn read_verified_frame_bounded(
        &self,
        chunk_id: ChunkId,
        frame_offset: u64,
        frame_length: u64,
        expected_magic: FrameType,
        synchronized_end: Option<u64>,
    ) -> ReadResult<Bytes> {
        if frame_length < (FRAME_HEADER_PREFIX_BYTES + FRAME_FOOTER_BYTES) as u64
            || frame_length > MAX_FRAME_BYTES as u64
        {
            return Err(ReadError::InvalidLocations(
                "frame length is outside the public frame bounds".into(),
            ));
        }
        let frame_end = frame_offset
            .checked_add(frame_length)
            .ok_or_else(|| ReadError::InvalidLocations("frame end overflows".into()))?;
        for _ in 0..self.policy.max_layout_retries {
            let layout = self
                .frame_layout(chunk_id, frame_end, synchronized_end.is_some())
                .await?;
            let chunk = &layout.chunk;
            let mut valid_end = chunk.acknowledged_cursor;
            if let Some(end) = synchronized_end {
                if frame_end > end || (chunk.state == ChunkState::Sealed as i32 && end > valid_end) {
                    return Err(ReadError::InvalidLocations(
                        "frame exceeds synchronized stream prefix".into(),
                    ));
                }
                valid_end = valid_end.max(end);
            }
            let result = self
                .read_checked_range(&layout, frame_offset..frame_end, valid_end, |physical| {
                    if !physical.failures.is_empty() {
                        return Err(ReadError::DataLoss(
                            "frame bytes could not be reconstructed".into(),
                        ));
                    }
                    let bytes = extract_physical_range(&physical.ranges, frame_offset..frame_end)?;
                    let started = Instant::now();
                    let frame = parse_frame_content(&bytes, chunk_id);
                    let elapsed = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
                    self.flow_metrics.frame_decode_wait_ns.inc_by(elapsed);
                    self.flow_metrics.frame_parse_wait_ns.inc_by(elapsed);
                    let frame = frame
                        .map_err(|error| ReadError::DataLoss(format!("invalid chunk frame: {error}")))?;
                    if frame.header.frame_type != expected_magic {
                        return Err(ReadError::DataLoss(
                            "frame kind disagrees with its location".into(),
                        ));
                    }
                    Ok(bytes.into_bytes())
                })
                .await;
            if !matches!(result, Err(ReadError::LayoutExpired)) {
                return result;
            }
            layout.invalidate();
        }
        Err(ReadError::LayoutExpired)
    }
}
