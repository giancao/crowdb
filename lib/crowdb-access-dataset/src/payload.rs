// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use async_trait::async_trait;
use bytes::Bytes;
use crowdb_chunk_client::{
    ChunkIoClient, ChunkIoWriter, FramedWriteBuffer, ReclaimOutcome, SmallWriteIntent,
};
use crowdb_protocol::chunkdb::rpc::Location;
use std::sync::Arc;

mod reader;
mod stream;
pub use reader::UploadedChunkReader;
pub use stream::PayloadStream;

use crate::{UploadError, MAX_UPLOAD_PART_BYTES};
use crowdb_chunk_client::{LargeWritePolicy, PreparedLargeWrite};
use crowdb_protocol::chunkdb::rpc::ChunkType;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PayloadDurability {
    Durable,
    /// Allocated Shared range whose bytes must be checked after the intent lease.
    Verify,
    Pending,
    Abandoned,
}

/// Storage boundary for bounded, immutable upload parts.
#[async_trait]
pub trait PayloadStorage: Send + Sync {
    /// Selects the production Dedicated writer for this payload. A bounded
    /// Shared input completes through the existing intent-aware write method.
    async fn prepare_dedicated(
        &self,
        length: Option<u64>,
        _hint: Option<u64>,
    ) -> Result<Option<Box<PreparedLargeWrite>>, UploadError> {
        let limit = crowdb_chunk_client::SmallWritePolicy::new(ChunkType::DatasetShared).object_limit;
        if length.is_some_and(|n| n <= limit as u64) {
            Ok(None)
        } else {
            Err(UploadError::Invalid)
        }
    }
    async fn write(
        &self,
        key: &[u8],
        data: Bytes,
        intent: Arc<dyn SmallWriteIntent>,
    ) -> Result<Vec<Location>, UploadError>;
    async fn read(&self, locations: &[Location]) -> Result<Bytes, UploadError>;
    /// Submits caller-prepared immutable storage frames, retaining their owner.
    /// Implementations without this path reject it instead of staging a copy.
    async fn write_framed(
        &self,
        _key: &[u8],
        _data: Box<dyn FramedWriteBuffer>,
        _intent: Arc<dyn SmallWriteIntent>,
    ) -> Result<Vec<Location>, UploadError> {
        Err(UploadError::Invalid)
    }
    /// Retains physical allocation owners for bounded native delivery.
    /// The compatibility default preserves the existing byte reader.
    async fn read_stream(&self, locations: &[Location]) -> Result<Box<dyn PayloadStream>, UploadError> {
        Ok(Box::new(stream::ByteStream(Some(self.read(locations).await?))))
    }
    async fn read_intent(&self, locations: &[Location]) -> Result<Bytes, UploadError> {
        self.read(locations).await
    }
    async fn durability(&self, locations: &[Location]) -> Result<PayloadDurability, UploadError>;
    async fn discard(&self, locations: &[Location]) -> Result<bool, UploadError>;
    async fn discard_published(&self, locations: &[Location]) -> Result<bool, UploadError> {
        self.discard(locations).await
    }
}

/// Dataset-specific chunk pool, supplied by production service discovery.
pub struct ChunkPayloadStorage {
    chunks: ChunkIoClient,
    large: LargeWritePolicy,
    threshold: usize,
}

impl ChunkPayloadStorage {
    #[must_use]
    pub fn new(chunks: ChunkIoClient) -> Self {
        Self::with_policy(
            chunks,
            Self::large_policy(8, 4, 1024 * 1024),
            crowdb_chunk_client::config::DEFAULT_OBJECT_THRESHOLD_RATIO,
        )
    }

    #[must_use]
    pub fn large_policy(data: usize, parity: usize, block_bytes: usize) -> LargeWritePolicy {
        let mut config = crowdb_chunk_client::ChunkClientConfig::new(ChunkType::DatasetDedicated);
        config.read_buffer_size = block_bytes;
        LargeWritePolicy {
            ec_scheme: crowdb_common::ec::EcScheme::new(data, parity),
            client: Arc::new(config),
        }
    }

    #[must_use]
    pub fn with_policy(chunks: ChunkIoClient, large: LargeWritePolicy, ratio: f64) -> Self {
        let threshold = large.object_write_threshold(ratio);
        Self {
            chunks,
            large,
            threshold,
        }
    }
}

#[async_trait]
impl PayloadStorage for ChunkPayloadStorage {
    async fn prepare_dedicated(
        &self,
        length: Option<u64>,
        hint: Option<u64>,
    ) -> Result<Option<Box<PreparedLargeWrite>>, UploadError> {
        if crowdb_chunk_client::config::shared_object_length(length, self.threshold).is_some() {
            return Ok(None);
        }
        let mut writer = self
            .chunks
            .prepare_large_write(length.or(hint.filter(|n| *n > 0)), self.large.clone());
        writer.wait_until_prepared().await?;
        Ok(Some(Box::new(writer)))
    }

    async fn write_framed(
        &self,
        key: &[u8],
        data: Box<dyn FramedWriteBuffer>,
        intent: Arc<dyn SmallWriteIntent>,
    ) -> Result<Vec<Location>, UploadError> {
        let length = usize::try_from(data.logical_len()).map_err(|_| UploadError::Invalid)?;
        if length == 0 || length > MAX_UPLOAD_PART_BYTES {
            return Err(UploadError::Invalid);
        }
        let mut writer = self
            .chunks
            .prepare_shared_object_write_for_key(length, key)
            .await
            .map_err(|error| UploadError::Storage(error.to_string()))?;
        if let Err(error) = writer.on_framed_data(data).await {
            let _ = writer.on_error().await;
            return Err(UploadError::Storage(error.to_string()));
        }
        writer
            .finish_durable_with_intent(intent)
            .await
            .map_err(|error| UploadError::Storage(error.to_string()))
    }

    async fn read_stream(&self, locations: &[Location]) -> Result<Box<dyn PayloadStream>, UploadError> {
        let stream = self
            .chunks
            .read_stream(locations)
            .map_err(|error| UploadError::Storage(error.to_string()))?;
        Ok(Box::new(stream::ChunkStream(stream)))
    }

    async fn write(
        &self,
        key: &[u8],
        data: Bytes,
        intent: Arc<dyn SmallWriteIntent>,
    ) -> Result<Vec<Location>, UploadError> {
        if data.is_empty() || data.len() > MAX_UPLOAD_PART_BYTES {
            return Err(UploadError::Invalid);
        }
        let mut writer = self
            .chunks
            .prepare_shared_object_write_for_key(data.len(), key)
            .await
            .map_err(|error| UploadError::Storage(error.to_string()))?;
        if let Err(error) = writer.on_data(data).await {
            let _ = writer.on_error().await;
            return Err(UploadError::Storage(error.to_string()));
        }
        writer
            .finish_durable_with_intent(intent)
            .await
            .map_err(|error| UploadError::Storage(error.to_string()))
    }

    async fn read(&self, locations: &[Location]) -> Result<Bytes, UploadError> {
        self.collect_part(locations, false).await
    }

    async fn read_intent(&self, locations: &[Location]) -> Result<Bytes, UploadError> {
        self.collect_part(locations, true).await
    }

    async fn durability(&self, locations: &[Location]) -> Result<PayloadDurability, UploadError> {
        use crowdb_protocol::chunkdb::rpc::{ChunkState, ChunkType, QueryChunkRequest};
        let (allocator, _) = self.chunks.storage_parts();
        let mut verify = false;
        let mut abandoned = false;
        let mut pending = false;
        for location in locations {
            let id = location.chunk_id.ok_or(UploadError::Integrity)?;
            let end = location
                .offset
                .checked_add(location.length)
                .ok_or(UploadError::Integrity)?;
            let result = allocator
                .query_chunk(QueryChunkRequest { chunk_id: Some(id) })
                .await;
            let chunk = match result {
                Ok(result) => result.chunk.ok_or(UploadError::Integrity)?,
                Err(crowdb_chunk_client::IoError::ChunkNotFound(_)) => {
                    abandoned = true;
                    continue;
                }
                Err(error) => return Err(UploadError::Storage(error.to_string())),
            };
            if chunk.id != Some(id)
                || (chunk.chunk_type != ChunkType::DatasetDedicated as i32
                    && chunk.chunk_type != ChunkType::DatasetShared as i32)
                || chunk.writer_epoch == 0
            {
                return Err(UploadError::Integrity);
            }
            let state = ChunkState::try_from(chunk.state).map_err(|()| UploadError::Integrity)?;
            if state == ChunkState::Deleted {
                abandoned = true;
            } else if chunk.acknowledged_cursor < end {
                if state == ChunkState::Sealed {
                    abandoned = true;
                } else if chunk.chunk_type == ChunkType::DatasetShared as i32
                    && end <= u64::from(chunk.capacity) * 1024
                {
                    verify = true;
                } else {
                    pending = true;
                }
            }
        }
        Ok(if pending {
            PayloadDurability::Pending
        } else if abandoned {
            PayloadDurability::Abandoned
        } else if verify {
            PayloadDurability::Verify
        } else {
            PayloadDurability::Durable
        })
    }

    async fn discard(&self, locations: &[Location]) -> Result<bool, UploadError> {
        self.retire(locations, false).await
    }

    async fn discard_published(&self, locations: &[Location]) -> Result<bool, UploadError> {
        self.retire(locations, true).await
    }
}

impl ChunkPayloadStorage {
    async fn collect_part(&self, locations: &[Location], intent: bool) -> Result<Bytes, UploadError> {
        let length = locations
            .iter()
            .filter(|location| location.length != 0)
            .try_fold(0usize, |total, location| {
                total.checked_add(usize::try_from(location.logical_length).ok()?)
            })
            .filter(|length| *length > 0 && *length <= MAX_UPLOAD_PART_BYTES)
            .ok_or(UploadError::Integrity)?;
        let stream = if intent {
            self.chunks.read_intent_stream(locations)
        } else {
            self.chunks.read_stream(locations)
        }
        .map_err(|error| UploadError::Storage(error.to_string()))?;
        stream::collect(&mut stream::ChunkStream(stream), length).await
    }

    async fn retire(&self, locations: &[Location], published: bool) -> Result<bool, UploadError> {
        let (allocator, _) = self.chunks.storage_parts();
        let mut complete = true;
        let mut failure = None;
        for location in locations {
            let outcome = if published {
                crowdb_chunk_client::reclaim_location(allocator.as_ref(), location).await
            } else {
                crowdb_chunk_client::reclaim_unconfirmed_location(allocator.as_ref(), location).await
            };
            match outcome {
                Ok(ReclaimOutcome::Accepted) => {}
                Ok(ReclaimOutcome::Deferred) => complete = false,
                Err(error) => {
                    failure.get_or_insert_with(|| UploadError::Storage(error.to_string()));
                }
            }
        }
        failure.map_or(Ok(complete), Err)
    }
}

/// Exercises the compatibility collector with bounded storage streams.
/// # Errors
/// Returns invalid lengths, incomplete/oversized streams and storage failures.
#[cfg(feature = "test-util")]
pub async fn collect_payload_for_tests(
    stream: &mut dyn PayloadStream,
    length: usize,
) -> Result<Bytes, UploadError> {
    stream::collect(stream, length).await
}

impl From<crowdb_chunk_client::IoError> for UploadError {
    fn from(error: crowdb_chunk_client::IoError) -> Self {
        Self::Storage(error.to_string())
    }
}
