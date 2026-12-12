use crowdb_protocol::chunkdb::rpc::{
    ChunkState, ChunkType, DeleteChunkRangeRequest, DeleteChunkRequest, Location, QueryChunkRequest,
};

use crate::{ChunkAllocator, IoError, Result};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReclaimOutcome {
    /// ChunkDB accepted durable cleanup ownership, or the chunk is already gone.
    /// This does not report physical capacity reclaimed by DiskDB.
    Accepted,
    /// ChunkDB has not accepted this notification yet.
    Deferred,
}

/// Durable extents privately owned by an upload until its metadata mutation starts.
/// Dropping a cancelled request before that point schedules the same reclamation as an error.
pub struct UnpublishedLocations {
    allocator: std::sync::Arc<dyn ChunkAllocator>,
    locations: Vec<Location>,
    private: bool,
}

impl UnpublishedLocations {
    pub(crate) fn new(allocator: std::sync::Arc<dyn ChunkAllocator>, locations: Vec<Location>) -> Self {
        Self {
            allocator,
            locations,
            private: true,
        }
    }

    #[must_use]
    pub fn locations(&self) -> &[Location] {
        &self.locations
    }

    /// A metadata operation may now expose these bytes.
    pub fn submitted(&mut self) {
        self.private = false;
    }

    /// The metadata authority established that the candidate cannot be referenced.
    pub fn rejected(&mut self) {
        self.private = true;
    }

    pub async fn discard(&mut self) {
        if self.private {
            discard_locations(self.allocator.as_ref(), &self.locations).await;
            self.private = false;
        }
    }
}

impl Drop for UnpublishedLocations {
    fn drop(&mut self) {
        if self.private && !self.locations.is_empty() {
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                let allocator = self.allocator.clone();
                let locations = std::mem::take(&mut self.locations);
                runtime.spawn(async move {
                    discard_locations(allocator.as_ref(), &locations).await;
                });
            }
        }
    }
}

impl crate::ChunkIoClient {
    #[must_use]
    pub fn unpublished_locations(&self, locations: Vec<Location>) -> UnpublishedLocations {
        UnpublishedLocations::new(self.storage_parts().0, locations)
    }

    /// Requests cleanup for every durable location discarded before publication.
    pub async fn discard_locations(&self, locations: &[Location]) {
        self.unpublished_locations(locations.to_vec()).discard().await;
    }
}

pub(crate) async fn discard_locations(allocator: &dyn ChunkAllocator, locations: &[Location]) {
    for location in locations {
        match reclaim_location(allocator, location).await {
            Ok(ReclaimOutcome::Accepted) => {}
            outcome => {
                tracing::warn!(?outcome, chunk = ?location.chunk_id, "discarded upload cleanup deferred");
            }
        }
    }
}

pub async fn reclaim_location(allocator: &dyn ChunkAllocator, location: &Location) -> Result<ReclaimOutcome> {
    reclaim_range(allocator, location, true).await
}

/// A write-ahead intent does not prove that its intended bytes reached the mirrors.
pub async fn reclaim_unconfirmed_location(
    allocator: &dyn ChunkAllocator,
    location: &Location,
) -> Result<ReclaimOutcome> {
    reclaim_range(allocator, location, false).await
}

async fn reclaim_range(
    allocator: &dyn ChunkAllocator,
    location: &Location,
    published: bool,
) -> Result<ReclaimOutcome> {
    let chunk_id = location
        .chunk_id
        .filter(|identity| *identity != crowdb_protocol::common::ChunkId::default())
        .ok_or_else(|| IoError::MetadataConflict("missing reclamation chunk identity".into()))?;
    // A dedicated chunk holds one object and has no bitmap: it is deleted whole.
    if matches!(
        ChunkType::try_from(i32::from(chunk_id.high.to_be_bytes()[0])),
        Ok(ChunkType::S3Dedicated | ChunkType::IcebergTableDedicated | ChunkType::DatasetDedicated)
    ) {
        return match allocator
            .delete_chunk(DeleteChunkRequest {
                chunk_id: Some(chunk_id),
            })
            .await
        {
            Ok(_) | Err(IoError::ChunkNotFound(_)) => Ok(ReclaimOutcome::Accepted),
            Err(IoError::Unsupported(_) | IoError::MetadataConflict(_)) => Ok(ReclaimOutcome::Deferred),
            Err(error) => Err(error),
        };
    }
    let end = location
        .offset
        .checked_add(location.length)
        .filter(|_| location.length > 0)
        .ok_or_else(|| IoError::MetadataConflict("invalid reclamation range".into()))?;
    u32::try_from(end).map_err(|_| IoError::MetadataConflict("range end exceeds protocol".into()))?;
    // ChunkDB qualifies the current immutable chunk identity and logical
    // extent, then conditions retirement on its own atomic layout read.
    let mut request = DeleteChunkRangeRequest::one(
        chunk_id,
        u32::try_from(location.offset)
            .map_err(|_| IoError::MetadataConflict("range offset exceeds protocol".into()))?,
        u32::try_from(location.length)
            .map_err(|_| IoError::MetadataConflict("range length exceeds protocol".into()))?,
    );
    if published {
        if let Ok(kind) = ChunkType::try_from(i32::from(chunk_id.high.to_be_bytes()[0])) {
            if kind.is_shared_object() {
                // The final frame declares the synchronized allocation tail. Older
                // 4 KiB locations may omit padding.
                request.valid_length = if location.padding_length == 0 {
                    crowdb_protocol::chunk_bitmap::align_up(end, kind.bitmap_unit_bytes())
                } else {
                    end.checked_add(u64::from(location.padding_length))
                        .ok_or_else(|| IoError::MetadataConflict("allocation end exceeds protocol".into()))?
                };
            }
        }
    }
    let mut outcome = allocator.delete_chunk_range(request.clone()).await;
    if !published && matches!(outcome, Err(IoError::MetadataConflict(_))) {
        // After finalization the part of an intent beyond the seal is permanently absent.
        let chunk = match allocator
            .query_chunk(QueryChunkRequest {
                chunk_id: Some(chunk_id),
            })
            .await
        {
            Ok(response) => response.chunk.filter(|chunk| chunk.id == Some(chunk_id)),
            Err(IoError::ChunkNotFound(_)) => return Ok(ReclaimOutcome::Accepted),
            Err(error) => return Err(error),
        };
        if let Some(chunk) = chunk {
            if chunk.state == ChunkState::Deleted as i32 {
                return Ok(ReclaimOutcome::Accepted);
            }
            if chunk.state == ChunkState::Sealed as i32 && end > chunk.acknowledged_cursor {
                let retained = chunk.acknowledged_cursor.saturating_sub(location.offset);
                if retained == 0 {
                    return Ok(ReclaimOutcome::Accepted);
                }
                request.ranges[0].size = u32::try_from(retained).expect("bounded by validated location");
                outcome = allocator.delete_chunk_range(request).await;
            }
        }
    }
    match outcome {
        Ok(_) | Err(IoError::ChunkNotFound(_)) => Ok(ReclaimOutcome::Accepted),
        Err(IoError::Unsupported(_) | IoError::MetadataConflict(_)) => Ok(ReclaimOutcome::Deferred),
        Err(error) => Err(error),
    }
}
