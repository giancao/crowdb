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
    let end = location
        .offset
        .checked_add(location.length)
        .filter(|_| location.length > 0)
        .ok_or_else(|| IoError::MetadataConflict("invalid reclamation range".into()))?;
    u32::try_from(end).map_err(|_| IoError::MetadataConflict("range end exceeds protocol".into()))?;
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
                request.valid_length = crowdb_protocol::chunk_bitmap::align_up(end, kind.bitmap_unit_bytes());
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
