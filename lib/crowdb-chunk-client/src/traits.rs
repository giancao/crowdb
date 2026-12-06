// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! `ChunkAllocator` — chunk-metadata RPC seam for testability.
//!
//! The writer is generic over this trait so integration tests can
//! inject mock impls (record calls, inject delays/errors) without
//! running real servers. `ChunkdbClient` implements `ChunkAllocator`.
//! Block-level IO is now the `DiskWriter` trait in `disk_io/`.

use async_trait::async_trait;
use crowdb_protocol::chunkdb::rpc::{
    AdHocEcRecoveryRequest, AdHocEcRecoveryResponse, AdvanceChunkWriteRequest, AdvanceChunkWriteResponse,
    AllocateChunkRequest, AllocateChunkResponse, AllocateReplacementSegmentRequest,
    AllocateReplacementSegmentResponse, AppendChunkRequest, AppendChunkResponse,
    CompleteMirrorToEcConversionRequest, CompleteMirrorToEcConversionResponse, DeleteChunkRangeRequest,
    DeleteChunkRangeResponse, DeleteChunkRequest, DeleteChunkResponse, DiscardReplacementSegmentRequest,
    DiscardReplacementSegmentResponse, MutateStripReservationRequest, MutateStripReservationResponse,
    PrepareMirrorToEcConversionRequest, PrepareMirrorToEcConversionResponse, QueryChunkRequest,
    QueryChunkResponse, ReplaceChunkStripRangeRequest, ReplaceChunkStripRangeResponse,
    ReserveStripGroupRequest, ReserveStripGroupResponse, SealChunkRequest, SealChunkResponse,
};
use std::sync::Arc;

use crate::Result;

/// Chunk lifecycle operations the writer needs. Mirrors the subset of
/// `ChunkdbClient` methods used by the data path.
#[async_trait]
pub trait ChunkAllocator: Send + Sync {
    async fn allocate_chunk(&self, req: AllocateChunkRequest) -> Result<AllocateChunkResponse>;
    async fn append_chunk(&self, req: AppendChunkRequest) -> Result<AppendChunkResponse>;
    async fn reserve_strip_group(&self, _req: ReserveStripGroupRequest) -> Result<ReserveStripGroupResponse> {
        Err(crate::IoError::AllocationFailed(
            "strip reservation is unsupported by this allocator".into(),
        ))
    }
    async fn mutate_strip_reservation(
        &self,
        _req: MutateStripReservationRequest,
    ) -> Result<MutateStripReservationResponse> {
        Err(crate::IoError::MetadataConflict(
            "strip reservation mutation is unsupported by this allocator".into(),
        ))
    }
    async fn advance_chunk_write(&self, _req: AdvanceChunkWriteRequest) -> Result<AdvanceChunkWriteResponse> {
        Err(crate::IoError::Internal(
            "advance_chunk_write is unsupported by this allocator".into(),
        ))
    }
    /// Records the valid length the caller found on an unsealed chunk. The
    /// reply carries the chunk's record afterwards, changed or not.
    async fn record_chunk_valid_length(
        &self,
        _req: crowdb_protocol::chunkdb::rpc::RecordChunkValidLengthRequest,
    ) -> Result<crowdb_protocol::chunkdb::rpc::RecordChunkValidLengthResponse> {
        Err(crate::IoError::Unsupported(
            "recording a chunk's valid length".into(),
        ))
    }
    async fn seal_chunk(&self, req: SealChunkRequest) -> Result<SealChunkResponse>;
    async fn delete_chunk(&self, req: DeleteChunkRequest) -> Result<DeleteChunkResponse>;
    async fn delete_chunk_range(&self, _req: DeleteChunkRangeRequest) -> Result<DeleteChunkRangeResponse> {
        Err(crate::IoError::Unsupported("chunk range deletion".into()))
    }
    async fn query_chunk(&self, req: QueryChunkRequest) -> Result<QueryChunkResponse>;
    async fn ad_hoc_ec_recovery(&self, _req: AdHocEcRecoveryRequest) -> Result<AdHocEcRecoveryResponse> {
        Err(crate::IoError::MetadataConflict(
            "ad-hoc recovery is unsupported by this allocator".into(),
        ))
    }
    async fn allocate_replacement_segment(
        &self,
        _req: AllocateReplacementSegmentRequest,
    ) -> Result<AllocateReplacementSegmentResponse> {
        Err(crate::IoError::AllocationFailed(
            "replacement allocation is unsupported by this allocator".into(),
        ))
    }
    async fn replace_chunk_strip_range(
        &self,
        _req: ReplaceChunkStripRangeRequest,
    ) -> Result<ReplaceChunkStripRangeResponse> {
        Err(crate::IoError::MetadataConflict(
            "strip range replacement is unsupported by this allocator".into(),
        ))
    }
    async fn discard_replacement_segment(
        &self,
        _req: DiscardReplacementSegmentRequest,
    ) -> Result<DiscardReplacementSegmentResponse> {
        Err(crate::IoError::AllocationFailed(
            "replacement cleanup is unsupported by this allocator".into(),
        ))
    }
    async fn prepare_mirror_to_ec_conversion(
        &self,
        _req: PrepareMirrorToEcConversionRequest,
    ) -> Result<PrepareMirrorToEcConversionResponse> {
        Err(crate::IoError::AllocationFailed(
            "mirror-to-EC preparation is unsupported by this allocator".into(),
        ))
    }
    async fn complete_mirror_to_ec_conversion(
        &self,
        _req: CompleteMirrorToEcConversionRequest,
    ) -> Result<CompleteMirrorToEcConversionResponse> {
        Err(crate::IoError::MetadataConflict(
            "mirror-to-EC completion is unsupported by this allocator".into(),
        ))
    }
}

// Blanket impl so the pipeline can hold `Arc<dyn ChunkAllocator>` and
// still call trait methods through the Arc.
#[async_trait]
impl<T: ChunkAllocator + ?Sized> ChunkAllocator for Arc<T> {
    async fn allocate_chunk(&self, req: AllocateChunkRequest) -> Result<AllocateChunkResponse> {
        (**self).allocate_chunk(req).await
    }
    async fn append_chunk(&self, req: AppendChunkRequest) -> Result<AppendChunkResponse> {
        (**self).append_chunk(req).await
    }
    async fn reserve_strip_group(&self, req: ReserveStripGroupRequest) -> Result<ReserveStripGroupResponse> {
        (**self).reserve_strip_group(req).await
    }
    async fn mutate_strip_reservation(
        &self,
        req: MutateStripReservationRequest,
    ) -> Result<MutateStripReservationResponse> {
        (**self).mutate_strip_reservation(req).await
    }
    async fn advance_chunk_write(&self, req: AdvanceChunkWriteRequest) -> Result<AdvanceChunkWriteResponse> {
        (**self).advance_chunk_write(req).await
    }
    async fn record_chunk_valid_length(
        &self,
        req: crowdb_protocol::chunkdb::rpc::RecordChunkValidLengthRequest,
    ) -> Result<crowdb_protocol::chunkdb::rpc::RecordChunkValidLengthResponse> {
        (**self).record_chunk_valid_length(req).await
    }
    async fn seal_chunk(&self, req: SealChunkRequest) -> Result<SealChunkResponse> {
        (**self).seal_chunk(req).await
    }
    async fn delete_chunk(&self, req: DeleteChunkRequest) -> Result<DeleteChunkResponse> {
        (**self).delete_chunk(req).await
    }
    async fn delete_chunk_range(&self, req: DeleteChunkRangeRequest) -> Result<DeleteChunkRangeResponse> {
        (**self).delete_chunk_range(req).await
    }
    async fn query_chunk(&self, req: QueryChunkRequest) -> Result<QueryChunkResponse> {
        (**self).query_chunk(req).await
    }
    async fn ad_hoc_ec_recovery(&self, req: AdHocEcRecoveryRequest) -> Result<AdHocEcRecoveryResponse> {
        (**self).ad_hoc_ec_recovery(req).await
    }
    async fn allocate_replacement_segment(
        &self,
        req: AllocateReplacementSegmentRequest,
    ) -> Result<AllocateReplacementSegmentResponse> {
        (**self).allocate_replacement_segment(req).await
    }
    async fn replace_chunk_strip_range(
        &self,
        req: ReplaceChunkStripRangeRequest,
    ) -> Result<ReplaceChunkStripRangeResponse> {
        (**self).replace_chunk_strip_range(req).await
    }
    async fn discard_replacement_segment(
        &self,
        req: DiscardReplacementSegmentRequest,
    ) -> Result<DiscardReplacementSegmentResponse> {
        (**self).discard_replacement_segment(req).await
    }
    async fn prepare_mirror_to_ec_conversion(
        &self,
        req: PrepareMirrorToEcConversionRequest,
    ) -> Result<PrepareMirrorToEcConversionResponse> {
        (**self).prepare_mirror_to_ec_conversion(req).await
    }
    async fn complete_mirror_to_ec_conversion(
        &self,
        req: CompleteMirrorToEcConversionRequest,
    ) -> Result<CompleteMirrorToEcConversionResponse> {
        (**self).complete_mirror_to_ec_conversion(req).await
    }
}

// ── Concrete impl for ChunkdbClient ──────────────────────────────

fn writer_metadata_error(error: crowdb_chunkdb_client::ChunkdbClientError) -> crate::IoError {
    if error.is_transient()
        || matches!(
            error,
            crowdb_chunkdb_client::ChunkdbClientError::OutcomeUnknown(_)
        )
    {
        crate::IoError::TransientMetadata(error.to_string())
    } else {
        error.into()
    }
}

#[async_trait]
impl ChunkAllocator for crowdb_chunkdb_client::ChunkdbClient {
    async fn ad_hoc_ec_recovery(&self, req: AdHocEcRecoveryRequest) -> Result<AdHocEcRecoveryResponse> {
        Ok(crowdb_chunkdb_client::ChunkdbClient::ad_hoc_ec_recovery(self, req).await?)
    }
    async fn allocate_chunk(&self, req: AllocateChunkRequest) -> Result<AllocateChunkResponse> {
        Ok(crowdb_chunkdb_client::ChunkdbClient::allocate_chunk(self, req).await?)
    }
    async fn append_chunk(&self, req: AppendChunkRequest) -> Result<AppendChunkResponse> {
        Ok(crowdb_chunkdb_client::ChunkdbClient::append_chunk(self, req).await?)
    }
    async fn reserve_strip_group(&self, req: ReserveStripGroupRequest) -> Result<ReserveStripGroupResponse> {
        Ok(crowdb_chunkdb_client::ChunkdbClient::reserve_strip_group(self, req).await?)
    }
    async fn mutate_strip_reservation(
        &self,
        req: MutateStripReservationRequest,
    ) -> Result<MutateStripReservationResponse> {
        Ok(crowdb_chunkdb_client::ChunkdbClient::mutate_strip_reservation(self, req).await?)
    }
    async fn advance_chunk_write(&self, req: AdvanceChunkWriteRequest) -> Result<AdvanceChunkWriteResponse> {
        crowdb_chunkdb_client::ChunkdbClient::advance_chunk_write(self, req)
            .await
            .map_err(writer_metadata_error)
    }
    async fn record_chunk_valid_length(
        &self,
        req: crowdb_protocol::chunkdb::rpc::RecordChunkValidLengthRequest,
    ) -> Result<crowdb_protocol::chunkdb::rpc::RecordChunkValidLengthResponse> {
        Ok(crowdb_chunkdb_client::ChunkdbClient::record_chunk_valid_length(self, req).await?)
    }
    async fn seal_chunk(&self, req: SealChunkRequest) -> Result<SealChunkResponse> {
        Ok(crowdb_chunkdb_client::ChunkdbClient::seal_chunk(self, req).await?)
    }
    async fn delete_chunk(&self, req: DeleteChunkRequest) -> Result<DeleteChunkResponse> {
        Ok(crowdb_chunkdb_client::ChunkdbClient::delete_chunk(self, req).await?)
    }
    async fn delete_chunk_range(&self, req: DeleteChunkRangeRequest) -> Result<DeleteChunkRangeResponse> {
        Ok(crowdb_chunkdb_client::ChunkdbClient::delete_chunk_range(self, req).await?)
    }
    async fn query_chunk(&self, req: QueryChunkRequest) -> Result<QueryChunkResponse> {
        crowdb_chunkdb_client::ChunkdbClient::query_chunk(self, req)
            .await
            .map_err(writer_metadata_error)
    }
    async fn allocate_replacement_segment(
        &self,
        req: AllocateReplacementSegmentRequest,
    ) -> Result<AllocateReplacementSegmentResponse> {
        Ok(crowdb_chunkdb_client::ChunkdbClient::allocate_replacement_segment(self, req).await?)
    }
    async fn replace_chunk_strip_range(
        &self,
        req: ReplaceChunkStripRangeRequest,
    ) -> Result<ReplaceChunkStripRangeResponse> {
        Ok(crowdb_chunkdb_client::ChunkdbClient::replace_chunk_strip_range(self, req).await?)
    }
    async fn discard_replacement_segment(
        &self,
        req: DiscardReplacementSegmentRequest,
    ) -> Result<DiscardReplacementSegmentResponse> {
        Ok(crowdb_chunkdb_client::ChunkdbClient::discard_replacement_segment(self, req).await?)
    }
    async fn prepare_mirror_to_ec_conversion(
        &self,
        req: PrepareMirrorToEcConversionRequest,
    ) -> Result<PrepareMirrorToEcConversionResponse> {
        Ok(crowdb_chunkdb_client::ChunkdbClient::prepare_mirror_to_ec_conversion(self, req).await?)
    }
    async fn complete_mirror_to_ec_conversion(
        &self,
        req: CompleteMirrorToEcConversionRequest,
    ) -> Result<CompleteMirrorToEcConversionResponse> {
        Ok(crowdb_chunkdb_client::ChunkdbClient::complete_mirror_to_ec_conversion(self, req).await?)
    }
}
