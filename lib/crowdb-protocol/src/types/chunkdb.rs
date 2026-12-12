// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#![allow(
    clippy::all,
    clippy::pedantic,
    clippy::missing_errors_doc,
    clippy::doc_markdown,
    clippy::default_trait_access,
    clippy::too_many_lines
)]

//! Typed records for the current ChunkDB service and metadata contract.

use serde::{Deserialize, Serialize};

use crate::common::{ChunkId, DiskId};
use crate::diskdb::rpc::Segment;

/// Implement `From<Enum> for i32` and `TryFrom<i32> for Enum`.
macro_rules! impl_enum_conversions {
    ($enum:ident, $($variant:ident = $value:expr),+ $(,)?) => {
        impl From<$enum> for i32 {
            fn from(v: $enum) -> Self {
                v as i32
            }
        }

        impl std::convert::TryFrom<i32> for $enum {
            type Error = ();

            fn try_from(v: i32) -> Result<Self, Self::Error> {
                Ok(match v {
                    $($value => $enum::$variant,)+
                    _ => return Err(()),
                })
            }
        }
    };
}

// ── Enums ───────────────────────────────────────────────────────

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize, Default)]
#[repr(i32)]
pub enum EcState {
    #[default]
    NoParity = 0,
    Parity = 1,
}
impl_enum_conversions!(EcState, NoParity = 0, Parity = 1);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize, Default)]
#[repr(i32)]
pub enum ChunkState {
    #[default]
    Init = 0,
    Active = 1,
    Sealed = 2,
    Deleted = 3,
}
impl_enum_conversions!(ChunkState, Init = 0, Active = 1, Sealed = 2, Deleted = 3);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize, Default)]
#[repr(i32)]
pub enum StripType {
    #[default]
    Mirror = 0,
    Ec = 1,
}
impl_enum_conversions!(StripType, Mirror = 0, Ec = 1);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize, Default)]
#[repr(i32)]
pub enum PlacementPriority {
    #[default]
    RackFirst = 0,
    NodeFirst = 1,
}
impl_enum_conversions!(PlacementPriority, RackFirst = 0, NodeFirst = 1);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[repr(i32)]
pub enum ChunkType {
    Wal = 1,
    BtreePage = 2,
    PageIndex = 3,
    Stream = 4,
    S3Dedicated = 5,
    S3Shared = 6,
    IcebergTableDedicated = 7,
    IcebergTableShared = 8,
    DatasetDedicated = 9,
    DatasetShared = 10,
}
impl_enum_conversions!(
    ChunkType,
    Wal = 1,
    BtreePage = 2,
    PageIndex = 3,
    Stream = 4,
    S3Dedicated = 5,
    S3Shared = 6,
    IcebergTableDedicated = 7,
    IcebergTableShared = 8,
    DatasetDedicated = 9,
    DatasetShared = 10
);

impl ChunkType {
    #[must_use]
    pub const fn is_shared_object(self) -> bool {
        matches!(
            self,
            Self::S3Shared | Self::IcebergTableShared | Self::DatasetShared
        )
    }

    /// Shared business chunks and both Tree purposes record logical-range
    /// validity in bitmap strips; every other type uses ordinary strips.
    #[must_use]
    pub const fn uses_bitmap(self) -> bool {
        matches!(
            self,
            Self::BtreePage
                | Self::PageIndex
                | Self::S3Shared
                | Self::IcebergTableShared
                | Self::DatasetShared
        )
    }

    /// Legal persisted bitmap geometry for this chunk purpose.
    #[must_use]
    pub const fn supports_bitmap_unit(self, unit: u32) -> bool {
        if self.is_shared_object() {
            crate::chunk_bitmap::is_supported_unit(unit)
        } else {
            unit == self.bitmap_unit_bytes()
        }
    }

    /// Default granularity when creating a chunk of this type;
    /// zero for types without a bitmap.
    #[must_use]
    pub const fn bitmap_unit_bytes(self) -> u32 {
        if self.uses_bitmap() {
            crate::chunk_bitmap::BITMAP_UNIT_BYTES
        } else {
            0
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[repr(i32)]
pub enum StripReservationState {
    #[default]
    Reserved = 0,
    Consumed = 1,
    Confirmed = 2,
    Cancelled = 3,
}
impl_enum_conversions!(
    StripReservationState,
    Reserved = 0,
    Consumed = 1,
    Confirmed = 2,
    Cancelled = 3
);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[repr(i32)]
pub enum StripReservationAction {
    #[default]
    Consume = 0,
    Confirm = 1,
    Cancel = 2,
    Renew = 3,
    Publish = 4,
    ReplaceParity = 5,
}
impl_enum_conversions!(
    StripReservationAction,
    Consume = 0,
    Confirm = 1,
    Cancel = 2,
    Renew = 3,
    Publish = 4,
    ReplaceParity = 5
);

// ── Strip types ─────────────────────────────────────────────────

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct MirrorStrip {
    pub segments: Vec<Segment>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct EcStrip {
    pub data_num: u32,
    pub code_num: u32,
    pub ec_state: i32,
    pub segments: Vec<Segment>,
}

/// Oneof `strip` field in `ChunkStrip`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Strip {
    MirrorStrip(MirrorStrip),
    EcStrip(EcStrip),
}

#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct PlacementAssessment {
    pub loss_budget: u32,
    pub max_fragments_per_rack: u32,
    pub max_fragments_per_node: u32,
    pub max_fragments_per_disk: u32,
    pub rack_protected: bool,
    pub node_protected: bool,
    pub disk_protected: bool,
    pub topology_generation: u64,
    pub usage_fresh: bool,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct ChunkStrip {
    pub chunk_offset: u32,
    pub strip_sequence: u16,
    pub unit_kb: u32,
    pub capacity: u32,
    pub create_ts_ms: u64,
    pub sealed_ts_ms: u64,
    pub sealed_length: u32,
    pub strip_type: i32,
    pub strip: Option<Strip>,
    pub usage_bitmap: Vec<u8>,
    /// Replica identities known unavailable until background recovery.
    pub unavailable_segments: Vec<Segment>,
    /// Policy selected when the strip was created.
    pub placement_priority: i32,
    /// Creation-time physical failure-domain assessment.
    pub placement_assessment: Option<PlacementAssessment>,
    /// A durable placement task must improve this temporary EC layout.
    pub placement_repair_required: bool,
    /// Logical unit span covered by a compacted strip; zero means uncompacted.
    pub logical_unit_count: u32,
    /// Presence mask over the compacted strip's logical units; empty when uncompacted.
    pub stored_bitmap: Vec<u8>,
}

// ── Chunk ───────────────────────────────────────────────────────

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct Chunk {
    pub id: Option<ChunkId>,
    /// Monotonic per-chunk modification revision.
    pub modify_ts: u64,
    pub state: i32,
    pub create_ts_ms: u64,
    pub sealed_ts_ms: u64,
    pub capacity: u32,
    pub sealed_length: u32,
    pub strips: Vec<ChunkStrip>,
    pub chunk_type: i32,
    /// Nonzero epoch that exclusively owns shared-chunk advances.
    pub writer_epoch: u64,
    /// Durable physical byte cursor acknowledged to readers.
    pub acknowledged_cursor: u64,
    /// Highest mirror strip durably closed by the writer.
    pub closed_strip_sequence: Option<u16>,
    /// Server-clock deadline after which an Active shared chunk is orphaned.
    pub writer_lease_deadline_ms: u64,
    /// Next identity assigned by append; never decreases after range splices.
    pub next_strip_sequence: u16,
    /// Retired segment sets awaiting the reader layout-validity grace.
    pub cleanup_intents: Vec<StripCleanupIntent>,
    /// Most recently committed fenced replacement operation.
    pub last_strip_replacement: Option<ChunkId>,
    /// Stream/Wal owner identity; other chunk types leave this empty.
    pub owner_key: Vec<u8>,
    /// Immutable bitmap granularity inherited by every strip; zero means the
    /// chunk has no bitmap.
    pub bitmap_unit_bytes: u32,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct StripCleanupIntent {
    pub operation_id: Option<ChunkId>,
    pub retired_segments: Vec<Segment>,
    /// Zero until a cleanup worker observes the retired layout in durable metadata.
    pub not_before_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct NotMyRangeHint {
    pub range_start: u32,
    pub range_end: u32,
    pub instance_id: u64,
    pub rpc_endpoint: String,
    pub sub_range_index: u32,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct Location {
    pub chunk_id: Option<ChunkId>,
    pub offset: u64,
    pub length: u64,
    pub logical_offset: u64,
    pub logical_length: u64,
    /// Bytes after the encoded `length` that the same allocation owns up to the
    /// next bitmap unit boundary. Zero for chunks without a bitmap.
    pub padding_length: u32,
}

// ── RPC request/response types ──────────────────────────────────

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct AllocateChunkRequest {
    pub chunk_id: Option<ChunkId>,
    pub write_granularity: u32,
    pub strip_count: u32,
    pub strip_type: i32,
    pub data_num: u32,
    pub code_num: u32,
    pub copy_count: u32,
    pub chunk_type: i32,
    /// Optional shared-writer epoch. Zero keeps dedicated-chunk semantics.
    pub writer_epoch: u64,
    /// Lease duration installed for a nonzero writer epoch.
    pub writer_lease_ms: u64,
    /// Stable logical owner identity for attributed shared chunks.
    pub owner_key: Vec<u8>,
    /// Bitmap granularity fixed for the chunk; zero for types without a bitmap.
    pub bitmap_unit_bytes: u32,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct AllocateChunkResponse {
    /// Remaining write authority at reply creation, capped by the requested lease.
    pub writer_lease_remaining_ms: u64,
    pub chunk: Option<Chunk>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct AppendChunkRequest {
    pub chunk_id: Option<ChunkId>,
    /// Chunk revision observed by the caller.
    pub modify_ts: u64,
    pub strip_size: u32,
    pub strip_count: u32,
    pub strip_type: i32,
    pub data_num: u32,
    pub code_num: u32,
    pub copy_count: u32,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct AppendChunkResponse {
    /// Revision after a successful append, or the current revision on mismatch.
    pub modify_ts: u64,
    /// Newly appended strips when the request revision matched.
    pub strips: Vec<ChunkStrip>,
    /// Complete current chunk when the request revision was stale.
    pub chunk: Option<Chunk>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct StripReservationGroup {
    pub group_id: Option<ChunkId>,
    pub chunk_id: Option<ChunkId>,
    pub writer_epoch: u64,
    pub lease_generation: u64,
    pub lease_deadline_ms: u64,
    pub placement_epoch: u64,
    pub strips: Vec<ChunkStrip>,
    pub states: Vec<i32>,
    pub parity_segments: Vec<Segment>,
    pub preferred_survivors: Vec<u32>,
    pub data_num: u32,
    pub code_num: u32,
    pub planned_cursors: Vec<u64>,
    pub planned_closed_sequences: Vec<u16>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct ReserveStripGroupRequest {
    pub chunk_id: Option<ChunkId>,
    pub expected_modify_ts: u64,
    pub group_id: Option<ChunkId>,
    pub writer_epoch: u64,
    pub lease_generation: u64,
    pub lease_ms: u64,
    pub strip_size: u32,
    pub strip_count: u32,
    pub copy_count: u32,
    pub conversion_data_num: u32,
    pub conversion_code_num: u32,
    /// Append position supplied by the exclusive writer, including hidden strips.
    pub reservation_offset_kb: Option<u32>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct ReserveStripGroupResponse {
    pub chunk: Option<Chunk>,
    pub group: Option<StripReservationGroup>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct MutateStripReservationRequest {
    pub chunk_id: Option<ChunkId>,
    pub expected_modify_ts: u64,
    pub group_id: Option<ChunkId>,
    pub writer_epoch: u64,
    pub lease_generation: u64,
    pub strip_sequence: u16,
    pub action: i32,
    pub acknowledged_cursor: u64,
    pub closed_strip_sequence: Option<u16>,
    pub lease_ms: u64,
    pub failed_parity: Option<Segment>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct MutateStripReservationResponse {
    pub chunk: Option<Chunk>,
    pub group: Option<StripReservationGroup>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct AdvanceChunkWriteRequest {
    pub chunk_id: Option<ChunkId>,
    pub writer_epoch: u64,
    pub expected_modify_ts: u64,
    pub acknowledged_cursor: u64,
    pub closed_strip_sequence: Option<u16>,
    pub writer_lease_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct AdvanceChunkWriteResponse {
    /// Remaining write authority at reply creation, capped by the requested lease.
    pub writer_lease_remaining_ms: u64,
    pub chunk: Option<Chunk>,
}

/// Raises the valid length an unsealed chunk's record gives to what a
/// reader found. `expected_modify_ts` is the version of the record the
/// reader looked at.
#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct RecordChunkValidLengthRequest {
    pub chunk_id: Option<ChunkId>,
    pub expected_modify_ts: u64,
    pub valid_length: u64,
}

/// The chunk's record after the request, changed or not. The caller compares
/// its cursor with the length it found.
#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct RecordChunkValidLengthResponse {
    pub chunk: Option<Chunk>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct QueryChunkRequest {
    pub chunk_id: Option<ChunkId>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct QueryChunkResponse {
    pub chunk: Option<Chunk>,
    /// Maximum time a caller may continue using the returned layout.
    pub layout_validity_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[repr(i32)]
pub enum SegmentOwnerDisposition {
    #[default]
    Referenced = 0,
    TaskPending = 1,
    Absent = 2,
}
impl_enum_conversions!(
    SegmentOwnerDisposition,
    Referenced = 0,
    TaskPending = 1,
    Absent = 2
);

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct QuerySegmentOwnerRequest {
    pub chunk_id: Option<ChunkId>,
    pub segment: Option<Segment>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct QuerySegmentOwnerResponse {
    pub disposition: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[repr(i32)]
pub enum RelocationHandoffDisposition {
    #[default]
    Accepted = 0,
    Published = 1,
    Stale = 2,
    Rejected = 3,
}
impl_enum_conversions!(
    RelocationHandoffDisposition,
    Accepted = 0,
    Published = 1,
    Stale = 2,
    Rejected = 3
);

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct RelocateSegmentHandoffRequest {
    pub operation_id: Option<ChunkId>,
    pub chunk_id: Option<ChunkId>,
    pub source: Option<Segment>,
    pub target: Option<Segment>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct RelocateSegmentHandoffResponse {
    pub disposition: i32,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct SealChunkRequest {
    pub chunk_id: Option<ChunkId>,
    /// Exact written bytes, including zero for an empty chunk.
    pub seal_bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct SealChunkResponse {
    pub chunk: Option<Chunk>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct DeleteChunkRequest {
    pub chunk_id: Option<ChunkId>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct DeleteChunkResponse {
    pub chunk: Option<Chunk>,
}

/// The most ranges one `DeleteChunkRangeRequest` may carry.
pub const MAX_DELETE_CHUNK_RANGES: usize = 4096;

/// Exact half-open byte range `[offset, offset + size)` of one chunk.
/// Both fields are independent u32 byte values; no KiB conversion or rounding applies.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ChunkRange {
    pub offset: u32,
    pub size: u32,
}

/// Ranges of one chunk to retire. Every call persists the chunk record, so a
/// caller with several ranges of a chunk sends them together: they are
/// validated as a whole and cleared by one metadata mutation.
#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct DeleteChunkRangeRequest {
    pub chunk_id: Option<ChunkId>,
    pub ranges: Vec<ChunkRange>,
    /// Optional layout precondition. Zero lets ChunkDB qualify its current layout.
    pub expected_modify_ts: u64,
    /// What the sender knows to be written, zero when it knows nothing. An
    /// Active chunk's recorded length is raised to it in the same mutation.
    pub valid_length: u64,
}

impl DeleteChunkRangeRequest {
    /// A request for the single range `[offset, offset + size)`.
    #[must_use]
    pub fn one(chunk_id: ChunkId, offset: u32, size: u32) -> Self {
        Self {
            chunk_id: Some(chunk_id),
            ranges: vec![ChunkRange { offset, size }],
            expected_modify_ts: 0,
            valid_length: 0,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct DeleteChunkRangeResponse {
    /// True only after physical resources for the requested ranges are released.
    pub reclaimed: bool,
    /// The chunk record after the call.
    pub chunk: Option<Chunk>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct AllocateReplacementSegmentRequest {
    pub chunk_id: Option<ChunkId>,
    pub old_segment: Option<Segment>,
    pub surviving_segments: Vec<Segment>,
    pub exclude_disk_ids: Vec<DiskId>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct AllocateReplacementSegmentResponse {
    pub segment: Option<Segment>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct DiscardReplacementSegmentRequest {
    pub chunk_id: Option<ChunkId>,
    pub segment: Option<Segment>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct DiscardReplacementSegmentResponse {}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct ReplaceChunkStripRangeRequest {
    pub chunk_id: Option<ChunkId>,
    pub expected_modify_ts: u64,
    pub start_index: u32,
    pub old_strips: Vec<ChunkStrip>,
    pub replacement_strips: Vec<ChunkStrip>,
    pub operation_id: Option<ChunkId>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct ReplaceChunkStripRangeResponse {
    pub chunk: Option<Chunk>,
}

/// Versioned routed request for a verified corrupt EC fragment recovery.
#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct AdHocEcRecoveryRequest {
    pub version: u16,
    pub chunk_id: Option<ChunkId>,
    pub expected_modify_ts: u64,
    pub strip_sequence: u16,
    pub failed_segment: Option<Segment>,
    pub operation_id: Option<ChunkId>,
    /// False records verified corruption; true also waits for rebuilt bytes.
    pub request_full_block: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum AdHocEcRecoveryDisposition {
    #[default]
    Started,
    Coalesced,
    Stale,
    Healed,
    Incompatible,
    InsufficientShards,
    Saturated,
    Marked,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct AdHocEcRecoveryResponse {
    pub disposition: AdHocEcRecoveryDisposition,
    pub data: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct ListChunksRequest {
    pub start_token: Option<ChunkId>,
    pub partition: u32,
    pub max_keys: u32,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct ListChunksResponse {
    pub chunks: Vec<Chunk>,
    pub next_token: Option<ChunkId>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct TriggerConversionRequest {
    pub chunk_id: Option<ChunkId>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct TriggerConversionResponse {
    pub accepted_groups: u64,
}

/// Server-local batch conversion filter.
#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ConversionFilter {
    /// Restrict the scan to sealed chunks.
    pub sealed_only: bool,
    /// Stop after this many candidate chunks. Zero uses the server page bound.
    pub max_chunks: u32,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct TriggerConversionBatchRequest {
    pub filter: ConversionFilter,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct TriggerConversionBatchResponse {
    pub accepted_chunks: u64,
}

/// Begin the foreground no-reread conversion path for one exact mirror range.
#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct PrepareMirrorToEcConversionRequest {
    pub chunk_id: Option<ChunkId>,
    pub expected_modify_ts: u64,
    pub start_index: u32,
    pub old_strips: Vec<ChunkStrip>,
    pub data_num: u32,
    pub code_num: u32,
    pub client_owner: u64,
    pub claim_lease_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct PrepareMirrorToEcConversionResponse {
    pub task_id: Option<ChunkId>,
    pub operation_id: Option<ChunkId>,
    pub replacement_strip: Option<ChunkStrip>,
}

/// Publish a prepared conversion after every replacement shard is durable.
#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct CompleteMirrorToEcConversionRequest {
    pub chunk_id: Option<ChunkId>,
    pub task_id: Option<ChunkId>,
    pub client_owner: u64,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
pub struct CompleteMirrorToEcConversionResponse {
    pub chunk: Option<Chunk>,
}
