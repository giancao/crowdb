// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Chunk lifecycle state, serialization, and orchestration.

mod handler;
mod replacement;
pub mod state;

pub(crate) use handler::segments_referenced_in_chunk;
pub use handler::{
    AppendChunkOutcome, CacheHint, ChunkGuard, ChunkLockMap, LifecycleError, LifecycleHandler, LockPolicy,
    ReservationFence, ReservationMutation, ReservationRecovery, ReservationUpdate, ReserveGroupSpec,
    DEFAULT_WRITER_LIVENESS_MS, DEFAULT_WRITE_REQUEST_AGE_MS, MIN_WRITER_LIVENESS_MS,
};
pub use state::{ChunkState, StateTransitionError};

/// Renew after four fifths of the granted interval have elapsed.
pub(crate) fn writer_renew_at_ms(granted_at_ms: u64, eligible_at_ms: u64) -> u64 {
    let renew_at = eligible_at_ms - eligible_at_ms.saturating_sub(granted_at_ms) / 5;
    renew_at.min(writer_fence_at_ms(eligible_at_ms))
}

/// Stop accepting the writer before its `FinalizeChunk` task becomes eligible.
pub(crate) const fn writer_fence_at_ms(eligible_at_ms: u64) -> u64 {
    use crowdb_protocol::timing::{DEFAULT_SELF_FENCE_MARGIN_MS, MAX_WRITE_CLOCK_SKEW_MS};

    eligible_at_ms.saturating_sub(MAX_WRITE_CLOCK_SKEW_MS + DEFAULT_SELF_FENCE_MARGIN_MS)
}
