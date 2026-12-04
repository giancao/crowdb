// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Shared write-admission ceilings and owner self-fence timing defaults.

use std::sync::atomic::{AtomicU64, Ordering};

/// Default lifetime of a chunk writer grant.
pub const DEFAULT_WRITER_LIVENESS_MS: u64 = 15 * 60 * 1_000;

/// The oldest write a `DiskIO` may still admit, and the most a service may
/// name as its own [`write_request_age_ms`].
pub const MAX_WRITE_REQUEST_AGE_MS: u64 = 30_000;

static WRITE_REQUEST_AGE_MS: AtomicU64 = AtomicU64::new(MAX_WRITE_REQUEST_AGE_MS);

/// How long this process lets the writes of a writer that lost its authority
/// age out before it relies on their absence. It is the protocol ceiling
/// unless the service's configuration named less, and it must not be less
/// than what any `DiskIO` its data reaches still admits.
#[must_use]
pub fn write_request_age_ms() -> u64 {
    WRITE_REQUEST_AGE_MS.load(Ordering::Relaxed)
}

/// A write request age outside `1..=MAX_WRITE_REQUEST_AGE_MS`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InvalidWriteRequestAge(pub u64);

impl std::fmt::Display for InvalidWriteRequestAge {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "write request age {} ms is not between 1 and {MAX_WRITE_REQUEST_AGE_MS}",
            self.0
        )
    }
}

impl std::error::Error for InvalidWriteRequestAge {}

/// Take this process's [`write_request_age_ms`] from its service's
/// configuration. A service calls this once, before it waits for any writer.
/// # Errors
/// Rejects zero and an age above the protocol ceiling.
pub fn set_write_request_age_ms(age_ms: u64) -> Result<(), InvalidWriteRequestAge> {
    if age_ms == 0 || age_ms > MAX_WRITE_REQUEST_AGE_MS {
        return Err(InvalidWriteRequestAge(age_ms));
    }
    WRITE_REQUEST_AGE_MS.store(age_ms, Ordering::Relaxed);
    Ok(())
}
pub const MAX_WRITE_CLOCK_SKEW_MS: u64 = 1_000;
pub const DEFAULT_SELF_FENCE_MARGIN_MS: u64 = 1_000;
/// Extra delay before an expired liveness task reads an abandoned tail.
/// Request age bounds late admission. Ordered drains must separately wait
/// for already submitted backend IO before a final frame scan or reuse.
pub const DEFAULT_FINALIZER_SCANNER_MARGIN_MS: u64 = 1_000;
