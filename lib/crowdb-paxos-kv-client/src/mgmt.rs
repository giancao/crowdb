// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Requests to the management API of a `crowdb-paxos-kv-server`.
//!
//! [`ServerClient`] is bound to one node's management address. The
//! membership operations are made of its requests; the console and the
//! leader of Group 0 both run them.

mod api;
mod error;
mod http;

pub use error::{Error, Result};
pub use http::ServerClient;

/// Log one outbound HTTP call as a structured `tracing::debug!` event.
/// `body_summary` carries an error detail or short response note (no secrets).
pub fn log_ops_http(
    corr_id: &str,
    method: &str,
    url: &str,
    status: u16,
    duration_ms: u128,
    body_summary: Option<&str>,
) {
    let dur = u64::try_from(duration_ms).unwrap_or(u64::MAX);
    if let Some(body) = body_summary {
        tracing::debug!(
            corr_id = corr_id,
            method = method,
            url = url,
            status = status,
            duration_ms = dur,
            body = body,
            "ops http",
        );
    } else {
        tracing::debug!(
            corr_id = corr_id,
            method = method,
            url = url,
            status = status,
            duration_ms = dur,
            "ops http",
        );
    }
}
