// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Chunk domain operations: the read-only chunk and hash slot queries shared
//! by the Web console and the CLI, and `DiskDB` endpoint discovery.

mod hash_slots;
mod query;

pub use hash_slots::{
    hash_slot_window, hash_slots, HashSlotAnswer, HashSlotLayer, HashSlotOwners, HashSlotParams,
    HashSlotRequest, HashSlotSelection, HashSlotWindow, DEFAULT_HASH_SLOT_LIMIT, HASH_SLOT_LIMITS,
};
pub use query::{
    chunk_detail, chunk_id_text, chunk_json, list_chunks, list_pxgroup_chunks, merge_owner_pages,
    parse_chunk_id, pxgroup_page, ChunkDetail, ChunkListPage, ChunkListRequest, DiskPlacement, ListedChunk,
    OwnerFailure, OwnerPage, PxgroupChunk, PxgroupChunkPage, PxgroupChunkRequest, DEFAULT_LIST_LIMIT,
    LIST_LIMITS, MAX_LIVE_OWNERS, OWNER_TIMEOUT, PXGROUP_CHUNK_TYPES,
};

use std::sync::Arc;

use crowdb_paxos_kv_client::ServiceDiscoveryClient;

use crate::error::{Error, Result};
use crate::ops::OpContext;

/// Why a chunk query produced no answer. The message is shown as is by the
/// Web console and the CLI.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ChunkQueryError {
    /// The input is malformed; nothing was sent to the cluster.
    #[error("{0}")]
    Invalid(String),
    /// The requested chunk does not exist.
    #[error("{0}")]
    NotFound(String),
    /// The caller's hash slot map generation is stale.
    #[error("{0}")]
    Conflict(String),
    /// The cluster could not answer.
    #[error("{0}")]
    Unavailable(String),
}

/// Discover a living diskdb instance's RPC endpoint via the group-0
/// service registry. If `explicit_endpoint` is `Some`, return it
/// directly (override / test exception — no discovery query). If
/// `None`, use the context's `ServiceDiscoveryClient` to find a
/// living diskdb instance (round-robin selection).
///
/// # Errors
/// - [`Error::NotImplemented`] if discovery is not configured and no
///   explicit endpoint was provided.
/// - [`Error::KvClient`] if the group-0 registry is unreachable.
/// - [`Error::KvClient`] with `NoLivingInstances` if no living diskdb
///   instances are registered.
pub async fn discover_diskdb_endpoint(ctx: &OpContext, explicit_endpoint: Option<&str>) -> Result<String> {
    if let Some(ep) = explicit_endpoint {
        return Ok(ep.to_string());
    }
    let discovery: &Arc<ServiceDiscoveryClient> = ctx.discovery_or_error()?;
    let instance = discovery.discover_one("diskdb").await.map_err(Error::KvClient)?;
    Ok(instance.rpc_endpoint)
}

/// Discover all living diskdb instances via the group-0 service
/// registry. Returns a vector of `(instance_id, rpc_endpoint)` pairs.
///
/// # Errors
/// - [`Error::NotImplemented`] if discovery is not configured.
/// - [`Error::KvClient`] if the group-0 registry is unreachable.
pub async fn discover_all_diskdb_endpoints(ctx: &OpContext) -> Result<Vec<(u64, String)>> {
    let discovery = ctx.discovery_or_error()?;
    let instances = discovery.discover_all("diskdb").await.map_err(Error::KvClient)?;
    Ok(instances
        .into_iter()
        .map(|(id, v)| (id, v.rpc_endpoint))
        .collect())
}

/// Deploy a diskdb instance on a node. Stub — not yet implemented.
/// The actual deploy logic is in `app/crowdb-web/src/diskdb_lifecycle.rs`
/// (web-only); this ops helper will be wired when the CLI gains
/// diskdb deploy capability.
///
/// # Errors
/// Always returns [`Error::NotImplemented`] until the chunk domain is wired.
pub fn diskdb_deploy(_ctx: &OpContext, node_id: u64) -> Result<()> {
    Err(Error::NotImplemented(format!("diskdb_deploy on node {node_id}")))
}
