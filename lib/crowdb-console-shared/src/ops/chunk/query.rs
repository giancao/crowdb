// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Bounded, read-only `ChunkDB` chunk queries with routed detail and real placements.

use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::ops::RangeInclusive;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crowdb_chunkdb_client::{ChunkdbClient, ChunkdbRpcTransport};
use crowdb_paxos_kv_client::{
    ChunkHashSlotMapClient, GetOutcome, PaxosKvClient, RangeBindingClient, ReadMode, ServiceRegistryClient,
};
use crowdb_protocol::chunkdb::rpc::{Chunk, ChunkType, ListChunksRequest, QueryChunkRequest};
use crowdb_protocol::common::ChunkId;
use crowdb_protocol::key::{ChunkHashSlotMapHeadKey, TextKey};
use serde::Serialize;
use serde_json::{json, Value};

use super::ChunkQueryError;
use crate::ops::{hardware, kv_data, OpContext};

/// Live `ChunkDB` owners one list may ask.
pub const MAX_LIVE_OWNERS: usize = 32;
/// Time each owner has to answer one list window.
pub const OWNER_TIMEOUT: Duration = Duration::from_secs(3);
/// Window sizes accepted by both chunk lists.
pub const LIST_LIMITS: RangeInclusive<u32> = 1..=256;
/// Window size when the caller gives none.
pub const DEFAULT_LIST_LIMIT: u32 = 100;
/// Chunk type bytes accepted by the Paxos group list (all protocol `ChunkType` values).
pub const PXGROUP_CHUNK_TYPES: RangeInclusive<u8> = 1..=10;

const CHUNK_KEY_PREFIX: &[u8] = b"/chunk/";

/// Parse a chunk ID written as 32 hex digits.
///
/// # Errors
/// [`ChunkQueryError::Invalid`] for any other text.
pub fn parse_chunk_id(text: &str) -> Result<ChunkId, ChunkQueryError> {
    let invalid = || ChunkQueryError::Invalid("Chunk ID must be 32 hex digits".into());
    let bytes: [u8; 16] = hex::decode(text)
        .map_err(|_| invalid())?
        .try_into()
        .map_err(|_| invalid())?;
    Ok(crowdb_protocol::chunk_id::ChunkIdParts::from_bytes(&bytes).to_proto())
}

/// The 32 hex digit form of a chunk ID.
#[must_use]
pub fn chunk_id_text(id: ChunkId) -> String {
    format!("{:016x}{:016x}", id.high, id.low)
}

fn protect_integer_precision(value: &mut Value) {
    match value {
        Value::Number(number) if number.as_u64().is_some_and(|n| n > 9_007_199_254_740_991) => {
            *value = Value::String(number.to_string());
        }
        Value::Array(values) => values.iter_mut().for_each(protect_integer_precision),
        Value::Object(values) => values.values_mut().for_each(protect_integer_precision),
        _ => {}
    }
}

/// A chunk record as JSON, with integers beyond 2^53 as strings and the ID in hex.
#[must_use]
pub fn chunk_json(chunk: &Chunk) -> Value {
    let mut value = json!(chunk);
    protect_integer_precision(&mut value);
    value["id_hex"] = chunk.id.map_or(Value::Null, |id| json!(chunk_id_text(id)));
    value
}

fn observed_at_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| {
            u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
        })
}

fn unavailable(error: impl std::fmt::Display) -> ChunkQueryError {
    ChunkQueryError::Unavailable(error.to_string())
}

fn validate_chunk_type(kind: i32) -> Result<u8, ChunkQueryError> {
    ChunkType::try_from(kind)
        .ok()
        .and_then(|_| u8::try_from(kind).ok())
        .filter(|byte| PXGROUP_CHUNK_TYPES.contains(byte))
        .ok_or_else(|| ChunkQueryError::Invalid("chunk_type must be between 1 and 10".into()))
}

/// A validated window over every live owner's chunks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkListRequest {
    prefix: String,
    chunk_type: Option<i32>,
    after: Option<ChunkId>,
    limit: u32,
}

impl ChunkListRequest {
    /// Validate a list window before any cluster access.
    ///
    /// # Errors
    /// [`ChunkQueryError::Invalid`] for a prefix that is not at most 32 hex
    /// digits, a chunk type outside 1–10, a limit outside 1–256 or an `after`
    /// that is not a chunk ID.
    pub fn new(
        prefix: &str,
        chunk_type: Option<i32>,
        after: Option<&str>,
        limit: Option<u32>,
    ) -> Result<Self, ChunkQueryError> {
        let prefix = prefix.to_ascii_lowercase();
        if prefix.len() > 32 || !prefix.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(ChunkQueryError::Invalid(
                "Chunk prefix must contain at most 32 hex digits".into(),
            ));
        }
        if let Some(kind) = chunk_type {
            let _ = validate_chunk_type(kind)?;
        }
        let limit = limit.unwrap_or(DEFAULT_LIST_LIMIT);
        if !LIST_LIMITS.contains(&limit) {
            return Err(ChunkQueryError::Invalid("limit must be between 1 and 256".into()));
        }
        let after = after.map(parse_chunk_id).transpose()?;
        Ok(Self {
            prefix,
            chunk_type,
            after,
            limit,
        })
    }
}

/// One chunk and the owner that listed it.
#[derive(Debug, Clone, PartialEq)]
pub struct ListedChunk {
    pub owner: u64,
    pub chunk: Chunk,
}

/// An owner, or the serving map itself when `owner` is `None`, that kept the
/// list from being complete.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct OwnerFailure {
    pub owner: Option<String>,
    pub error: String,
}

/// One merged window. A window with failures carries no `next`.
#[derive(Debug, Clone, PartialEq)]
pub struct ChunkListPage {
    pub chunks: Vec<ListedChunk>,
    pub scanned: usize,
    pub next: Option<String>,
    pub failures: Vec<OwnerFailure>,
    pub owners: usize,
    pub observed_at_ms: u64,
}

impl ChunkListPage {
    /// The response body of `GET /api/chunks`.
    #[must_use]
    pub fn to_json(&self) -> Value {
        let chunks: Vec<_> = self
            .chunks
            .iter()
            .map(|listed| {
                let mut value = chunk_json(&listed.chunk);
                value["owner"] = json!(listed.owner.to_string());
                value
            })
            .collect();
        json!({"chunks":chunks,"scanned":self.scanned,"next":self.next,"failures":self.failures,
            "observed_at_ms":self.observed_at_ms,"source":"chunkdb","owners":self.owners})
    }
}

/// What one owner returned for a window: its chunks or why it could not answer.
pub type OwnerPage = Result<Vec<Chunk>, String>;

/// Merge owner windows by chunk identity, keep the first `limit` IDs and then
/// apply the prefix and type filters. `unregistered` lists owners that hold
/// serving hash slots without a live registration, or why the serving map
/// could not be read.
#[must_use]
pub fn merge_owner_pages(
    request: &ChunkListRequest,
    owners: usize,
    pages: Vec<(u64, OwnerPage)>,
    unregistered: Result<Vec<u64>, String>,
    observed_at_ms: u64,
) -> ChunkListPage {
    let mut candidates = BTreeMap::new();
    let mut failures = Vec::new();
    for (owner, page) in pages {
        match page {
            Ok(chunks) => {
                for chunk in chunks {
                    if let Some(id) = chunk.id {
                        candidates.insert(chunk_id_text(id), (owner, chunk));
                    }
                }
            }
            Err(error) => failures.push(OwnerFailure {
                owner: Some(owner.to_string()),
                error,
            }),
        }
    }
    match unregistered {
        Ok(owners) => failures.extend(owners.into_iter().map(|owner| OwnerFailure {
            owner: Some(owner.to_string()),
            error: "owns hash slots but has no live registration".into(),
        })),
        Err(error) => failures.push(OwnerFailure {
            owner: None,
            error: format!("serving hash slot map: {error}"),
        }),
    }
    let limit = request.limit as usize;
    let more = candidates.len() > limit;
    let scanned: Vec<_> = candidates.into_iter().take(limit).collect();
    let after = scanned.last().map(|(id, _)| id.clone());
    let chunks = scanned
        .iter()
        .filter(|(id, (_, chunk))| {
            id.starts_with(&request.prefix)
                && request.chunk_type.map_or(true, |kind| kind == chunk.chunk_type)
        })
        .map(|(_, (owner, chunk))| ListedChunk {
            owner: *owner,
            chunk: chunk.clone(),
        })
        .collect();
    ChunkListPage {
        chunks,
        scanned: scanned.len(),
        next: if more && failures.is_empty() { after } else { None },
        failures,
        owners,
        observed_at_ms,
    }
}

/// List one window across every live `ChunkDB` owner.
///
/// # Errors
/// [`ChunkQueryError::Unavailable`] when the registry cannot be read or more
/// than 32 owners are live. Owner errors are reported in the page.
pub async fn list_chunks(
    ctx: &OpContext,
    transport: &Arc<ChunkdbRpcTransport>,
    request: &ChunkListRequest,
) -> Result<ChunkListPage, ChunkQueryError> {
    let kv = ctx.kv_arc();
    let instances = ServiceRegistryClient::from_shared(Arc::clone(kv))
        .read_all_instances("chunkdb")
        .await
        .map_err(unavailable)?;
    if instances.len() > MAX_LIVE_OWNERS {
        return Err(unavailable("Chunk query supports at most 32 live owners"));
    }
    let registered: Vec<u64> = instances.iter().map(|(id, _)| *id).collect();
    let queries = futures::future::join_all(instances.iter().map(|(id, instance)| {
        let list = ListChunksRequest {
            start_token: request.after,
            // Read one extra record to prove that another window exists.
            max_keys: request.limit + 1,
            ..Default::default()
        };
        async move {
            let page = match tokio::time::timeout(
                OWNER_TIMEOUT,
                transport.send_list_chunks(&instance.rpc_endpoint, &list),
            )
            .await
            {
                Ok(Ok(page)) => Ok(page.chunks),
                Ok(Err(error)) => Err(error.to_string()),
                Err(_) => Err("query timed out".to_string()),
            };
            (*id, page)
        }
    }));
    let (pages, unregistered) = tokio::join!(queries, unregistered_owners(kv, &registered));
    Ok(merge_owner_pages(
        request,
        instances.len(),
        pages,
        unregistered,
        observed_at_ms(),
    ))
}

/// Instances that own serving hash slots without a live registration. Nobody
/// can be asked for their chunks, so the list reports each one as a failed owner.
async fn unregistered_owners(kv: &Arc<PaxosKvClient>, registered: &[u64]) -> Result<Vec<u64>, String> {
    let head = ChunkHashSlotMapHeadKey::Service.to_path();
    let published = kv
        .get(0, 0, head.as_bytes(), ReadMode::Linearizable, None)
        .await
        .map_err(|error| error.to_string())?;
    // No instance owns a hash slot before the serving map is published.
    if !matches!(published, GetOutcome::Found { .. }) {
        return Ok(Vec::new());
    }
    let map = ChunkHashSlotMapClient::new(Arc::clone(kv))
        .read_service()
        .await
        .map_err(|error| error.to_string())?;
    Ok(map
        .bindings()
        .iter()
        .filter(|binding| !binding.hash_slots.is_empty() && !registered.contains(&binding.owner))
        .map(|binding| binding.owner)
        .collect())
}

/// A validated window over the chunk records stored in one Paxos group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PxgroupChunkRequest {
    store_id: u64,
    group_id: u64,
    scan_prefix: Vec<u8>,
    start_after: Vec<u8>,
    limit: u32,
}

impl PxgroupChunkRequest {
    /// Validate a group window before any cluster access.
    ///
    /// # Errors
    /// [`ChunkQueryError::Invalid`] for a limit outside 1–256, a chunk type
    /// outside 1–10 or a `start_after` that is not hex.
    pub fn new(
        store_id: u64,
        group_id: u64,
        start_after: Option<&str>,
        limit: Option<u32>,
        chunk_type: Option<i32>,
    ) -> Result<Self, ChunkQueryError> {
        let limit = limit.unwrap_or(DEFAULT_LIST_LIMIT);
        if !LIST_LIMITS.contains(&limit) {
            return Err(ChunkQueryError::Invalid("limit must be between 1 and 256".into()));
        }
        let mut scan_prefix = CHUNK_KEY_PREFIX.to_vec();
        if let Some(kind) = chunk_type {
            scan_prefix.push(validate_chunk_type(kind)?);
        }
        let start_after = start_after
            .map(|token| {
                hex::decode(token)
                    .map_err(|_| ChunkQueryError::Invalid("start_after must be a hex key token".into()))
            })
            .transpose()?
            .unwrap_or_default();
        Ok(Self {
            store_id,
            group_id,
            scan_prefix,
            start_after,
            limit,
        })
    }
}

/// One chunk record key and, when its value decodes, the record.
#[derive(Debug, Clone, PartialEq)]
pub struct PxgroupChunk {
    pub chunk_id: String,
    pub key_hex: String,
    pub metadata: Option<Chunk>,
}

/// One scanned window of a group's chunk records.
#[derive(Debug, Clone, PartialEq)]
pub struct PxgroupChunkPage {
    pub store_id: u64,
    pub group_id: u64,
    pub items: Vec<PxgroupChunk>,
    pub truncated: bool,
    pub next_start_after: Option<String>,
}

impl PxgroupChunkPage {
    /// The response body of `GET /api/stores/:sid/groups/:gid/chunks`.
    #[must_use]
    pub fn to_json(&self) -> Value {
        let items: Vec<_> = self
            .items
            .iter()
            .map(|item| {
                let metadata = item.metadata.as_ref();
                json!({
                    "chunk_id": item.chunk_id,
                    "key_hex": item.key_hex,
                    "chunk_type": metadata.map(|chunk| chunk.chunk_type),
                    "state": metadata.map(|chunk| chunk.state),
                    "capacity": metadata.map(|chunk| chunk.capacity),
                    "sealed_length": metadata.map(|chunk| chunk.sealed_length),
                    "strip_count": metadata.map(|chunk| chunk.strips.len()),
                })
            })
            .collect();
        json!({
            "store_id": self.store_id, "group_id": self.group_id, "items": items,
            "truncated": self.truncated, "next_start_after": self.next_start_after, "source": "pxgroup",
        })
    }
}

/// Decode one scanned window. Keys that are not a chunk record are skipped.
#[must_use]
pub fn pxgroup_page<K: AsRef<[u8]>, V: AsRef<[u8]>>(
    request: &PxgroupChunkRequest,
    entries: Vec<(K, V)>,
    truncated: bool,
) -> PxgroupChunkPage {
    let next_start_after = truncated
        .then(|| entries.last().map(|(key, _)| hex::encode(key)))
        .flatten();
    let items = entries
        .into_iter()
        .filter_map(|(key, value)| {
            let chunk_id = key
                .as_ref()
                .strip_prefix(CHUNK_KEY_PREFIX)
                .filter(|id| id.len() == 16)
                .map(hex::encode)?;
            Some(PxgroupChunk {
                chunk_id,
                key_hex: hex::encode(&key),
                metadata: crowdb_protocol::decode_chunk_record(value.as_ref()).ok(),
            })
        })
        .collect();
    PxgroupChunkPage {
        store_id: request.store_id,
        group_id: request.group_id,
        items,
        truncated,
        next_start_after,
    }
}

/// Scan only `ChunkDB` chunk records owned by one Paxos group through the KV
/// client. Other KV records in the group are excluded.
///
/// # Errors
/// [`ChunkQueryError::Unavailable`] when the scan fails.
pub async fn list_pxgroup_chunks(
    ctx: &OpContext,
    request: &PxgroupChunkRequest,
) -> Result<PxgroupChunkPage, ChunkQueryError> {
    let outcome = kv_data::scan(
        ctx,
        request.store_id,
        request.group_id,
        &request.scan_prefix,
        &request.start_after,
        request.limit,
    )
    .await
    .map_err(unavailable)?;
    Ok(pxgroup_page(request, outcome.items, outcome.truncated))
}

/// Where one disk sits in the hardware hierarchy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiskPlacement {
    pub disk_id: String,
    pub rack_id: String,
    pub node_id: String,
    pub disk_group_id: String,
    pub unit_size: u32,
}

/// A routed chunk record and the disk placements observed with it.
#[derive(Debug, Clone, PartialEq)]
pub struct ChunkDetail {
    pub chunk: Chunk,
    pub layout_validity_ms: u64,
    pub observed_at_ms: u64,
    pub placements: Vec<DiskPlacement>,
    pub placement_error: Option<String>,
    pub placement_observed_at_ms: u64,
}

impl ChunkDetail {
    /// The response body of `GET /api/chunks/:id`.
    #[must_use]
    pub fn to_json(&self) -> Value {
        let placements: Vec<_> = self
            .placements
            .iter()
            .map(|disk| {
                json!({"disk_id":disk.disk_id,"rack_id":disk.rack_id,"node_id":disk.node_id,
                    "disk_group_id":disk.disk_group_id,"unit_size":disk.unit_size})
            })
            .collect();
        json!({"chunk":chunk_json(&self.chunk),"layout_validity_ms":self.layout_validity_ms,
            "observed_at_ms":self.observed_at_ms,"placements":placements,"placement_error":self.placement_error,
            "placement_observed_at_ms":self.placement_observed_at_ms})
    }
}

/// Query one chunk through its routed owner, then read the disk placements.
///
/// # Errors
/// [`ChunkQueryError::Unavailable`] when the query fails and
/// [`ChunkQueryError::NotFound`] when the chunk does not exist. A failed
/// placement read is reported in the detail.
pub async fn chunk_detail(
    ctx: &OpContext,
    transport: &Arc<ChunkdbRpcTransport>,
    route_refresh_interval_ms: NonZeroU64,
    chunk_id: ChunkId,
) -> Result<ChunkDetail, ChunkQueryError> {
    let kv = ctx.kv_arc();
    let client = ChunkdbClient::new(
        ServiceRegistryClient::from_shared(Arc::clone(kv)),
        Arc::clone(transport),
    )
    .with_registry_refresh_interval(route_refresh_interval_ms)
    .with_range_binding(RangeBindingClient::from_shared(Arc::clone(kv)));
    let result = client
        .query_chunk(QueryChunkRequest {
            chunk_id: Some(chunk_id),
        })
        .await
        .map_err(unavailable)?;
    let chunk = result
        .chunk
        .ok_or_else(|| ChunkQueryError::NotFound("Chunk not found".into()))?;
    let chunk_observed_at_ms = observed_at_ms();
    let (placements, placement_error) = match placement_snapshot(ctx).await {
        Ok(placements) => (placements, None),
        Err(error) => (Vec::new(), Some(error)),
    };
    Ok(ChunkDetail {
        chunk,
        layout_validity_ms: result.layout_validity_ms,
        observed_at_ms: chunk_observed_at_ms,
        placements,
        placement_error,
        placement_observed_at_ms: observed_at_ms(),
    })
}

async fn placement_snapshot(ctx: &OpContext) -> Result<Vec<DiskPlacement>, String> {
    let nodes = hardware::list_nodes_from_group0(ctx, None)
        .await
        .map_err(|error| error.to_string())?;
    let mut placements = Vec::new();
    for node in nodes {
        for group in hardware::list_disk_groups_from_group0(ctx, node.id)
            .await
            .map_err(|error| error.to_string())?
        {
            for disk in hardware::list_disks_from_group0(ctx, node.id, group.id)
                .await
                .map_err(|error| error.to_string())?
            {
                placements.push(DiskPlacement {
                    disk_id: disk.disk_id,
                    rack_id: node.rack_id.to_string(),
                    node_id: node.id.to_string(),
                    disk_group_id: group.id.to_string(),
                    unit_size: disk.unit_size_bytes,
                });
            }
        }
    }
    Ok(placements)
}
