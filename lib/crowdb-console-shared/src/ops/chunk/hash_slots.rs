// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Bounded owner-specific windows over validated fixed hash slot maps.

use std::ops::RangeInclusive;

use crowdb_paxos_kv_client::ChunkHashSlotMapClient;
use crowdb_protocol::chunk_hash_slot::{
    ChunkHashSlot, ChunkHashSlotBitmap, ChunkStorageGroup, CHUNK_HASH_SLOT_COUNT,
};
use serde_json::{json, Value};

use super::ChunkQueryError;
use crate::ops::OpContext;

/// Owner window sizes.
pub const HASH_SLOT_LIMITS: RangeInclusive<usize> = 1..=100;
/// Owner window size when the caller gives none.
pub const DEFAULT_HASH_SLOT_LIMIT: usize = 32;

/// The two fixed hash slot maps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HashSlotLayer {
    /// Hash slot to serving `ChunkDB` instance.
    Service,
    /// Hash slot to metadata Paxos store and group.
    Storage,
}

impl HashSlotLayer {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Service => "service",
            Self::Storage => "storage",
        }
    }
}

/// What to read from a layer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HashSlotSelection {
    /// The owner of every hash slot.
    Bitmap,
    /// The hash slots of one serving instance.
    Service { instance_id: u64 },
    /// The hash slots of one ordinary storage group.
    Storage { owner: ChunkStorageGroup },
}

/// A validated hash slot query.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HashSlotRequest {
    layer: HashSlotLayer,
    selection: HashSlotSelection,
    after: Option<u16>,
    generation: Option<u64>,
    limit: usize,
}

/// The query fields of `GET /api/chunk-hash-slots`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HashSlotParams<'a> {
    pub layer: &'a str,
    pub instance_id: Option<u64>,
    pub store_id: Option<u64>,
    pub group_id: Option<u64>,
    pub after: Option<u16>,
    pub generation: Option<u64>,
    pub limit: Option<usize>,
    pub view: Option<&'a str>,
}

impl HashSlotRequest {
    /// Validate a hash slot query before any cluster access.
    ///
    /// # Errors
    /// [`ChunkQueryError::Invalid`] for a limit outside 1–100, an `after`
    /// outside 0–1023, an unknown layer or view, or a missing owner.
    pub fn new(params: &HashSlotParams<'_>) -> Result<Self, ChunkQueryError> {
        let invalid = |message: &str| ChunkQueryError::Invalid(message.into());
        let limit = params.limit.unwrap_or(DEFAULT_HASH_SLOT_LIMIT);
        if !HASH_SLOT_LIMITS.contains(&limit)
            || params.after.is_some_and(|after| after >= CHUNK_HASH_SLOT_COUNT)
        {
            return Err(invalid(
                "Hash slot limit must be 1–100 and after must be within 0–1023",
            ));
        }
        let layer = match params.layer {
            "service" => HashSlotLayer::Service,
            "storage" => HashSlotLayer::Storage,
            _ => return Err(invalid("Hash slot layer must be service or storage")),
        };
        let selection = match (params.view, layer) {
            (Some("bitmap"), _) => HashSlotSelection::Bitmap,
            (Some(_), _) => return Err(invalid("Unknown hash slot view")),
            (None, HashSlotLayer::Service) => HashSlotSelection::Service {
                instance_id: params
                    .instance_id
                    .filter(|id| *id != 0)
                    .ok_or_else(|| invalid("instance_id is required"))?,
            },
            (None, HashSlotLayer::Storage) => HashSlotSelection::Storage {
                owner: ChunkStorageGroup {
                    store_id: params.store_id.ok_or_else(|| invalid("store_id is required"))?,
                    group_id: params
                        .group_id
                        .filter(|id| *id != 0)
                        .ok_or_else(|| invalid("An ordinary group_id is required"))?,
                },
            },
        };
        Ok(Self {
            layer,
            selection,
            after: params.after,
            generation: params.generation,
            limit,
        })
    }

    #[must_use]
    pub fn layer(&self) -> HashSlotLayer {
        self.layer
    }
}

/// One owner's hash slots after `after`, at most `limit` of them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HashSlotWindow {
    pub layer: HashSlotLayer,
    pub generation: u64,
    pub assigned: bool,
    pub owned_count: usize,
    pub hash_slots: Vec<u16>,
    pub next: Option<u16>,
}

/// The owner of every hash slot in one validated generation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HashSlotOwners {
    pub layer: HashSlotLayer,
    pub generation: u64,
    pub owners: Vec<String>,
}

/// The answer to a [`HashSlotRequest`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HashSlotAnswer {
    Window(HashSlotWindow),
    Owners(HashSlotOwners),
}

impl HashSlotAnswer {
    /// The response body of `GET /api/chunk-hash-slots`.
    #[must_use]
    pub fn to_json(&self) -> Value {
        match self {
            Self::Window(window) => json!({
                "layer": window.layer.as_str(), "generation": window.generation.to_string(),
                "hash_slot_count": CHUNK_HASH_SLOT_COUNT, "assigned": window.assigned,
                "owned_count": window.owned_count, "hash_slots": window.hash_slots, "next": window.next,
            }),
            Self::Owners(owners) => json!({
                "layer": owners.layer.as_str(), "generation": owners.generation.to_string(),
                "hash_slot_count": CHUNK_HASH_SLOT_COUNT, "owners": owners.owners,
                "source": "Group 0 validated hash slot map",
            }),
        }
    }
}

/// Take the owned hash slots after `after`, reading one extra to decide `next`.
#[must_use]
pub fn hash_slot_window(
    owned: impl Iterator<Item = u16>,
    after: Option<u16>,
    limit: usize,
) -> (Vec<u16>, Option<u16>) {
    let mut window = owned
        .filter(|hash_slot| after.map_or(true, |after| *hash_slot > after))
        .take(limit + 1)
        .collect::<Vec<_>>();
    let more = window.len() > limit;
    window.truncate(limit);
    let next = if more { window.last().copied() } else { None };
    (window, next)
}

fn unavailable(error: impl std::fmt::Display) -> ChunkQueryError {
    ChunkQueryError::Unavailable(error.to_string())
}

/// Read a hash slot window or the owners of a whole layer.
///
/// # Errors
/// [`ChunkQueryError::Unavailable`] when the map cannot be read and
/// [`ChunkQueryError::Conflict`] when the caller's generation is stale.
pub async fn hash_slots(
    ctx: &OpContext,
    request: &HashSlotRequest,
) -> Result<HashSlotAnswer, ChunkQueryError> {
    let client = ChunkHashSlotMapClient::new(ctx.kv_arc().clone());
    let stale = |generation: u64, message: &str| {
        if request.generation.is_some_and(|expected| expected != generation) {
            Err(ChunkQueryError::Conflict(message.into()))
        } else {
            Ok(())
        }
    };
    let (generation, hash_slots) = match request.selection {
        HashSlotSelection::Bitmap => {
            let (generation, owners) = match request.layer {
                HashSlotLayer::Service => {
                    let map = client.read_service().await.map_err(unavailable)?;
                    let owners = ChunkHashSlot::all()
                        .map(|slot| map.owner(slot).to_string())
                        .collect();
                    (map.head().generation, owners)
                }
                HashSlotLayer::Storage => {
                    let map = client.read_storage().await.map_err(unavailable)?;
                    let owners = ChunkHashSlot::all()
                        .map(|slot| {
                            let owner = map.owner(slot);
                            format!("{}/{}", owner.store_id, owner.group_id)
                        })
                        .collect();
                    (map.head().generation, owners)
                }
            };
            stale(generation, "Hash slot map generation changed; refresh ownership")?;
            return Ok(HashSlotAnswer::Owners(HashSlotOwners {
                layer: request.layer,
                generation,
                owners,
            }));
        }
        HashSlotSelection::Service { instance_id } => {
            let map = client.read_service().await.map_err(unavailable)?;
            let owned = map
                .bindings()
                .iter()
                .find(|binding| binding.owner == instance_id)
                .map(|binding| binding.hash_slots.clone());
            (map.head().generation, owned)
        }
        HashSlotSelection::Storage { owner } => {
            let map = client.read_storage().await.map_err(unavailable)?;
            let owned = map
                .bindings()
                .iter()
                .find(|binding| binding.owner == owner)
                .map(|binding| binding.hash_slots.clone());
            (map.head().generation, owned)
        }
    };
    stale(
        generation,
        "Hash slot map generation changed; refresh ownership from the first window",
    )?;
    let assigned = hash_slots.is_some();
    let hash_slots = hash_slots.unwrap_or_else(ChunkHashSlotBitmap::default);
    let (window, next) = hash_slot_window(
        hash_slots.hash_slots().map(ChunkHashSlot::value),
        request.after,
        request.limit,
    );
    Ok(HashSlotAnswer::Window(HashSlotWindow {
        layer: request.layer,
        generation,
        assigned,
        owned_count: hash_slots.hash_slots().count(),
        hash_slots: window,
        next,
    }))
}
