// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Bounded owner-specific windows over validated fixed hash slot maps.

use axum::extract::{Query, State};
use crowdb_paxos_kv_client::ChunkHashSlotMapClient;
use crowdb_protocol::chunk_hash_slot::{ChunkHashSlotBitmap, ChunkStorageGroup, CHUNK_HASH_SLOT_COUNT};
use serde::Deserialize;
use serde_json::json;

use super::Response;
use crate::{
    error::{err_400, err_409, err_502},
    state::AppState,
};

#[derive(Deserialize)]
pub(crate) struct HashSlotQuery {
    layer: String,
    instance_id: Option<u64>,
    store_id: Option<u64>,
    group_id: Option<u64>,
    after: Option<u16>,
    generation: Option<u64>,
    limit: Option<usize>,
    view: Option<String>,
}

pub(crate) async fn list(State(state): State<AppState>, Query(query): Query<HashSlotQuery>) -> Response {
    let limit = query.limit.unwrap_or(32);
    if !(1..=100).contains(&limit) || query.after.is_some_and(|after| after >= CHUNK_HASH_SLOT_COUNT) {
        return Err(err_400(
            "Hash slot limit must be 1–100 and after must be within 0–1023",
        ));
    }
    if !matches!(query.layer.as_str(), "service" | "storage") {
        return Err(err_400("Hash slot layer must be service or storage"));
    }
    state
        .op_context()
        .await
        .map_err(|error| err_502(error.to_string()))?;
    let client = ChunkHashSlotMapClient::new(state.kv_client().await);
    if let Some(view) = &query.view {
        if view != "bitmap" {
            return Err(err_400("Unknown hash slot view"));
        }
        return bitmap(&client, &query).await;
    }
    let (generation, hash_slots) = if query.layer == "service" {
        let owner = query
            .instance_id
            .filter(|id| *id != 0)
            .ok_or_else(|| err_400("instance_id is required"))?;
        let map = client
            .read_service()
            .await
            .map_err(|error| err_502(error.to_string()))?;
        (
            map.head().generation,
            map.bindings()
                .iter()
                .find(|binding| binding.owner == owner)
                .map(|binding| binding.hash_slots.clone()),
        )
    } else {
        let owner = ChunkStorageGroup {
            store_id: query.store_id.ok_or_else(|| err_400("store_id is required"))?,
            group_id: query
                .group_id
                .filter(|id| *id != 0)
                .ok_or_else(|| err_400("An ordinary group_id is required"))?,
        };
        let map = client
            .read_storage()
            .await
            .map_err(|error| err_502(error.to_string()))?;
        (
            map.head().generation,
            map.bindings()
                .iter()
                .find(|binding| binding.owner == owner)
                .map(|binding| binding.hash_slots.clone()),
        )
    };
    if query.generation.is_some_and(|expected| expected != generation) {
        return Err(err_409(
            "Hash slot map generation changed; refresh ownership from the first window",
        ));
    }
    let assigned = hash_slots.is_some();
    let hash_slots = hash_slots.unwrap_or_else(ChunkHashSlotBitmap::default);
    let count = hash_slots.hash_slots().count();
    let mut window = hash_slots
        .hash_slots()
        .map(crowdb_protocol::chunk_hash_slot::ChunkHashSlot::value)
        .filter(|hash_slot| query.after.map_or(true, |after| *hash_slot > after))
        .take(limit + 1)
        .collect::<Vec<_>>();
    let more = window.len() > limit;
    window.truncate(limit);
    Ok(axum::Json(json!({
        "layer": query.layer, "generation": generation.to_string(), "hash_slot_count": CHUNK_HASH_SLOT_COUNT,
        "assigned": assigned, "owned_count": count, "hash_slots": window,
        "next": if more { window.last().copied() } else { None },
    })))
}

/// One validated generation per layer; exactly 1024 entries, with lossless IDs.
async fn bitmap(client: &ChunkHashSlotMapClient, query: &HashSlotQuery) -> Response {
    use crowdb_protocol::chunk_hash_slot::ChunkHashSlot;
    let (generation, owners) = if query.layer == "service" {
        let map = client.read_service().await.map_err(|e| err_502(e.to_string()))?;
        (
            map.head().generation,
            ChunkHashSlot::all()
                .map(|hash_slot| map.owner(hash_slot).to_string())
                .collect::<Vec<_>>(),
        )
    } else {
        let map = client.read_storage().await.map_err(|e| err_502(e.to_string()))?;
        (
            map.head().generation,
            ChunkHashSlot::all()
                .map(|hash_slot| {
                    let owner = map.owner(hash_slot);
                    format!("{}/{}", owner.store_id, owner.group_id)
                })
                .collect::<Vec<_>>(),
        )
    };
    if query.generation.is_some_and(|expected| expected != generation) {
        return Err(err_409("Hash slot map generation changed; refresh ownership"));
    }
    Ok(axum::Json(json!({
        "layer": query.layer, "generation": generation.to_string(),
        "hash_slot_count": CHUNK_HASH_SLOT_COUNT, "owners": owners,
        "source": "Group 0 validated hash slot map",
    })))
}
