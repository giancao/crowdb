// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crowdb_paxos_kv_client::{ChunkHashSlotMapClient, ClientConfig, PaxosKvClient, ServiceRegistryClient};
use crowdb_protocol::chunk_hash_slot::{ChunkHashSlotBootstrap, ChunkStorageGroup};
use reqwest::StatusCode;
use serde_json::{json, Value};
use std::sync::Arc;

async fn get(origin: &str, query: &str) -> (StatusCode, Value) {
    let response = reqwest::Client::new()
        .get(format!("{origin}/api/chunk-hash-slots?{query}"))
        .send()
        .await
        .unwrap();
    let status = response.status();
    (status, response.json().await.unwrap())
}

#[tokio::test]
#[ignore = "requires three owned release nodes that hold Group 0 and a console node"]
async fn owner_windows_keep_disjoint_hash_slots_generations_and_exact_ids() {
    let (cluster, state) = super::fixture::node_web_kv().await;
    let kv = Arc::new(PaxosKvClient::new(ClientConfig::new(
        cluster.mgmt_endpoints.clone(),
    )));
    kv.seed_leader(0, 0, cluster.group0_leader_endpoint.clone());
    let bootstrap = ChunkHashSlotBootstrap {
        service_instances: vec![1, u64::MAX],
        storage_groups: vec![
            ChunkStorageGroup {
                store_id: u64::MAX,
                group_id: 1,
            },
            ChunkStorageGroup {
                store_id: 0,
                group_id: 2,
            },
        ],
    };
    let maps = ChunkHashSlotMapClient::new(kv);
    maps.initialize_service(&bootstrap.service_map().unwrap())
        .await
        .unwrap();
    maps.initialize_storage(&bootstrap.storage_map().unwrap())
        .await
        .unwrap();
    let query = format!("layer=service&instance_id={}", u64::MAX);
    let (status, first) = get(&state, &query).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first["owned_count"], 512);
    assert_eq!(first["hash_slots"].as_array().unwrap().len(), 32);
    assert_eq!(first["generation"], "1");
    let last = first["hash_slots"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()
        .as_u64()
        .unwrap();
    assert_eq!(first["next"], last);
    let (status, next) = get(&state, &format!("{query}&after={last}&generation=1")).await;
    assert_eq!(status, StatusCode::OK);
    assert!(next["hash_slots"]
        .as_array()
        .unwrap()
        .iter()
        .all(|hash_slot| hash_slot.as_u64().unwrap() > last));
    assert_eq!(
        get(&state, &format!("{query}&generation=2")).await.0,
        StatusCode::CONFLICT
    );
    assert_eq!(
        get(&state, &format!("{query}&limit=101")).await.0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        get(&state, &format!("{query}&after=1024")).await.0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        get(&state, "layer=storage&store_id=0&group_id=0").await.0,
        StatusCode::BAD_REQUEST
    );
    let (status, storage) = get(&state, &format!("layer=storage&store_id={}&group_id=1", u64::MAX)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(storage["owned_count"], 512);
    assert_bitmaps(&state, &bootstrap).await;
    let (_, missing) = get(&state, "layer=service&instance_id=7").await;
    assert_eq!(missing["assigned"], false);
    assert_eq!(missing["owned_count"], 0);
    assert!(missing["next"].is_null());
}

#[tokio::test]
#[ignore = "requires three owned release nodes that hold Group 0 and a console node"]
async fn chunk_list_reports_hash_slot_owners_without_a_live_registration() {
    async fn chunks(origin: &str) -> Value {
        let response = reqwest::Client::new()
            .get(format!("{origin}/api/chunks"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        response.json().await.unwrap()
    }
    let unregistered = "owns hash slots but has no live registration";
    let (cluster, state) = super::fixture::node_web_kv().await;
    let kv = Arc::new(PaxosKvClient::new(ClientConfig::new(
        cluster.mgmt_endpoints.clone(),
    )));
    kv.seed_leader(0, 0, cluster.group0_leader_endpoint.clone());

    // Before the serving map is published no instance owns a hash slot.
    let empty = chunks(&state).await;
    assert_eq!(empty["owners"], 0);
    assert_eq!(empty["failures"], json!([]));

    let bootstrap = ChunkHashSlotBootstrap {
        service_instances: vec![1, 2],
        storage_groups: Vec::new(),
    };
    ChunkHashSlotMapClient::new(Arc::clone(&kv))
        .initialize_service(&bootstrap.service_map().unwrap())
        .await
        .unwrap();
    let partial = chunks(&state).await;
    assert_eq!(partial["owners"], 0);
    let failures = partial["failures"].as_array().unwrap();
    assert_eq!(failures.len(), 2, "{partial}");
    for owner in ["1", "2"] {
        assert!(failures.contains(&json!({"owner": owner, "error": unregistered})));
    }
    assert!(partial["next"].is_null());

    // A registered owner is asked for its chunks; only the other one is reported as unregistered.
    ServiceRegistryClient::from_shared(kv)
        .register_chunkdb(2, "http://127.0.0.1:1")
        .await
        .unwrap();
    let asked = chunks(&state).await;
    assert_eq!(asked["owners"], 1);
    let failures = asked["failures"].as_array().unwrap();
    assert_eq!(failures.len(), 2, "{asked}");
    assert!(failures.contains(&json!({"owner": "1", "error": unregistered})));
    assert!(failures
        .iter()
        .any(|failure| failure["owner"] == "2" && failure["error"] != unregistered));
}

async fn assert_bitmaps(state: &str, bootstrap: &ChunkHashSlotBootstrap) {
    for (layer, expected) in [
        (
            "service",
            bootstrap
                .service_map()
                .unwrap()
                .bindings()
                .iter()
                .map(|binding| (binding.owner.to_string(), binding.hash_slots.clone()))
                .collect::<Vec<_>>(),
        ),
        (
            "storage",
            bootstrap
                .storage_map()
                .unwrap()
                .bindings()
                .iter()
                .map(|binding| {
                    (
                        format!("{}/{}", binding.owner.store_id, binding.owner.group_id),
                        binding.hash_slots.clone(),
                    )
                })
                .collect(),
        ),
    ] {
        let (status, bitmap) = get(state, &format!("layer={layer}&view=bitmap")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(bitmap["generation"], "1");
        assert_eq!(bitmap["owners"].as_array().unwrap().len(), 1024);
        for (owner, hash_slots) in expected {
            for hash_slot in hash_slots.hash_slots() {
                assert_eq!(bitmap["owners"][hash_slot.value() as usize], owner);
            }
        }
        assert_eq!(
            get(state, &format!("layer={layer}&view=bitmap&generation=2"))
                .await
                .0,
            StatusCode::CONFLICT
        );
    }
}
