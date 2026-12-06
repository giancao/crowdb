// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Cached topology must not substitute for confirmed Group-0 authority.

#[path = "common/bound_node.rs"]
mod bound_node;
#[path = "common/memory_kv.rs"]
mod memory_kv;

use crowdb_console_shared::cluster::{NodeHealth, NodeStore};
use crowdb_console_shared::monitor::NodeRecord;
use crowdb_console_shared::ConsoleConfig;
use crowdb_web::{router, AppState};
use std::collections::BTreeMap;
use std::net::SocketAddr;

#[tokio::test]
async fn store_reads_reject_cached_topology_without_group0() {
    let listener = tokio::net::TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .unwrap();
    let address = listener.local_addr().unwrap();
    let state = AppState::with_config(ConsoleConfig::default(), None);
    let mut stores = BTreeMap::new();
    stores.insert(
        7,
        NodeStore {
            node_id: 1,
            store_id: 7,
            listen_addr: None,
            groups: Vec::new(),
        },
    );
    state
        .monitor_cache
        .set_node_report(
            1,
            NodeRecord {
                health: NodeHealth::Up,
                last_seen_ms: 1,
                stores,
                last_error: None,
                recovering: false,
            },
        )
        .await;
    tokio::spawn(async move {
        axum::serve(listener, router(state)).await.unwrap();
    });

    let client = reqwest::Client::new();
    for path in [
        "/api/stores",
        "/api/stores/7",
        "/api/stores/7/groups",
        "/api/stores/7/groups/70",
        "/api/stores/7/groups/70/replicas",
    ] {
        let response = client
            .get(format!("http://{address}{path}"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 502, "{path}");
    }
}

/// The id of a new replica comes from Group 0. A request that names one is
/// refused as malformed, not given another id; without the field the same
/// request gets as far as asking the cluster, which has no such group.
#[tokio::test]
async fn adding_a_replica_refuses_a_request_that_names_its_id() {
    let listener = tokio::net::TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .unwrap();
    let address = listener.local_addr().unwrap();
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("replica-request");
    let node = bound_node::TestBoundNode::start(ConsoleConfig::default(), root.path()).await;
    let state = node.state.clone();
    tokio::spawn(async move {
        axum::serve(listener, router(state)).await.unwrap();
    });

    let client = reqwest::Client::new();
    let add = |body: serde_json::Value| {
        client
            .post(format!("http://{address}/api/stores/7/groups/70/replicas"))
            .json(&body)
            .send()
    };
    let named = add(serde_json::json!({"node_id": 2, "replica_id": 9}))
        .await
        .unwrap();
    assert_eq!(named.status(), 422);
    let plain = add(serde_json::json!({"node_id": 2})).await.unwrap();
    assert_eq!(plain.status(), 404);
}
