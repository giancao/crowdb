// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::web_node::{bootstrap, get};
use crowdb_paxos_kv_client::{ClientConfig, PaxosKvClient, ServiceRegistryClient};
use std::time::{Duration, Instant};

#[tokio::test]
#[ignore = "requires an owned release node whose container carries the test overrides"]
async fn the_kv_server_of_a_node_registers_with_the_timing_its_container_overrides() {
    let (http, base) = bootstrap().await;
    let servers = get(&http, &base, "/api/servers").await;
    let management = servers
        .as_array()
        .unwrap()
        .iter()
        .find(|server| server["node_id"] == 1 && server["service_type"] == "paxos-kv")
        .unwrap_or_else(|| panic!("no Paxos-KV service of node 1: {servers}"))["mgmt_url"]
        .as_str()
        .unwrap()
        .to_owned();
    let registry = ServiceRegistryClient::new(PaxosKvClient::new(ClientConfig::new(vec![management])));
    let deadline = Instant::now() + Duration::from_secs(10);
    let instances = loop {
        let instances = registry.read_all_kv_server_instances().await.unwrap_or_default();
        if !instances.is_empty() {
            break instances;
        }
        assert!(
            Instant::now() < deadline,
            "the KV server of node 1 did not register"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_eq!(instances.len(), 1, "{instances:?}");
    assert_eq!(
        instances[0].1.ttl_ms, 10_000,
        "the KV server did not start with e2e-test/overrides/kv.toml: {instances:?}"
    );
}
