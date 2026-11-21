// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! A node admitted after Group 0 was formed, seen from a console that did not admit it.

use super::web_node::get;
use crowdb_protocol::port::ports::WEB_BASE;
use reqwest::Client;
use serde_json::json;
use std::time::{Duration, Instant};

#[tokio::test]
#[ignore = "requires one owned release node that holds Group 0 and one admitted after it"]
async fn a_node_admitted_after_bootstrap_is_reached_at_its_own_kv_ports() {
    let addresses = crate::common::management::addresses(2);
    // Node 1 admitted node 2. The Web of node 2 learns of node 2 from Group 0.
    let base = format!("http://{}:{WEB_BASE}", addresses[1]);
    let http = Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();

    let servers = get(&http, &base, "/api/servers").await;
    let kv = servers
        .as_array()
        .unwrap()
        .iter()
        .find(|server| server["node_id"] == 2 && server["service_type"] == "paxos-kv")
        .unwrap_or_else(|| panic!("no Paxos-KV service of node 2: {servers}"));
    assert_eq!(kv["mgmt_url"], format!("http://{}:7000", addresses[1]), "{kv}");
    assert_eq!(kv["rpc_url"], format!("{}:7001", addresses[1]), "{kv}");

    let created = http
        .post(format!("{base}/api/stores"))
        .json(&json!({"store_id":7,"nodes":[2]}))
        .send()
        .await
        .unwrap();
    let status = created.status().as_u16();
    assert_eq!(status, 201, "{}", created.text().await.unwrap());
    let listed = Instant::now() + Duration::from_secs(10);
    loop {
        let stores = get(&http, &base, "/api/nodes/2/stores").await;
        if stores
            .as_array()
            .unwrap()
            .iter()
            .any(|store| store["store_id"] == 7)
        {
            break;
        }
        assert!(Instant::now() < listed, "node 2 does not list store 7: {stores}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let node = get(&http, &base, "/api/nodes/2").await;
    assert_eq!(node["kv_server"]["health"], "up", "{node}");
}
