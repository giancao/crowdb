// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crowdb_paxos_kv_client::{ClientConfig, CrowdbSysmdClient, PaxosKvClient};
use crowdb_protocol::port::ports::{ACCESS_SERVER_ICEBERG_HTTP_BASE, PAXOS_KV_SERVER_MGMT_BASE};
use std::path::PathBuf;

fn root() -> PathBuf {
    PathBuf::from(std::env::var("CROWDB_E2E_ARTIFACTS").unwrap())
}

fn seed() -> String {
    format!(
        "http://{}:{PAXOS_KV_SERVER_MGMT_BASE}",
        crate::common::management::addresses(1)[0]
    )
}

#[tokio::test]
#[ignore = "requires the complete release storage container"]
async fn chunk_services_keep_logical_topology_and_acknowledged_data() {
    verify_logical_topology().await;
    super::witness_with_write(true, std::env::var("CROWDB_E2E_PHASE").as_deref() == Ok("write")).await;
}

async fn verify_logical_topology() {
    let sysmd = CrowdbSysmdClient::new(PaxosKvClient::new(ClientConfig::new(vec![seed()])));
    assert_eq!(sysmd.list_stores().await.unwrap().len(), 1);
    let initial = sysmd.list_groups_in_store(0).await.unwrap();
    assert_eq!(initial.len(), 2);
    assert_eq!(sysmd.list_replicas_in_group(0, 0).await.unwrap().len(), 1);
    assert_eq!(sysmd.list_replicas_in_group(0, 1).await.unwrap().len(), 1);
    sysmd.add_group(0, 99).await.unwrap();
    assert_eq!(sysmd.list_groups_in_store(0).await.unwrap().len(), 3);
    sysmd.remove_group(0, 99).await.unwrap();
    assert_eq!(sysmd.list_groups_in_store(0).await.unwrap(), initial);
}

#[tokio::test]
#[ignore = "requires the complete release Iceberg container"]
async fn real_iceberg_catalog_and_listener_survive_restart() {
    let credentials = std::fs::read_to_string(root().join("client.env")).unwrap();
    let token = credentials
        .lines()
        .find_map(|line| line.strip_prefix("ICEBERG_TOKEN="))
        .unwrap();
    let origin = format!(
        "http://{}:{ACCESS_SERVER_ICEBERG_HTTP_BASE}",
        crate::common::management::addresses(1)[0]
    );
    let client = reqwest::Client::new();
    let config = client
        .get(format!("{origin}/v1/config"))
        .bearer_auth(token)
        .send()
        .await
        .unwrap();
    assert_eq!(config.status(), 200);
    let value: serde_json::Value = config.json().await.unwrap();
    assert!(value["defaults"].is_object());
    if std::env::var("CROWDB_E2E_PHASE").as_deref() == Ok("write") {
        let response = client
            .post(format!("{origin}/v1/namespaces"))
            .bearer_auth(token)
            .json(&serde_json::json!({"namespace":["deployment-restart"]}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
    }
    let response = client
        .get(format!("{origin}/v1/namespaces/deployment-restart"))
        .bearer_auth(token)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let namespace: serde_json::Value = response.json().await.unwrap();
    assert_eq!(namespace["namespace"], serde_json::json!(["deployment-restart"]));
    super::witness_with_write(true, std::env::var("CROWDB_E2E_PHASE").as_deref() == Ok("write")).await;
}
