// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! `DiskDB` read routes report when Group 0 is unavailable.

use std::net::SocketAddr;
use std::time::Duration;

use crowdb_console_shared::ConsoleConfig;
use crowdb_web::{router, AppState};
use serde_json::Value;

async fn spawn_web() -> SocketAddr {
    let addr_bind = SocketAddr::from(([127, 0, 0, 1], 0));
    let listener = tokio::net::TcpListener::bind(addr_bind).await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");
    let dir = crowdb_test_harness::test_dirs::test_data_dir().join(format!(
        "crowdb-web-diskdb-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let state = AppState::with_config(ConsoleConfig::default(), Some(dir.join("console.toml")));
    tokio::spawn(async move {
        axum::serve(listener, router(state)).await.unwrap();
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    addr
}

async fn json_get(client: &reqwest::Client, url: &str) -> (reqwest::StatusCode, Value) {
    let r = client.get(url).send().await.unwrap();
    let status = r.status();
    let v = r.json::<Value>().await.unwrap_or(Value::Null);
    (status, v)
}

#[tokio::test]
async fn diskdb_instances_returns_502_without_group_zero() {
    let addr = spawn_web().await;
    let base = format!("http://{addr}");
    let client = reqwest::Client::new();

    let (s, v) = json_get(&client, &format!("{base}/api/diskdb/instances")).await;
    assert_eq!(s.as_u16(), 502, "instances: {s} {v}");
    assert!(v["error"].as_str().unwrap().contains("group-0"));
}

#[tokio::test]
async fn diskdb_usage_returns_502_without_group_zero() {
    let addr = spawn_web().await;
    let base = format!("http://{addr}");
    let client = reqwest::Client::new();

    // No dg → cluster merge path → 502 (no group-0 endpoint).
    let (s, v) = json_get(&client, &format!("{base}/api/diskdb/usage")).await;
    assert_eq!(s.as_u16(), 502, "usage cluster: {s} {v}");

    // With dg → single-instance path → 502 (no diskdb client).
    let (s, v) = json_get(&client, &format!("{base}/api/diskdb/usage?dg=1")).await;
    assert_eq!(s.as_u16(), 502, "usage dg: {s} {v}");
}
