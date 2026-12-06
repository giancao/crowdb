// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crowdb_protocol::port::ports::WEB_BASE;
use reqwest::Client;
use serde_json::Value;
use std::time::{Duration, Instant};

pub(super) async fn get(http: &Client, base: &str, path: &str) -> Value {
    let response = http.get(format!("{base}{path}")).send().await.unwrap();
    let status = response.status();
    let text = response.text().await.unwrap();
    assert!(status.is_success(), "{path}: {status}: {text}");
    serde_json::from_str(&text).unwrap()
}

/// The Web of the fixture's node, which the fixture admitted as node 1 and
/// formed Group 0 on.
pub(super) async fn bootstrap() -> (Client, String) {
    let addresses = crate::common::management::addresses(1);
    let base = format!("http://{}:{WEB_BASE}", addresses[0]);
    let http = Client::builder().timeout(Duration::from_secs(5)).build().unwrap();
    assert_eq!(get(&http, &base, "/api/mode").await["mode"], "node");
    // Observe readiness before executing each flow once.
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let group = get(&http, &base, "/api/stores/0/groups/0").await;
        if group["replicas"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["role"] == "leader")
        {
            break;
        }
        assert!(Instant::now() < deadline, "system group has no leader: {group}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    (http, base)
}
