// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The Web's private `config.json` on a node that no cluster has admitted.

use crowdb_protocol::port::ports::WEB_BASE;
use reqwest::Client;
use serde_json::{json, Value};
use std::path::PathBuf;
use std::time::{Duration, Instant};

fn config() -> PathBuf {
    let root = PathBuf::from(std::env::var("CROWDB_E2E_ARTIFACTS").unwrap());
    let mounts: Value = serde_json::from_slice(&std::fs::read(root.join("mounts.json")).unwrap()).unwrap();
    PathBuf::from(mounts["host_data"][0].as_str().unwrap()).join("console/config.json")
}

fn url(path: &str) -> String {
    let addresses = crate::common::management::addresses(1);
    format!("http://{}:{WEB_BASE}{path}", addresses[0])
}

async fn request(http: &Client, path: &str, body: Option<Value>) -> Value {
    let response = if let Some(body) = body {
        http.post(url(path)).json(&body).send().await.unwrap()
    } else {
        http.get(url(path)).send().await.unwrap()
    };
    let status = response.status();
    let text = response.text().await.unwrap();
    assert!(status.is_success(), "{path}: {status}: {text}");
    serde_json::from_str(&text).unwrap()
}

#[tokio::test]
#[ignore = "requires an owned release node that no cluster has admitted"]
async fn rack_saved_before_group_zero_survives_restart() {
    let http = Client::builder().timeout(Duration::from_secs(5)).build().unwrap();
    assert_eq!(request(&http, "/api/mode", None).await["mode"], "node");
    assert_eq!(request(&http, "/api/racks", None).await, json!([]));
    assert_eq!(request(&http, "/api/stores", None).await, json!([]));
    for path in ["/", "/some/spa/route"] {
        let response = http.get(url(path)).send().await.unwrap();
        assert!(response.status().is_success());
        assert!(response.text().await.unwrap().contains("id=\"root\""));
    }
    assert_eq!(
        http.get(url("/healthz"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap(),
        "ok"
    );
    let racks = http.get(url("/api/racks")).send().await.unwrap();
    assert!(racks.status().is_success());
    assert!(racks.headers()[reqwest::header::CONTENT_TYPE]
        .to_str()
        .unwrap()
        .starts_with("application/json"));
    let traversal = http
        .get(url("/../Cargo.toml"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(!traversal.contains("[package]") && !traversal.contains("[workspace]"));

    request(&http, "/api/racks", Some(json!({"id":1,"name":"saved-rack"}))).await;
    crate::common::control::node("kill", 0).await;
    crate::common::control::node("start", 0).await;
    let answered = Instant::now() + Duration::from_secs(20);
    loop {
        if let Ok(response) = http.get(url("/healthz")).send().await {
            if response.status().is_success() {
                break;
            }
        }
        assert!(
            Instant::now() < answered,
            "the Web did not answer after its node restarted"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(request(&http, "/api/mode", None).await["mode"], "node");
    let racks = request(&http, "/api/racks", None).await;
    assert_eq!(racks.as_array().unwrap().len(), 1, "{racks}");
    assert_eq!(racks[0]["id"], 1);
    assert_eq!(racks[0]["name"], "saved-rack");
    assert!(config().is_file());
}

#[tokio::test]
#[ignore = "requires an owned release node whose Web config was malformed before its first start"]
async fn malformed_config_is_preserved_and_rejected() {
    let root = PathBuf::from(std::env::var("CROWDB_E2E_ARTIFACTS").unwrap());
    let rejection: Value =
        serde_json::from_slice(&std::fs::read(root.join("web-rejection.json")).unwrap()).unwrap();
    assert_eq!(rejection["state"]["Running"], false);
    assert_ne!(rejection["state"]["ExitCode"], 0);
    let log = rejection["log"].as_str().unwrap();
    assert!(
        log.contains("console/config.json"),
        "the rejection names the file: {log}"
    );
    assert_eq!(std::fs::read_to_string(config()).unwrap(), "broken config");
}
