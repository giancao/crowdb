// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crowdb_protocol::port::ports::WEB_BASE;
use reqwest::{Client, StatusCode};
use serde_json::{json, Value};
use std::time::Duration;

#[tokio::test]
#[ignore = "requires an owned release Web container and host clients"]
async fn survives_peer_fixture_retirement() {
    let http = Client::builder().timeout(Duration::from_secs(5)).build().unwrap();
    let addresses = crate::common::management::addresses(1);
    let base = format!("http://{}:{WEB_BASE}", addresses[0]);
    let token = std::env::var("CROWDB_E2E_TOKEN").unwrap();
    let phase = std::env::var("CROWDB_E2E_PHASE").unwrap();
    // The fixture's node is admitted to rack 1 and holds Group 0: the witness
    // is a second rack named by this run's token.
    if phase != "verify" {
        let response = http
            .post(format!("{base}/api/racks"))
            .json(&json!({"id":2,"name":token}))
            .send()
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            StatusCode::CREATED,
            "{}",
            response.text().await.unwrap()
        );
    }
    let racks: Value = http
        .get(format!("{base}/api/racks"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let racks = racks.as_array().unwrap();
    assert_eq!(racks.len(), 2, "{racks:?}");
    let witness = racks.iter().find(|rack| rack["id"] == 2).unwrap();
    assert_eq!(witness["name"], token);
    assert_eq!(
        http.get(format!("{base}/healthz"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .text()
            .await
            .unwrap(),
        "ok"
    );
}
