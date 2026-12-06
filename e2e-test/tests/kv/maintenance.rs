// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crate::common::management::{addresses, client, origin, request, wait_for_leader};
use crowdb_paxos_kv_client::{ClientConfig, GetOutcome, PaxosKvClient, ReadMode};
use reqwest::Method;
use serde_json::{json, Value};

#[tokio::test]
#[ignore = "requires the release-container fixture"]
async fn synchronous_step_down_fence() {
    let base = origin(&addresses(1)[0]);
    let client = client();
    let topology = wait_for_leader(&client, &base).await;
    assert_eq!(topology["stores"][0]["groups"][0]["leader_id"], 1);
    let path = "/stores/0/groups/1/step-down?sync=true";
    let accepted = request(&client, &base, Method::POST, path, json!({"reason": "test"}), 200).await;
    assert_eq!(accepted["accepted"], true);
    assert_eq!(accepted["current_leader_id"], 1);
    let topology = request(&client, &base, Method::GET, "/topology", Value::Null, 200).await;
    assert_eq!(
        topology["stores"][0]["groups"][0]["local_replica"]["role"],
        "follower"
    );
    let rejected = request(&client, &base, Method::POST, path, json!({}), 200).await;
    assert_eq!(rejected["accepted"], false, "a follower must reject step-down");
}

async fn maintenance_errors(client: &reqwest::Client, base: &str) {
    for path in [
        "/stores/0/groups/99/step-down?sync=true",
        "/stores/0/groups/99/flush",
        "/stores/0/groups/99/wipe-user-data",
        "/stores/99/groups/1/wipe-user-data",
    ] {
        request(client, base, Method::POST, path, json!({}), 404).await;
    }
    let api = request(client, base, Method::GET, "/openapi.json", Value::Null, 200).await;
    assert!(api["paths"]["/stores/{sid}/groups/{gid}/wipe-user-data"].is_object());
}

#[tokio::test]
#[ignore = "requires the release-container fixture"]
async fn flush_and_wipe_preserve_group_and_resume_writes() {
    let base = origin(&addresses(1)[0]);
    let client = client();
    maintenance_errors(&client, &base).await;
    wait_for_leader(&client, &base).await;
    let kv = PaxosKvClient::new(ClientConfig::new(vec![base.clone()]));
    kv.put(0, 1, b"wipe-test-key", b"wipe-test-value", None)
        .await
        .unwrap();
    assert!(
        matches!(kv.get(0, 1, b"wipe-test-key", ReadMode::Linearizable, None).await.unwrap(),
        GetOutcome::Found { value, .. } if value.as_ref() == b"wipe-test-value")
    );
    let flushed = request(
        &client,
        &base,
        Method::POST,
        "/stores/0/groups/1/flush",
        Value::Null,
        200,
    )
    .await;
    assert_eq!(flushed["store_id"], 0);
    assert_eq!(flushed["group_id"], 1);
    assert_eq!(flushed["accepted"], true);
    let wiped = request(
        &client,
        &base,
        Method::POST,
        "/stores/0/groups/1/wipe-user-data",
        json!({}),
        200,
    )
    .await;
    assert_eq!(wiped["accepted"], true);
    let restored = wait_for_leader(&client, &base).await;
    assert_eq!(restored["stores"][0]["store_id"], 0);
    assert_eq!(restored["stores"][0]["groups"][0]["group_id"], 1);
    let kv = PaxosKvClient::new(ClientConfig::new(vec![base]));
    assert!(matches!(
        kv.get(0, 1, b"wipe-test-key", ReadMode::Linearizable, None)
            .await
            .unwrap(),
        GetOutcome::NotFound
    ));
    kv.put(0, 1, b"wipe-post-key", b"wipe-post-value", None)
        .await
        .unwrap();
    assert!(
        matches!(kv.get(0, 1, b"wipe-post-key", ReadMode::Linearizable, None).await.unwrap(),
        GetOutcome::Found { value, .. } if value.as_ref() == b"wipe-post-value")
    );
}

/// Each retained Local root holds the acceptor trim boundary at or below its
/// durable coverage. After the last PUT, only the replica's periodic
/// maintenance can retire those roots and release the boundary.
#[tokio::test]
#[ignore = "requires the release Local KV container with short root retention"]
async fn idle_local_tree_retires_old_roots_without_advancing_coverage() {
    use std::time::Duration;
    let base = origin(&addresses(1)[0]);
    let http = client();
    wait_for_leader(&http, &base).await;
    let kv = PaxosKvClient::new(ClientConfig::new(vec![base.clone()]));
    let mut slots = Vec::new();
    for version in [1, 2, 3] {
        kv.put(0, 1, b"retained", &[version], None).await.unwrap();
        let flushed = request(
            &http,
            &base,
            Method::POST,
            "/stores/0/groups/1/flush",
            json!({"persistent":true}),
            200,
        )
        .await;
        slots.push(flushed["durable_slot"].as_u64().unwrap());
    }
    assert!(
        slots[0] > 0 && slots.windows(2).all(|pair| pair[0] < pair[1]),
        "{slots:?}"
    );
    let topology = request(&http, &base, Method::GET, "/topology", Value::Null, 200).await;
    let group = &topology["stores"][0]["groups"][0];
    assert!(
        group["local_replica"]["acceptor"]["trim_before_slot"]
            .as_u64()
            .unwrap()
            <= slots[0]
    );
    tokio::time::timeout(Duration::from_secs(25), async {
        loop {
            let topology = request(&http, &base, Method::GET, "/topology", Value::Null, 200).await;
            let group = &topology["stores"][0]["groups"][0];
            assert_eq!(group["read_state"]["contiguous_applied"], slots[2]);
            assert_eq!(group["durable_slot"], slots[2]);
            if group["local_replica"]["acceptor"]["trim_before_slot"] == slots[2] {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("idle maintenance releases history through the last root");
    assert!(
        matches!(kv.get(0, 1, b"retained", ReadMode::Linearizable, None).await.unwrap(),
                     GetOutcome::Found {value, ..} if value.as_ref() == [3])
    );
}
