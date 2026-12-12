// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Deleting the KV server of a node deletes the node's replicas first, and
//! only while their groups tolerate the loss.

use super::web_voters::setup;
use crate::common::management::request;
use reqwest::{Client, Method};
use serde_json::{json, Value};
use std::time::{Duration, Instant};

const GROUP: &str = "/api/stores/7/groups/70";

/// Ask for the KV server of `node` to be deleted: the status and the reply.
async fn delete_kv_server(http: &Client, base: &str, node: u64) -> (u16, String) {
    let response = http
        .delete(format!("{base}/api/nodes/{node}/server"))
        .send()
        .await
        .unwrap();
    (response.status().as_u16(), response.text().await.unwrap())
}

/// Poll group 70 until `done` accepts its view.
async fn group_until(http: &Client, base: &str, what: &str, done: impl Fn(&Value) -> bool) -> Value {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let group = request(http, base, Method::GET, GROUP, Value::Null, 200).await;
        if done(&group) {
            return group;
        }
        assert!(Instant::now() < deadline, "{what}: {group}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// The nodes of the group's members when every one of them is running and one leads.
fn settled_on(group: &Value) -> Option<Vec<u64>> {
    let replicas = group["replicas"].as_array()?;
    let settled = replicas.iter().all(|replica| replica["state"] == "running")
        && replicas.iter().any(|replica| replica["role"] == "leader");
    settled.then(|| {
        let mut nodes: Vec<u64> = replicas
            .iter()
            .map(|replica| replica["node_id"].as_u64().unwrap())
            .collect();
        nodes.sort_unstable();
        nodes
    })
}

/// Whether the KV server of `node` runs, by fresh process evidence: `None`
/// while the processes of the node are not observed, and no server listed
/// counts as not running.
fn kv_runs(servers: &Value, node: u64) -> Option<bool> {
    let Some(server) = servers
        .as_array()
        .unwrap()
        .iter()
        .find(|server| server["service_type"] == "paxos-kv" && server["node_id"] == node)
    else {
        return Some(false);
    };
    (server["process_observed"] == true).then(|| server["pid"].is_number())
}

#[tokio::test]
#[ignore = "requires three owned release nodes that hold Group 0 and a console node"]
async fn deleting_a_kv_server_deletes_its_replicas_within_what_their_groups_tolerate() {
    let (http, base, _) = setup(3);
    // Node 4 runs the console and a KV server that holds no replica of Group 0.
    let store = json!({"store_id":7,"nodes":[1,2,4]});
    request(&http, &base, Method::POST, "/api/stores", store, 201).await;
    let group = json!({"group_id":70,"replica_id":1,"nodes":[1,4]});
    request(&http, &base, Method::POST, "/api/stores/7/groups", group, 201).await;
    group_until(&http, &base, "two members run", |group| {
        settled_on(group) == Some(vec![1, 4])
    })
    .await;

    // Two members tolerate none out: the replica stays and so does the server.
    let preview = "/api/nodes/4/server/removal-preview";
    let refused = http.get(format!("{base}{preview}")).send().await.unwrap();
    assert_eq!(refused.status(), 409);
    assert!(refused.text().await.unwrap().contains("0 tolerated"));
    let (status, reply) = delete_kv_server(&http, &base, 4).await;
    assert_eq!(status, 409, "{reply}");
    assert!(
        reply.contains("group 70 of store 7 (1 of 2 members out, 0 tolerated)"),
        "{reply}"
    );
    let unchanged = request(&http, &base, Method::GET, GROUP, Value::Null, 200).await;
    assert_eq!(settled_on(&unchanged), Some(vec![1, 4]), "{unchanged}");

    let added = json!({"node_id":2});
    request(
        &http,
        &base,
        Method::POST,
        &format!("{GROUP}/replicas"),
        added,
        202,
    )
    .await;
    group_until(&http, &base, "three members run", |group| {
        group["change"]["state"] == "succeeded" && settled_on(group) == Some(vec![1, 2, 4])
    })
    .await;

    // Group 0 changes its own members by hand: a node that holds one keeps its server.
    let (status, reply) = delete_kv_server(&http, &base, 1).await;
    assert_eq!(status, 409, "{reply}");
    assert!(reply.contains("holds a replica of Group 0"), "{reply}");
    let unchanged = request(&http, &base, Method::GET, GROUP, Value::Null, 200).await;
    assert_eq!(settled_on(&unchanged), Some(vec![1, 2, 4]), "{unchanged}");

    // Three running members tolerate one out: node 4's replica is deleted, then its server.
    let rows = request(&http, &base, Method::GET, preview, Value::Null, 200).await;
    let target = rows
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["store_id"] == 7 && row["group_id"] == 70)
        .unwrap();
    assert_eq!(target["remaining_members"], 2);
    let unchanged = request(&http, &base, Method::GET, GROUP, Value::Null, 200).await;
    assert_eq!(settled_on(&unchanged), Some(vec![1, 2, 4]));
    assert!(unchanged["replicas"]
        .as_array()
        .unwrap()
        .iter()
        .any(|row| row["node_id"] == 4 && row["replica_id"] == target["replica_id"]));
    let (status, reply) = delete_kv_server(&http, &base, 4).await;
    assert_eq!(status, 204, "{reply}");
    group_until(&http, &base, "two members remain", |group| {
        settled_on(group) == Some(vec![1, 2])
    })
    .await;
    // Fresh process evidence shows node 4 without its KV server and the
    // other nodes with theirs. A pid is listed only while the processes of
    // its node are observed, so a sample without that evidence says nothing.
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let servers = request(&http, &base, Method::GET, "/api/servers", Value::Null, 200).await;
        let runs: Vec<_> = (1..=4).map(|node| kv_runs(&servers, node)).collect();
        if runs[3] == Some(false) && runs[..3].iter().all(Option::is_some) {
            assert_eq!(
                runs[..3],
                [Some(true); 3],
                "the other nodes keep their KV servers: {servers}"
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "node 4 still runs its KV server, or the processes are not observed: {servers}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}
