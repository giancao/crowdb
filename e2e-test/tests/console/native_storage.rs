// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Normal three-node storage prerequisites shared by public Console clients.

use super::native_context::TestNativeContext;
use crowdb_paxos_kv_client::ServiceRegistryClient;
use crowdb_protocol::port::ports::DISKDB_HTTP_BASE;
use reqwest::Method;
use serde_json::{json, Value};
use std::time::Duration;

mod health_badges;
mod media;
pub(super) use health_badges::prepare_health_badges;

/// The whole stack on three nodes with the Chunk-KV count balance finished:
/// no split or move is left that could change the catalog under a client or
/// keep an owner from being ready while a case restarts a service.
pub(super) async fn start(context: &TestNativeContext) {
    start_unsettled(context).await;
    super::native_balance::settle_existing(context).await;
}

/// The whole stack while the count balance still splits and moves, for the
/// case that watches it.
pub(super) async fn start_unsettled(context: &TestNativeContext) {
    start_through(context, "access-server").await;
}

pub(super) async fn start_prerequisites(context: &TestNativeContext) {
    start_through(context, "chunkdb").await;
}

pub(super) async fn start_chunk_kv(context: &TestNativeContext) {
    start_through(context, "chunk-kv").await;
}

async fn start_through(context: &TestNativeContext, last: &str) {
    start_diskdb(context, [128 * 1024; 3]).await;
    for (kind, http, rpc) in [
        ("diskio", None, Some(7200)),
        ("chunkdb", Some(7300), Some(7301)),
        ("chunk-kv", Some(7400), Some(7401)),
        ("access-server", Some(9000), None),
    ] {
        if kind == "chunkdb" {
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    if context
                        .api(Method::GET, "/api/chunk-storage-readiness", Value::Null, 200)
                        .await["ready"]
                        == true
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            })
            .await
            .expect("live DiskIO ownership before ChunkDB");
        }
        for node in 1..=3 {
            deploy(context, node, kind, http, rpc).await;
            match kind {
                "chunkdb" => ready(context, node, 7300, "/ready").await,
                "chunk-kv" => ready(context, node, 7400, "/ready").await,
                "access-server" => ready(context, node, 9002, "/_crowdb/health/ready").await,
                _ => {}
            }
        }
        if kind == last {
            break;
        }
    }
}

pub(super) async fn start_diskdb(context: &TestNativeContext, units: [u64; 3]) {
    groups(context).await;
    // Initial ownership claims and disk admission share the Rack CAS guard.
    wait_diskdb(context).await;
    disks(context, units).await;
    wait_diskdb(context).await;
}

async fn groups(context: &TestNativeContext) {
    verify_manual_metadata(context).await;
    context
        .api(
            Method::POST,
            "/api/stores",
            json!({"store_id":1,"nodes":[1,2,3]}),
            201,
        )
        .await;
    for (store, group, replica) in [(1, 1, 10), (0, 2, 20)] {
        context
            .api(
                Method::POST,
                &format!("/api/stores/{store}/groups"),
                json!({"group_id":group,"replica_id":replica,"nodes":[1,2,3]}),
                201,
            )
            .await;
    }
    disk_group(context, 1).await;
    // The placement monitor gives a group to the live DiskDB that has the
    // fewest, lowest instance first, and afterwards moves groups until the
    // counts are even. Each DiskDB is registered before the next one starts
    // and before the groups of nodes 2 and 3 exist, so every DiskDB gets the
    // group of its own node and no group is moved later.
    for node in 1..=3 {
        context
            .api(
                Method::POST,
                &format!("/api/nodes/{node}/diskdb/deploy"),
                json!({"rpc_port":7100}),
                201,
            )
            .await;
        wait_diskdb_registered(context, node).await;
    }
    for node in 2..=3 {
        disk_group(context, node).await;
    }
}

async fn wait_diskdb_registered(context: &TestNativeContext, node: usize) {
    let registry = ServiceRegistryClient::from_shared(context.kv.clone());
    let endpoint = format!("{}:7100", context.addresses[node - 1]);
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let instances = registry.read_all_diskdb_instances().await.unwrap();
            if instances.iter().any(|(_, value)| value.rpc_endpoint == endpoint) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|error| panic!("DiskDB at {endpoint} is registered: {error}"));
}

async fn verify_manual_metadata(context: &TestNativeContext) {
    context
        .api(Method::GET, "/api/stores/0/groups/1", Value::Null, 404)
        .await;
    assert!(matches!(
        context
            .kv
            .get(
                0,
                0,
                crowdb_console_shared::deployment::preparation::DEFAULT_PREPARATION_KEY,
                crowdb_paxos_kv_client::ReadMode::Linearizable,
                None
            )
            .await
            .unwrap(),
        crowdb_paxos_kv_client::GetOutcome::NotFound,
    ));
}

async fn disk_group(context: &TestNativeContext, node: u64) {
    context
        .api(
            Method::POST,
            &format!("/api/nodes/{node}/disk-groups"),
            json!({"id":node,"store_id":u64::from(node == 1),
                "group_id":if node == 1 { 1 } else { 2 },"name":"storage"}),
            201,
        )
        .await;
}

pub(super) async fn disks(context: &TestNativeContext, units: [u64; 3]) {
    let profile = crate::common::control::request(json!({"action":"native-storage-profile"})).await;
    media::admit(context, units, &profile).await;
}

async fn wait_diskdb(context: &TestNativeContext) {
    for node in 1..=3 {
        ready(context, node, DISKDB_HTTP_BASE, "/ready").await;
    }
    let registry = ServiceRegistryClient::from_shared(context.kv.clone());
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let instances = registry.read_all_diskdb_instances().await.unwrap();
            // The cases stop and restart the DiskDB of a node to reach the
            // group of that node, so each DiskDB owns exactly its own group.
            // A group that has to move is unloaded at its new owner for a
            // moment, and a consumer deployed then is told to wait.
            let own_groups = context.addresses.iter().zip(1_u64..).all(|(address, group)| {
                instances.iter().any(|(_, value)| {
                    value.rpc_endpoint == format!("{address}:7100")
                        && value
                            .extra
                            .as_ref()
                            .and_then(|extra| extra.diskdb.as_ref())
                            .is_some_and(|extra| extra.owned_dg_ids == [group])
                })
            });
            if own_groups
                && crowdb_console_shared::deployment::services::diskdb_storage_ready(context.kv.clone())
                    .await
                    .is_ok()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("actual loaded DiskDB groups are published before consumers");
}

async fn deploy(context: &TestNativeContext, node: usize, kind: &str, http: Option<u16>, rpc: Option<u16>) {
    let mut body = context
        .api(
            Method::GET,
            &format!("/api/deployment-defaults?node_id={node}"),
            Value::Null,
            200,
        )
        .await[kind]
        .clone();
    body["kind"] = json!(kind);
    body["instance_id"] = json!(node.to_string());
    body["local_deployment"] = json!(false);
    if let Some(port) = http {
        body["http_port"] = json!(port);
    }
    if let Some(port) = rpc {
        body["rpc_port"] = json!(port);
    }
    match kind {
        "diskio" => body["disk_group_id"] = json!(node),
        "chunk-kv" => {
            body["metadata_store_id"] = json!(0);
            body["bootstrap_group_id"] = json!(2);
        }
        "access-server" => {
            body["s3_port"] = json!(9001);
            body["health_port"] = json!(9002);
        }
        _ => {}
    }
    context
        .api(
            Method::POST,
            &format!("/api/nodes/{node}/services/deploy"),
            body,
            201,
        )
        .await;
}

async fn ready(context: &TestNativeContext, node: usize, port: u16, path: &str) {
    let endpoint = format!("http://{}:{port}{path}", context.addresses[node - 1]);
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if context
                .http
                .get(&endpoint)
                .timeout(Duration::from_secs(2))
                .send()
                .await
                .is_ok_and(|response| response.status().is_success())
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|error| panic!("usable producer at {endpoint}: {error}"));
}
