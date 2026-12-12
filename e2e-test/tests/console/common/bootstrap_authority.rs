// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::fixture::TestKvCluster as KvCluster;
use crate::common::management;
use crowdb_console_shared::clients::http::ServerClient;
use crowdb_console_shared::config::{ConsoleConfig, NodeEntry, RackEntry, ServerEntry};
use crowdb_console_shared::deployment::PreparedBootstrap;
use crowdb_console_shared::ops::cluster::{init_prepared, InitSummary};
use crowdb_console_shared::ops::OpContext;
use crowdb_protocol::mgmt::{SystemInitRequest, SystemPrepareRequest};
use serde_json::json;
use std::path::PathBuf;

/// The fixture starts one identified KV server with no store or Group 0.
pub fn bare() -> (KvCluster, OpContext) {
    let address = &management::addresses(1)[0];
    let cluster = KvCluster {
        mgmt_endpoints: vec![management::origin(address)],
        group0_leader_endpoint: format!("{address}:7001"),
    };
    let mut config = ConsoleConfig::default();
    config.racks.push(RackEntry {
        id: 1,
        name: String::new(),
    });
    config.nodes.push(
        serde_json::from_value::<NodeEntry>(json!({
            "id": 1, "rack_id": 1, "host": "127.0.0.1", "ssh_port": 22, "ssh_user": ""
        }))
        .unwrap(),
    );
    config.servers.push(
        serde_json::from_value::<ServerEntry>(json!({
            "id": "1", "node_id": 1, "url": cluster.mgmt_endpoints[0],
            "rpc_url": cluster.group0_leader_endpoint
        }))
        .unwrap(),
    );
    let ctx = OpContext::new(
        cluster.group0_leader_endpoint.clone(),
        cluster.mgmt_endpoints.clone(),
        config,
    );
    (cluster, ctx)
}

fn operation(ctx: &OpContext) -> PreparedBootstrap {
    let path = PathBuf::from(std::env::var("CROWDB_E2E_ARTIFACTS").unwrap()).join("bootstrap.json");
    PreparedBootstrap::open(&path, &ctx.config(), &[1]).unwrap()
}

pub async fn initialize(ctx: &OpContext) -> crowdb_console_shared::error::Result<InitSummary> {
    init_prepared(ctx, &[1], &operation(ctx).identity).await
}

/// Stop after replica creation so the test can insert partial or conflicting metadata.
pub async fn start_replica(ctx: &OpContext) {
    let identity = operation(ctx).identity;
    let url = ctx.node_mgmt_url(1).unwrap();
    let client = ServerClient::new(&url).unwrap();
    client
        .system_prepare(&SystemPrepareRequest {
            replica_id: 1,
            bootstrap: identity.clone(),
        })
        .await
        .unwrap();
    client
        .system_init(&SystemInitRequest {
            replica_id: 1,
            start_election: true,
            bootstrap: Some(identity),
        })
        .await
        .unwrap();
    management::wait_for_leader(&management::client(), &url).await;
}
