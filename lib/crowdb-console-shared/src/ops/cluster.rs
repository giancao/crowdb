// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Cluster-level operations: status, topology, init.
//!
//! `init` bootstraps group 0 (store 0, group 0) on the selected nodes,
//! wires remotes, and writes the hardware + KV-cluster topology into
//! group-0 sysdata.

use crate::clients::http::ServerClient;
use crate::error::Result;
use crate::ops::OpContext;

mod bootstrap;
pub mod readiness;
#[cfg(feature = "test-util")]
pub use bootstrap::publish_topology_for_tests;
pub use bootstrap::{init, init_prepared, init_with_intent, initialize_system_replicas, InitSummary};

// Bootstrap runs before Group 0 registration exists, so its sealed intent
// supplies the initial management endpoint for each selected node.
fn server_client(ctx: &OpContext, node_id: u64) -> Result<ServerClient> {
    let url = ctx.node_mgmt_url(node_id)?;
    ServerClient::new(&url)
}

/// Get cluster status: list all stores from group-0 sysdata.
///
/// # Errors
/// Returns an error if the group-0 sysdata read fails.
pub async fn status(ctx: &OpContext) -> Result<Vec<crowdb_protocol::common::StoreValue>> {
    ctx.sysmd().list_stores().await.map_err(Into::into)
}

/// Get the topology view from a node's `/topology` endpoint.
///
/// # Errors
/// Returns [`crate::error::Error::NotFound`] if no server is deployed on the node.
pub async fn topology(ctx: &OpContext, node_id: u64) -> Result<Vec<crate::snapshot::StoreView>> {
    let url = ctx.live_node_mgmt_url(node_id).await?;
    let client = ServerClient::new(&url)?;
    client.topology().await
}

/// Poll `/topology` on every server until a leader for the target
/// store/group is elected (`leader_id` > 0), or `timeout` elapses. Returns
/// the management URL of the server whose replica leads.
pub async fn wait_for_leader(
    mgmt_urls: &[String],
    store_id: u64,
    group_id: u64,
    timeout: std::time::Duration,
) -> Option<String> {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        if std::time::Instant::now() >= deadline {
            return None;
        }
        // Poll each node's topology endpoint. Only return the mgmt URL
        // of the node whose local replica IS the leader — the caller
        // (seed_leader_after_init) needs an HTTP mgmt URL to query
        // topology and extract the leader's RPC endpoint. Returning a
        // remote's RPC endpoint here causes seed_leader_after_init to
        // fail silently (ServerClient::new + topology() on a non-HTTP
        // endpoint), leaving the KV client without a leader hint.
        for url in mgmt_urls {
            let Ok(sc) = ServerClient::new(url) else { continue };
            if let Ok(stores) = sc.topology().await {
                for store in &stores {
                    if store.store_id != store_id {
                        continue;
                    }
                    for group in &store.groups {
                        if group.group_id == group_id
                            && group.leader_id > 0
                            && group.leader_id == group.local_replica_id
                        {
                            return Some(url.clone());
                        }
                    }
                }
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}
