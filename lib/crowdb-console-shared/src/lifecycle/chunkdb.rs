// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::ChunkdbDeployRequest;
use crate::config::NodeEntry;

/// Render the node-specific `ChunkDB` configuration after deployment input validation.
#[must_use]
pub fn chunkdb_config(req: &ChunkdbDeployRequest, node: &NodeEntry) -> String {
    let seeds = req
        .kv_server_mgmt_seeds
        .iter()
        .map(|seed| format!("{seed:?}"))
        .collect::<Vec<_>>()
        .join(", ");
    let (deployment_mode, placement_mode, deployment_budget) = if req.local_deployment {
        ("local", "unsafe_colocated", "max_node_failures = 0\n")
    } else {
        ("production", "protected", "")
    };
    let mut configuration = format!(
        "[deployment]\nmode = \"{}\"\n{}\n[server]\nhttp_listen_addr = \"{}:{}\"\nrpc_listen_addr = \"{}:{}\"\ninstance_id = \"{}\"\nkv_server_mgmt_seeds = [{}]\n\
         \n[placement]\nmode = \"{}\"\nallow_unsafe_ec = false\nallow_degraded_failure_domains = {}\n",
        deployment_mode,
        deployment_budget,
        node.host,
        req.http_port,
        node.host,
        req.rpc_port,
        req.instance_id,
        seeds,
        placement_mode,
        req.local_deployment,
    );
    if req.local_deployment {
        configuration.push_str("\n[conversion]\nenabled = false\n");
    }
    configuration
}
