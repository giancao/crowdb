// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::ChunkdbDeployRequest;
use crate::config::NodeEntry;
use std::fmt::Write as _;

/// Render the node-specific `ChunkDB` configuration after deployment input validation.
#[must_use]
pub fn chunkdb_config(req: &ChunkdbDeployRequest, node: &NodeEntry) -> String {
    let seeds = req
        .kv_server_mgmt_seeds
        .iter()
        .map(|seed| format!("{seed:?}"))
        .collect::<Vec<_>>()
        .join(", ");
    let deployment_mode = if req.local_deployment {
        "local"
    } else if req.allow_unsafe_ec {
        "test_unsafe_placement"
    } else {
        "production"
    };
    let placement_mode = if req.local_deployment || req.allow_unsafe_ec {
        "unsafe_colocated"
    } else {
        "protected"
    };
    let deployment_budget = if req.local_deployment {
        "max_node_failures = 0\n"
    } else {
        ""
    };
    let mut configuration = format!(
        "service_ownership = \"{}\"\n\n[deployment]\nmode = \"{}\"\n{}\n[server]\nhttp_listen_addr = \"{}:{}\"\nrpc_listen_addr = \"{}:{}\"\ninstance_id = \"{}\"\nkv_server_mgmt_seeds = [{}]\nkeepalive_interval_secs = 1\n",
        if req.dynamic_ownership { "dynamic" } else { "fixed" },
        deployment_mode,
        deployment_budget,
        node.host,
        req.http_port,
        node.host,
        req.rpc_port,
        req.instance_id,
        seeds,
    );
    tunable(&mut configuration, "rpc_workers", req.rpc_workers);
    tunable(&mut configuration, "kv_pool_size", req.kv_connections);
    tunable(&mut configuration, "kv_rpc_workers", req.kv_client_rpc_workers);
    tunable(&mut configuration, "diskdb_pool_size", req.diskdb_connections);
    tunable(
        &mut configuration,
        "diskdb_rpc_workers",
        req.diskdb_client_rpc_workers,
    );
    write!(
        configuration,
        "\n[topology]\nrefresh_interval_secs = 1\n\n[placement]\nmode = \"{}\"\nallow_unsafe_ec = {}\nallow_degraded_failure_domains = {}\n",
        placement_mode,
        req.allow_unsafe_ec && !req.local_deployment,
        req.allow_unsafe_ec || req.local_deployment,
    )
    .expect("writing to a String cannot fail");
    if req.local_deployment {
        configuration.push_str("\n[conversion]\nenabled = false\n");
    }
    configuration
}

/// A service takes its tunables from its own defaults; the generated file
/// names one only when the caller sets it.
pub(super) fn tunable(configuration: &mut String, key: &str, value: Option<impl std::fmt::Display>) {
    if let Some(value) = value {
        writeln!(configuration, "{key} = {value}").expect("writing to a String cannot fail");
    }
}
