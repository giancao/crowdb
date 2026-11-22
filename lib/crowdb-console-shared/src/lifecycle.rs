// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The configuration a node's `ChunkDB` and `DiskIO` start with: the keys
//! the node and the deployment decide. Tunables keep the service's defaults.

use std::path::Path;

use crate::config::NodeEntry;

mod chunkdb;
pub use chunkdb::chunkdb_config;

/// What a deployment decides for one `ChunkDB` instance.
#[derive(Debug, Clone)]
pub struct ChunkdbDeployRequest {
    pub local_deployment: bool,
    pub instance_id: u64,
    pub http_port: u16,
    pub rpc_port: u16,
    pub kv_server_mgmt_seeds: Vec<String>,
}

/// What a deployment decides for one `DiskIO` instance.
#[derive(Debug, Clone)]
pub struct DiskioDeployRequest {
    pub instance_id: u64,
    pub rpc_port: u16,
    pub rack_id: u64,
    pub node_id: u64,
    pub disk_group_id: u64,
    pub kv_server_mgmt_seeds: Vec<String>,
    pub dummy_disk_type: String,
    pub o_direct: bool,
}

/// Render the node-specific `DiskIO` configuration.
#[must_use]
pub fn diskio_config(req: &DiskioDeployRequest, node: &NodeEntry, log_dir: &Path) -> String {
    let seeds = req
        .kv_server_mgmt_seeds
        .iter()
        .map(|seed| format!("{seed:?}"))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "[server]\nbind_address = {:?}\nlisten_port = {}\nnode_id = {}\ndummy_disk_type = {:?}\no_direct = {}\n\
         \n[group0]\nkv_seeds = [{}]\ninstance_id = {}\nrack_id = {}\ndisk_group_id = {}\n\n[metrics]\nlog_dir = {:?}\n",
        node.host,
        req.rpc_port,
        req.node_id,
        req.dummy_disk_type,
        req.o_direct,
        seeds,
        req.instance_id,
        req.rack_id,
        req.disk_group_id,
        log_dir.to_string_lossy(),
    )
}
