// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Hardware hierarchy operations: the rack, node, disk-group and disk records of Group 0.
//!
//! Every function reads or writes Group 0 and reports what Group 0 confirmed.

use crowdb_protocol::common::{HwStatus, NodeValue, RackValue};

use crate::config::{NodeEntry, RackEntry};
use crate::error::{Error, Result};
use crate::ops::OpContext;

mod authority;
mod authority_storage;
mod relocation;
pub use relocation::relocate_node;

pub use authority_storage::{
    add_disk_group_bound_to_group0, add_disk_group_to_group0, list_disk_groups_from_group0,
    list_disks_from_group0, remove_disk_group_from_group0,
};

/// Create a rack only after Group 0 confirms the exact record.
///
/// # Errors
/// Returns a conflict for a different existing record, or the authority error.
pub async fn add_rack_to_group0(ctx: &OpContext, rack_id: u64, name: &str) -> Result<RackEntry> {
    let entry = RackEntry {
        id: rack_id,
        name: name.to_owned(),
    };
    let created = authority::create(
        ctx,
        crowdb_protocol::key::RackKey { rack_id },
        &RackValue {
            status: HwStatus::Up as i32,
            node_ids: Vec::new(),
            name: name.to_owned(),
        },
    )
    .await;
    if let Err(Error::Conflict { .. }) = &created {
        if ctx
            .sysmd()
            .get_rack(rack_id)
            .await?
            .is_some_and(|rack| rack.name == name)
        {
            return Ok(entry);
        }
    }
    created?;
    Ok(entry)
}

/// Create a node only after its rack and exact record are confirmed in Group 0.
///
/// # Errors
/// Returns a missing rack, conflicting node, or authority error.
pub async fn add_node_to_group0(ctx: &OpContext, entry: NodeEntry) -> Result<NodeEntry> {
    let value = NodeValue {
        status: HwStatus::Up as i32,
        management_host: entry.host.clone(),
        ssh_port: entry.ssh_port,
        ssh_user: entry.ssh_user.clone(),
        ssh_credential_ref: entry.ssh_credential_ref.clone(),
        ..Default::default()
    };
    authority::create_node(ctx, entry.rack_id, entry.id, &value).await?;
    Ok(entry)
}

/// Read rack names from confirmed Group 0 state.
///
/// # Errors
/// Returns an authority error; a local topology file is never consulted.
pub async fn list_racks_from_group0(ctx: &OpContext) -> Result<Vec<RackEntry>> {
    authority::ready(ctx).await?;
    let mut racks: Vec<_> = ctx
        .sysmd()
        .list_racks()
        .await?
        .into_iter()
        .map(|(id, value)| RackEntry { id, name: value.name })
        .collect();
    racks.sort_unstable_by_key(|rack| rack.id);
    Ok(racks)
}

/// Read node connection identity from confirmed Group 0 state.
///
/// # Errors
/// Returns an authority error; private SSH material is never returned.
pub async fn list_nodes_from_group0(ctx: &OpContext, rack_id: Option<u64>) -> Result<Vec<NodeEntry>> {
    authority::ready(ctx).await?;
    let mut nodes: Vec<_> = ctx
        .sysmd()
        .list_nodes()
        .await?
        .into_iter()
        .filter(|(rack, _, _)| rack_id.is_none() || rack_id == Some(*rack))
        .map(|(rack_id, id, value)| NodeEntry {
            id,
            rack_id,
            host: value.management_host,
            ssh_port: value.ssh_port,
            ssh_user: value.ssh_user,
            ssh_key: None,
            ssh_password: None,
            ssh_credential_ref: value.ssh_credential_ref,
        })
        .collect();
    nodes.sort_unstable_by_key(|node| node.id);
    Ok(nodes)
}

/// Remove an empty rack after Group 0 confirms no node belongs to it.
///
/// # Errors
/// Returns a conflict if children remain, or the authority error.
pub async fn remove_rack_from_group0(ctx: &OpContext, rack_id: u64) -> Result<()> {
    authority::remove_empty_rack(ctx, rack_id).await
}

/// Remove an unused node and its rack membership in one confirmed Group 0 write.
///
/// # Errors
/// Rejects a node with disk groups or KV replicas, a missing node, or an
/// uncertain authority result.
pub async fn remove_node_from_group0(ctx: &OpContext, node_id: u64) -> Result<()> {
    authority::remove_empty_node(ctx, node_id).await
}
