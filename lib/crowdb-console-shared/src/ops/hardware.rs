// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Hardware hierarchy operations: the rack, node, disk-group and disk records of Group 0.
//!
//! Every function reads or writes Group 0 and reports what Group 0 confirmed.

use crowdb_protocol::common::{HwStatus, NodeValue, RackValue};

use crate::config::{DiskEntry, NodeEntry, RackEntry};
use crate::error::{Error, Result};
use crate::ops::OpContext;

mod authority;
mod authority_storage;
mod relocation;
pub use relocation::relocate_node;

pub use authority_storage::{
    add_disk_group_bound_to_group0, add_disk_group_to_group0, add_disk_to_group0, add_disks_to_group0,
    list_disk_groups_from_group0, list_disks_from_group0, remove_disk_from_group0,
    remove_disk_group_from_group0,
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

// ── disk ────────────────────────────────────────────────────────

/// Input for adding a disk. Mirrors the web handler's `AddDiskBody`.
#[derive(Debug, Clone, serde::Deserialize)]
pub struct AddDiskInput {
    pub disk_id: String,
    pub disk_type: String,
    pub capacity_bytes: u64,
    pub zone_size_bytes: u64,
    pub unit_size_bytes: u32,
    pub device_path: String,
}

/// Validate a single disk-add input, producing the `DiskEntry`, proto
/// `DiskId`, and `DiskValue` of the Group 0 record.
///
/// # Errors
/// Returns [`Error::Validation`] on invalid `disk_id` format, zero
/// unit/zone sizes, non-multiple `zone_size`, or capacity < `zone_size`.
/// Returns [`Error::Validation`] on unknown `disk_type`.
pub fn validate_disk_input(
    input: &AddDiskInput,
    dg_id: u64,
    rack_id: u64,
    node_id: u64,
) -> Result<(
    DiskEntry,
    crowdb_protocol::common::DiskId,
    crowdb_protocol::diskdb::rpc::DiskValue,
)> {
    use crowdb_protocol::DiskIdExt;

    let disk_id_proto =
        crowdb_protocol::common::DiskId::from_display_string(&input.disk_id).map_err(|e| {
            Error::Validation {
                field: "disk_id".into(),
                message: format!("invalid `disk_id` format for {}: {e}", input.disk_id),
            }
        })?;

    if input.unit_size_bytes == 0 || input.zone_size_bytes == 0 {
        return Err(Error::Validation {
            field: "unit_size_bytes".into(),
            message: format!(
                "disk {}: unit_size_bytes and zone_size_bytes must be non-zero",
                input.disk_id
            ),
        });
    }
    if input.zone_size_bytes % u64::from(input.unit_size_bytes) != 0 {
        return Err(Error::Validation {
            field: "zone_size_bytes".into(),
            message: format!(
                "disk {}: zone_size_bytes must be a multiple of unit_size_bytes",
                input.disk_id
            ),
        });
    }
    if input.capacity_bytes < input.zone_size_bytes {
        return Err(Error::Validation {
            field: "capacity_bytes".into(),
            message: format!(
                "disk {}: capacity_bytes must be >= zone_size_bytes",
                input.disk_id
            ),
        });
    }

    let unit_size = u64::from(input.unit_size_bytes);
    if input.capacity_bytes % unit_size != 0 {
        return Err(Error::Validation {
            field: "capacity_bytes".into(),
            message: "capacity_bytes must be a multiple of unit_size_bytes".into(),
        });
    }
    let capacity_units = input.capacity_bytes / unit_size;
    let zone_size_units = input.zone_size_bytes / unit_size;
    let zone_count = u32::try_from(capacity_units / zone_size_units).map_err(|_| Error::Validation {
        field: "capacity_bytes".into(),
        message: "disk zone count exceeds the supported range".into(),
    })?;

    let disk_type_proto = match input.disk_type.as_str() {
        "Hdd" | "BLOCK_HDD" => crowdb_protocol::diskdb::rpc::DiskType::BlockHdd as i32,
        "Ssd" | "BLOCK_SSD" => crowdb_protocol::diskdb::rpc::DiskType::BlockSsd as i32,
        "ZONE_SSD" => crowdb_protocol::diskdb::rpc::DiskType::ZoneSsd as i32,
        "SMR_HDD" => crowdb_protocol::diskdb::rpc::DiskType::SmrHdd as i32,
        other => {
            return Err(Error::Validation {
                field: "disk_type".into(),
                message: format!("disk {}: unknown `disk_type`: {other}", input.disk_id),
            });
        }
    };

    let entry = DiskEntry {
        disk_id: input.disk_id.clone(),
        disk_group_id: dg_id,
        rack_id,
        node_id,
        disk_type: input.disk_type.clone(),
        capacity_bytes: input.capacity_bytes,
        zone_size_bytes: input.zone_size_bytes,
        unit_size_bytes: input.unit_size_bytes,
        device_path: input.device_path.clone(),
    };

    let value = crowdb_protocol::diskdb::rpc::DiskValue {
        status: HwStatus::Up as i32,
        disk_type: disk_type_proto,
        capacity_units,
        zone_size_units,
        unit_size_bytes: input.unit_size_bytes,
        zone_count,
        device_path: input.device_path.clone(),
    };

    Ok((entry, disk_id_proto, value))
}
