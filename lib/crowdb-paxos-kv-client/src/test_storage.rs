// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! File-backed admission for component and container fixtures.

use crate::{Error, GetOutcome, HardwareClient, ReadMode, Result};
use crowdb_protocol::{
    common::HwStatus,
    disk_storage::{DiskStorageRecord, PhysicalBacking},
    diskdb::rpc::DiskValue,
    key::DiskKey,
    mgmt::node::storage::DiskBackend,
    port::ports::{PAXOS_KV_SERVER_MGMT_BASE, PAXOS_KV_SERVER_RPC_BASE},
};
use serde_json::{json, Value};

/// Admit a fixture file using its stated geometry and host resource, then activate it if requested.
/// The caller supplies the medium path visible to the service and owns its lifetime.
///
/// # Errors
/// Rejects invalid geometry, changed node identity, conflicting media and failed Group 0 writes.
pub async fn admit_file_disk(
    hardware: &HardwareClient,
    key: &DiskKey,
    mut geometry: DiskValue,
    backing: PhysicalBacking,
) -> Result<DiskStorageRecord> {
    let activate = match HwStatus::try_from(geometry.status) {
        Ok(HwStatus::Up) => true,
        Ok(HwStatus::Init) => false,
        _ => return Err(Error::Server("fixture admission expects Init or Up".into())),
    };
    geometry.status = HwStatus::Init as i32;
    let record = DiskStorageRecord {
        version: 2,
        operation_id: format!("fixture-file-{}-{}", key.disk_id.high, key.disk_id.low),
        rack_id: key.rack_id,
        node_id: key.node_id,
        disk_group_id: key.disk_group_id,
        disk_id: key.disk_id,
        backend: DiskBackend::File,
        backing_identity: backing.resource_identity.clone(),
        media_type: Some(geometry.disk_type),
        sparse: true,
        geometry,
        physical_backing: backing.clone(),
        removed: false,
    };
    record.validate().map_err(|error| Error::Server(error.into()))?;
    confirm_node(hardware, key, &backing.physical_host_id).await?;
    hardware.admit_disk_storage(&record).await?;
    if activate {
        hardware.activate_disk_storage(&record).await?;
    }
    Ok(record)
}

/// Admit a modeled file for tests that only read hardware metadata.
/// Its physical capacity matches the supplied geometry. `DiskIO` tests that open
/// media must supply that file's actual identity to [`admit_file_disk`].
///
/// # Errors
/// Returns admission failures or a geometry overflow.
pub async fn admit_metadata_disk(
    hardware: &HardwareClient,
    key: &DiskKey,
    mut geometry: DiskValue,
) -> Result<DiskStorageRecord> {
    let id = key.disk_id;
    if geometry.device_path.is_empty() {
        geometry.device_path = format!("/fixture/disks/{}-{}", id.high, id.low);
    }
    let backing = PhysicalBacking {
        physical_host_id: format!("fixture-node-{}", key.node_id),
        resource_identity: format!("file:{}:{}", id.high, id.low),
        capacity_bytes: geometry
            .capacity_units
            .checked_mul(u64::from(geometry.unit_size_bytes))
            .ok_or_else(|| Error::Server("fixture capacity overflows".into()))?,
    };
    admit_file_disk(hardware, key, geometry, backing).await
}

async fn confirm_node(hardware: &HardwareClient, key: &DiskKey, host: &str) -> Result<()> {
    const REGISTRY: &[u8] = b"/deployment/nodes";
    let kv = hardware.kv();
    let mut last_error = Error::CasBusy;
    for _ in 0..10 {
        let (mut registry, revision) = match kv.get(0, 0, REGISTRY, ReadMode::Linearizable, None).await? {
            GetOutcome::Found { value, revision } => (
                serde_json::from_slice::<Value>(&value).map_err(|e| Error::Server(e.to_string()))?,
                revision,
            ),
            GetOutcome::NotFound => (
                json!({"cluster_id":"00000000-0000-4000-8000-000000000001","nodes":[]}),
                0,
            ),
        };
        let nodes = registry["nodes"]
            .as_array_mut()
            .ok_or_else(|| Error::Server("invalid fixture node registry".into()))?;
        if let Some(node) = nodes.iter().find(|node| node["node_id"] == key.node_id) {
            if node["rack_id"] == key.rack_id
                && node["physical_host_id"] == host
                && node["confirmed"] == true
                && node["cancelled"].as_bool() != Some(true)
            {
                return Ok(());
            }
            return Err(Error::Server(
                "fixture node admission conflicts with the registry".into(),
            ));
        }
        let suffix = format!(
            "{:04x}-{:012x}",
            key.node_id >> 48,
            key.node_id & 0x0000_ffff_ffff_ffff
        );
        nodes.push(json!({
            "node_id":key.node_id, "rack_id":key.rack_id, "physical_host_id":host,
            "discovery_id":format!("00000000-0000-4000-{suffix}"),
            "operation_id":format!("10000000-0000-4000-{suffix}"),
            "host":"127.0.0.1", "ssh_port":22, "ssh_user":"fixture",
            "kv_management_port":PAXOS_KV_SERVER_MGMT_BASE, "kv_rpc_port":PAXOS_KV_SERVER_RPC_BASE,
            "confirmed":true, "cancelled":false,
        }));
        match kv
            .put_cas(0, 0, REGISTRY, registry.to_string().as_bytes(), revision)
            .await
        {
            Ok(_) => return Ok(()),
            Err(error @ (Error::CasFailed { .. } | Error::CasBusy | Error::OutcomeUnknown)) => {
                last_error = error;
            }
            Err(error) => return Err(error),
        }
    }
    Err(last_error)
}
