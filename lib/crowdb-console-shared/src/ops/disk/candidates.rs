// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! What can become a disk on a node: devices its monitor has discovered
//! that are no disk yet, and disks that were removed and can be added
//! again. The removed ones come from Group 0, also when their medium is
//! gone.

use std::collections::HashSet;

use crowdb_paxos_kv_client::HardwareClient;
use crowdb_protocol::{
    disk_storage::DiskStorageRecord,
    mgmt::node::{
        storage::{
            DiskBackend, DiskInventory, DiskObservation, FilePreparationPage, FilePreparationPhase,
            SuppliedPreparationPage, SuppliedPreparationPhase,
        },
        NodeControl,
    },
    DiskIdExt,
};
use serde::Serialize;

use super::{device, file, invalid, node_location, target, unconfirmed, DiskAccess, DiskResult, Target};

/// The most records of one page of removed disks.
pub const REMOVED_PAGE_LIMIT: u32 = 64;

/// A disk that was removed: its backing record, which Group 0 keeps.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct RemovedDisk {
    pub disk_id: String,
    pub disk_group_id: u64,
    /// The operation that admitted the disk.
    pub operation_id: String,
    pub container_path: String,
    pub backend: DiskBackend,
    pub backing_identity: String,
    pub media_type: Option<i32>,
    pub sparse: bool,
    pub capacity_units: String,
    pub unit_size_bytes: u32,
}

impl From<DiskStorageRecord> for RemovedDisk {
    fn from(record: DiskStorageRecord) -> Self {
        Self {
            disk_id: record.disk_id.to_display_string(),
            disk_group_id: record.disk_group_id,
            operation_id: record.operation_id,
            container_path: record.geometry.device_path,
            backend: record.backend,
            backing_identity: record.backing_identity,
            media_type: record.media_type,
            sparse: record.sparse,
            capacity_units: record.geometry.capacity_units.to_string(),
            unit_size_bytes: record.geometry.unit_size_bytes,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct RemovedPage {
    pub items: Vec<RemovedDisk>,
    pub next: Option<String>,
}

/// One page of the backing records of `node_id`, with those that are
/// removed. `after` is the cursor a page before returned.
///
/// # Errors
/// [`super::DiskError::Invalid`] for a limit outside `1..=64` or a cursor
/// of another node.
pub async fn removed_page(
    hardware: &HardwareClient,
    node_id: u64,
    after: Option<&str>,
    limit: u32,
) -> DiskResult<RemovedPage> {
    let (rack, _) = node_location(hardware, node_id).await?;
    let (records, next) = backing_page(hardware, (rack, node_id), after, limit).await?;
    Ok(RemovedPage {
        items: records
            .into_iter()
            .filter(|record| record.removed)
            .map(Into::into)
            .collect(),
        next,
    })
}

async fn backing_page(
    hardware: &HardwareClient,
    (rack, node_id): (u64, u64),
    after: Option<&str>,
    limit: u32,
) -> DiskResult<(Vec<DiskStorageRecord>, Option<String>)> {
    let prefix = DiskStorageRecord::node_prefix(rack, node_id);
    if !(1..=REMOVED_PAGE_LIMIT).contains(&limit)
        || after.is_some_and(|after| !after.starts_with(&prefix) || after.len() > 256)
    {
        return Err(invalid("Invalid retained candidate page limit or node cursor"));
    }
    hardware
        .disk_storage_page(rack, node_id, after, limit)
        .await
        .map_err(unconfirmed)
}

/// The device paths of the disks Group 0 registers on the node.
async fn registered_paths(hardware: &HardwareClient, (rack, node_id): (u64, u64)) -> DiskResult<Vec<String>> {
    let mut paths = Vec::new();
    for group in hardware
        .list_disk_groups_on_node(rack, node_id)
        .await
        .map_err(unconfirmed)?
    {
        let disks = hardware
            .list_disks_in_group(rack, node_id, group.dg_id)
            .await
            .map_err(unconfirmed)?;
        paths.extend(
            disks
                .into_iter()
                .map(|(_, disk)| disk.device_path)
                .filter(|path| !path.is_empty()),
        );
    }
    Ok(paths)
}

/// What can become a disk on a node.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Candidates {
    /// Devices the monitor discovered that are no registered disk, no
    /// operation in progress and no removed disk. One that does not
    /// qualify is listed with its `error` and cannot be added.
    pub devices: Vec<DiskObservation>,
    /// Disks that were removed and can be added again.
    pub removed: Vec<RemovedDisk>,
    /// When the monitor observed the devices.
    pub observed_at_ms: Option<u64>,
    /// What could not be read. The lists hold what is known without it:
    /// a read that failed is not an empty list.
    pub errors: Vec<String>,
}

/// The candidates of `node_id`: what its monitor has discovered, less
/// what Group 0 and the monitor's operations already account for, and
/// the removed disks of Group 0.
///
/// # Errors
/// What the target refuses. A read that fails after that is reported in
/// [`Candidates::errors`] with what the other reads gave.
pub async fn candidates(access: &DiskAccess, node_id: u64) -> DiskResult<Candidates> {
    let target = target(access, node_id).await?;
    let place = (target.rack_id(), node_id);
    let mut errors = Vec::new();
    // Paths that are a disk already, or were one, or are becoming one.
    let mut taken = HashSet::new();
    match registered_paths(&access.hardware, place).await {
        Ok(paths) => taken.extend(paths),
        Err(error) => errors.push(format!("registered disks: {error}")),
    }
    let mut removed = Vec::new();
    if let Err(error) = backing_records(&access.hardware, place, &mut taken, &mut removed).await {
        errors.push(format!("removed disks: {error}"));
    }
    if let Err(error) = file_operation_paths(&target, &mut taken).await {
        errors.push(format!("file operations: {error}"));
    }
    if let Err(error) = device_operation_paths(&target, &mut taken).await {
        errors.push(format!("device operations: {error}"));
    }
    let inventory: DiskResult<DiskInventory> = target.ask(&NodeControl::DiskInventory).await;
    let (devices, observed_at_ms) = match inventory {
        Ok(inventory) => (
            inventory
                .disks
                .into_iter()
                .filter(|disk| !taken.contains(&disk.path))
                .collect(),
            Some(inventory.observed_at_ms),
        ),
        Err(error) => {
            errors.push(format!("inventory: {error}"));
            (Vec::new(), None)
        }
    };
    Ok(Candidates {
        devices,
        removed,
        observed_at_ms,
        errors,
    })
}

/// Every backing record of the node: its path is taken, and a removed
/// one can be added again. What was read before a failure stays.
async fn backing_records(
    hardware: &HardwareClient,
    place: (u64, u64),
    taken: &mut HashSet<String>,
    removed: &mut Vec<RemovedDisk>,
) -> DiskResult<()> {
    let mut after: Option<String> = None;
    loop {
        let (records, next) = backing_page(hardware, place, after.as_deref(), REMOVED_PAGE_LIMIT).await?;
        for record in records {
            taken.insert(record.geometry.device_path.clone());
            if record.removed {
                removed.push(RemovedDisk::from(record));
            }
        }
        match next {
            Some(next) => after = Some(next),
            None => return Ok(()),
        }
    }
}

/// The paths of the file operations that admit a disk and have not failed.
async fn file_operation_paths(target: &Target, taken: &mut HashSet<String>) -> DiskResult<()> {
    let mut after: Option<String> = None;
    loop {
        let page: FilePreparationPage = target
            .ask(&NodeControl::DiskFilePreparations {
                after,
                limit: file::PAGE_LIMIT,
            })
            .await?;
        taken.extend(
            page.items
                .into_iter()
                .filter(|operation| {
                    operation.request.admission.is_some() && operation.phase != FilePreparationPhase::Failed
                })
                .map(|operation| operation.path),
        );
        match page.next {
            Some(next) => after = Some(next),
            None => return Ok(()),
        }
    }
}

/// The paths of the device operations that have not failed.
async fn device_operation_paths(target: &Target, taken: &mut HashSet<String>) -> DiskResult<()> {
    let mut after: Option<String> = None;
    loop {
        let page: SuppliedPreparationPage = target
            .ask(&NodeControl::SuppliedDiskPreparations {
                after,
                limit: device::PAGE_LIMIT,
            })
            .await?;
        taken.extend(
            page.items
                .into_iter()
                .filter(|operation| operation.phase != SuppliedPreparationPhase::Failed)
                .map(|operation| operation.request.record.geometry.device_path),
        );
        match page.next {
            Some(next) => after = Some(next),
            None => return Ok(()),
        }
    }
}
