// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Add a disk from a file the monitor of the node creates and owns.

use crowdb_protocol::mgmt::node::{
    storage::{
        managed_file_zone_bytes, FileDiskAdmission, FilePreparation, FilePreparationPage, PrepareDiskFile,
        DEFAULT_FILE_CAPACITY_BYTES, DEFAULT_FILE_RESERVE_BYTES,
    },
    NodeControl,
};
use serde::Deserialize;

use super::{invalid, operation_id, target, DiskAccess, DiskResult, UNIT_SIZE_BYTES};

/// The most operations of one page.
pub const PAGE_LIMIT: u32 = 32;

/// A disk to add from a managed file, as a caller asks for it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileDisk {
    /// The identity of the operation, a UUID the caller made. The same
    /// identity with the same input retries the operation.
    pub operation_id: String,
    pub disk_group_id: u64,
    #[serde(default = "default_capacity")]
    pub capacity_bytes: u64,
    #[serde(default)]
    pub sparse: bool,
    #[serde(default = "default_reserve")]
    pub reserve_bytes: u64,
}

fn default_capacity() -> u64 {
    DEFAULT_FILE_CAPACITY_BYTES
}

fn default_reserve() -> u64 {
    DEFAULT_FILE_RESERVE_BYTES
}

impl FileDisk {
    /// Check the input and give the zone size its capacity takes.
    ///
    /// # Errors
    /// [`super::DiskError::Invalid`] for an operation identity that is no
    /// canonical UUID or a capacity that holds no whole zones.
    pub fn zone_size_bytes(&self) -> DiskResult<u64> {
        operation_id(&self.operation_id)?;
        managed_file_zone_bytes(self.capacity_bytes).ok_or_else(|| {
            invalid(
                "File capacity must be a positive multiple of 64 MiB within signed 64-bit bounds; \
                 above 32 GiB it must contain whole 32 GiB zones",
            )
        })
    }

    /// The request the monitor of `node_id` in `rack_id` gets. No I/O.
    ///
    /// # Errors
    /// As [`Self::zone_size_bytes`].
    pub fn request(&self, cluster_id: &str, rack_id: u64, node_id: u64) -> DiskResult<PrepareDiskFile> {
        let zone_size_bytes = self.zone_size_bytes()?;
        Ok(PrepareDiskFile {
            operation_id: self.operation_id.clone(),
            cluster_id: cluster_id.to_owned(),
            node_id,
            capacity_bytes: self.capacity_bytes,
            sparse: self.sparse,
            reserve_bytes: self.reserve_bytes,
            admission: Some(FileDiskAdmission {
                rack_id,
                disk_group_id: self.disk_group_id,
                unit_size_bytes: UNIT_SIZE_BYTES,
                zone_size_bytes,
                media_type: None,
            }),
        })
    }
}

/// Submit `disk` to the monitor of `node_id`. What returns is the
/// operation as the monitor durably accepted it; the disk is a member
/// when the operation is `registered`.
///
/// # Errors
/// What the input, the target or the monitor refuses.
pub async fn add(access: &DiskAccess, node_id: u64, disk: &FileDisk) -> DiskResult<FilePreparation> {
    disk.zone_size_bytes()?;
    let target = target(access, node_id).await?;
    let request = disk.request(&access.cluster_id, target.rack_id(), node_id)?;
    target.ask(&NodeControl::PrepareDiskFile { request }).await
}

/// The operation `id` on `node_id`, as its monitor holds it.
///
/// # Errors
/// What the input, the target or the monitor refuses.
pub async fn status(access: &DiskAccess, node_id: u64, id: &str) -> DiskResult<FilePreparation> {
    operation_id(id)?;
    let target = target(access, node_id).await?;
    target
        .ask(&NodeControl::DiskFilePreparation {
            operation_id: id.to_owned(),
        })
        .await
}

/// Check the cursor and the size of a page of operations.
///
/// # Errors
/// [`super::DiskError::Invalid`] for a limit outside `1..=32` or a cursor
/// that is no operation identity.
pub fn page_request(after: Option<&str>, limit: u32) -> DiskResult<()> {
    if let Some(after) = after {
        operation_id(after)?;
    }
    if limit == 0 || limit > PAGE_LIMIT {
        return Err(invalid("File operation page limit must be 1..32"));
    }
    Ok(())
}

/// A page of the file operations of `node_id`, after the operation `after`.
///
/// # Errors
/// What the input, the target or the monitor refuses.
pub async fn page(
    access: &DiskAccess,
    node_id: u64,
    after: Option<String>,
    limit: u32,
) -> DiskResult<FilePreparationPage> {
    page_request(after.as_deref(), limit)?;
    let target = target(access, node_id).await?;
    target
        .ask(&NodeControl::DiskFilePreparations { after, limit })
        .await
}
