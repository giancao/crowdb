// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Node-owned interval handles. Formatting is a separate deployment operation.
use super::{
    local_volume::{LocalWalSet, SharedVolume},
    record::SegmentEpoch,
};
use crate::common::config::LocalIntervalConfig;
use crowdb_common::local_disk::{
    open_local_disk, InstanceId, LocalDiskRange,
    LocalStore::{self, Tree, Wal},
    LocalVolume,
};
use crowdb_tree_ffi::PageStore;
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard},
};

fn invalid(s: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, s)
}
fn lock<T>(m: &Mutex<T>) -> io::Result<MutexGuard<'_, T>> {
    m.lock()
        .map_err(|_| io::Error::other("local volume lock poisoned"))
}

fn open_intervals(specs: &[LocalIntervalConfig]) -> io::Result<Vec<LocalDiskRange>> {
    if specs.is_empty() {
        return Err(invalid("empty local volume configuration"));
    }
    let mut by_path = BTreeMap::new();
    let mut uuids = BTreeSet::new();
    for (i, s) in specs.iter().enumerate() {
        if s.uuid == [0; 16]
            || !uuids.insert(s.uuid)
            || s.alignment < 512
            || !s.block_bytes.is_power_of_two()
            || s.block_bytes < u64::from(s.alignment.max(4096))
        {
            return Err(invalid("invalid interval identity or geometry"));
        }
        by_path
            .entry(s.path.canonicalize()?)
            .or_insert_with(Vec::new)
            .push(i);
    }
    let mut handles = BTreeMap::new();
    for (path, indices) in by_path {
        let alignment = specs[indices[0]].alignment;
        if indices.iter().any(|&i| specs[i].alignment != alignment) {
            return Err(invalid(
                "one medium must use the same alignment across its intervals",
            ));
        }
        let ranges: Vec<_> = indices.iter().map(|&i| specs[i].start..specs[i].end).collect();
        handles.extend(
            indices
                .into_iter()
                .zip(open_local_disk(&path, &ranges, alignment, true)?),
        );
    }
    Ok(handles.into_values().collect())
}

/// Offline initialization. Only wholly zero intervals may acquire a new UUID.
/// # Errors
/// Refuses nonempty, overlapping, or incompatible intervals and propagates I/O errors.
pub fn format_empty_intervals(specs: &[LocalIntervalConfig]) -> io::Result<()> {
    let intervals = open_intervals(specs)?;
    for m in &intervals {
        let mut bytes =
            vec![0; usize::try_from(u64::from(m.alignment()).max(65536)).map_err(io::Error::other)?];
        let mut at = 0;
        while at < m.capacity() {
            let n = usize::try_from((m.capacity() - at).min(bytes.len() as u64)).map_err(io::Error::other)?;
            m.read_at(at, &mut bytes[..n])?;
            if bytes[..n].iter().any(|&b| b != 0) {
                return Err(invalid("format expects a zero-filled interval"));
            }
            at += n as u64;
        }
    }
    for (m, s) in intervals.into_iter().zip(specs) {
        LocalVolume::format(m, s.uuid, s.block_bytes)?;
    }
    Ok(())
}

pub struct LocalHost {
    wal_root: PathBuf,
    volumes: Vec<SharedVolume>,
    lifecycle: Mutex<()>,
}
impl LocalHost {
    /// Mount the configured intervals under their expected identities.
    /// # Errors
    /// Invalid geometry, mismatched identities, busy devices or corrupt metadata prevent mounting.
    pub fn open(specs: &[LocalIntervalConfig], wal_root: &Path) -> io::Result<Self> {
        let mut volumes = Vec::new();
        for (m, s) in open_intervals(specs)?.into_iter().zip(specs) {
            volumes.push(Arc::new(Mutex::new(LocalVolume::open_expected(
                m,
                s.uuid,
                s.block_bytes,
            )?)));
        }
        // All local WAL groups use this configured, ordered disk set. Validate
        // even archived journals before granting offline or destructive operations.
        let mut active = BTreeMap::new();
        for disk in &volumes {
            let volume = lock(disk)?;
            for (id, archived) in volume.instances(Wal) {
                let state = volume.state(Wal, id)?.1;
                let tree = LocalWalSet::manifest_tree(state)?;
                let manifest = LocalWalSet::manifest(tree, specs.iter().map(|s| s.uuid));
                if (tree.store, tree.group) != (id.store, id.group)
                    || state.len() != manifest.len() + 8
                    || !state.starts_with(&manifest)
                {
                    return Err(invalid("configured intervals differ from WAL manifest"));
                }
                if !archived
                    && active
                        .insert((id.store, id.group), id)
                        .is_some_and(|old| old != id)
                {
                    return Err(invalid("multiple live WAL incarnations across disks"));
                }
            }
        }
        Ok(Self {
            wal_root: wal_root.into(),
            volumes,
            lifecycle: Mutex::new(()),
        })
    }

    /// List current WAL groups across all mounted intervals.
    /// # Errors
    /// Returns an error if the directory owner cannot be acquired.
    pub fn groups(&self) -> io::Result<Vec<(u64, u64)>> {
        let _owner = lock(&self.lifecycle)?;
        let mut current = BTreeSet::new();
        let mut archived = BTreeSet::new();
        for v in &self.volumes {
            for (id, retired) in lock(v)?.instances(Wal) {
                if retired {
                    archived.insert(id);
                } else {
                    current.insert(id);
                }
            }
        }
        // One durable archive marker already fences this identity. Recovery
        // may finish archiving its other disks, but never starts its old WAL.
        Ok(current
            .difference(&archived)
            .map(|id| (id.store, id.group))
            .collect())
    }
    fn current(v: &SharedVolume, kind: LocalStore, store: u64, group: u64) -> io::Result<Option<InstanceId>> {
        Ok(lock(v)?
            .instances(kind)
            .find(|(id, archived)| !archived && id.store == store && id.group == group)
            .map(|(id, _)| id))
    }
    /// Open the current Tree after consensus has stopped using it for an offline root operation.
    /// # Errors
    /// The Tree must be present, verifiable and free of other writers.
    pub fn offline_tree(&self, store: u64, group: u64) -> io::Result<Arc<PageStore>> {
        let _owner = lock(&self.lifecycle)?;
        let disk = &self.volumes[0];
        let id = Self::current(disk, Tree, store, group)?.ok_or(io::ErrorKind::NotFound)?;
        PageStore::open_local_volume(disk.clone(), id, false).map(Arc::new)
    }
    // Every configured disk must contain the same retired incarnation and its
    // manifest must authorize this exact Tree, including after multiple replacements.
    fn retired_tree_owner(
        &self,
        tree: Option<InstanceId>,
        archived: &BTreeSet<InstanceId>,
    ) -> io::Result<bool> {
        let uuids = self
            .volumes
            .iter()
            .map(|v| Ok(lock(v)?.uuid()))
            .collect::<io::Result<Vec<_>>>()?;
        for &id in archived {
            let first = lock(&self.volumes[0])?;
            if !first.instances(Wal).any(|row| row == (id, true)) {
                continue;
            }
            let recorded = LocalWalSet::manifest_tree(first.state(Wal, id)?.1)?;
            drop(first);
            if recorded.store != id.store || recorded.group != id.group || tree.is_some_and(|t| t != recorded)
            {
                continue;
            }
            let manifest = LocalWalSet::manifest(recorded, uuids.iter().copied());
            let mut complete = true;
            for disk in &self.volumes {
                let v = lock(disk)?;
                if !v.instances(Wal).any(|row| row == (id, true)) {
                    complete = false;
                    break;
                }
                let (_, state) = v.state(Wal, id)?;
                if state.len() != manifest.len() + 8 || !state.starts_with(&manifest) {
                    complete = false;
                    break;
                }
            }
            if complete {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Permanently delete only the explicitly named retired WAL incarnation.
    /// # Errors
    /// Returns an error for a current or pinned journal or a failed publication.
    pub fn purge_archived_wal(&self, id: InstanceId) -> io::Result<()> {
        let _owner = lock(&self.lifecycle)?;
        for volume in &self.volumes {
            let v = lock(volume)?;
            if v.instances(Wal).any(|row| row == (id, false)) {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
        }
        for volume in &self.volumes {
            let mut v = lock(volume)?;
            let archived = v.instances(Wal).any(|row| row == (id, true));
            if archived {
                v.purge_archive(Wal, id)?;
            }
        }
        Ok(())
    }
    /// All group metadata mutations share this lock. Group creation publishes a
    /// valid Tree before the WAL entry that makes the group discoverable.
    /// # Errors
    /// Rejects an incomplete disk set, crossed identities, retired writers or a failed publication.
    pub fn group(
        &self,
        store: u64,
        group: u64,
        replica: u64,
        segment_bytes: u64,
        allow_create: bool,
    ) -> io::Result<(LocalWalSet, Arc<PageStore>)> {
        let _owner = lock(&self.lifecycle)?;
        let current = self
            .volumes
            .iter()
            .map(|v| Self::current(v, Wal, store, group))
            .collect::<io::Result<Vec<_>>>()?;
        let known = current.iter().flatten().copied().next();
        let tree = Self::current(&self.volumes[0], Tree, store, group)?;
        for other in self.volumes.iter().skip(1) {
            if Self::current(other, Tree, store, group)?.is_some() {
                return Err(invalid("Tree is on a different disk than its configured primary"));
            }
        }
        let mut archived = BTreeSet::new();
        for v in &self.volumes {
            archived.extend(
                lock(v)?
                    .instances(Wal)
                    .filter_map(|(id, a)| (a && id.store == store && id.group == group).then_some(id)),
            );
        }
        let new_id = || -> io::Result<InstanceId> {
            Ok(InstanceId {
                store,
                group,
                replica,
                creation: SegmentEpoch::generate()?.bits().to_le_bytes(),
            })
        };
        let (id, tree_id, create) = match (known, tree) {
            (Some(id), Some(t)) if id.replica == replica && current.iter().all(|r| *r == Some(id)) => {
                (id, t, false)
            }
            (None, None)
                if allow_create
                    && !archived.iter().any(|a| a.replica == replica)
                    && (archived.is_empty() || self.retired_tree_owner(None, &archived)?) =>
            {
                let id = new_id()?;
                (id, id, true)
            }
            (None, Some(t))
                if allow_create
                    && !archived.iter().any(|id| id.replica == replica)
                    && self.retired_tree_owner(Some(t), &archived)? =>
            {
                (new_id()?, t, true)
            }
            _ => return Err(invalid("missing or crossed local WAL/Tree creation identity")),
        };
        let pipelines: Vec<_> = self
            .volumes
            .iter()
            .enumerate()
            .map(|(i, v)| {
                (
                    self.wal_root
                        .join(format!("store{store}"))
                        .join(format!("disk{i}")),
                    v.clone(),
                )
            })
            .collect();
        let open_tree = || {
            PageStore::open_local_volume(self.volumes[0].clone(), tree_id, create && tree.is_none())
                .map(Arc::new)
        };
        if create {
            let medium = open_tree()?;
            Ok((
                LocalWalSet::mount(id, tree_id, &pipelines, segment_bytes, true)?,
                medium,
            ))
        } else {
            // Validate the complete manifest before classifying a local Tree as damaged.
            let set = LocalWalSet::mount(id, tree_id, &pipelines, segment_bytes, false)?;
            Ok((set, open_tree()?))
        }
    }
    /// Retire every WAL directory for this exact replica. An interruption
    /// can leave both archived and current entries; the same request finishes it.
    /// # Errors
    /// Returns a busy, corrupt or unwritable archive error.
    pub fn archive(&self, store: u64, group: u64, replica: u64) -> io::Result<bool> {
        let _owner = lock(&self.lifecycle)?;
        let mut found = false;
        for v in &self.volumes {
            let mut v = lock(v)?;
            let ids: Vec<_> = v
                .instances(Wal)
                .filter(|(id, _)| id.group == group && id.store == store && id.replica == replica)
                .collect();
            for (id, archived) in ids {
                found = true;
                if !archived {
                    v.archive(Wal, id)?;
                }
            }
        }
        Ok(found)
    }
    /// Check whether a retired WAL exists for the named replica.
    /// # Errors
    /// Returns an error if an interval cannot be accessed.
    pub fn archived(&self, store: u64, group: u64, replica: u64) -> io::Result<bool> {
        for v in &self.volumes {
            if lock(v)?
                .instances(Wal)
                .any(|(id, a)| a && id.store == store && id.group == group && id.replica == replica)
            {
                return Ok(true);
            }
        }
        Ok(false)
    }
    /// Discard the current logical group, preserving all explicit damaged-journal archives.
    /// # Errors
    /// Returns a busy writer or binding error and propagates publication failures.
    pub fn remove_group(&self, store: u64, group: u64) -> io::Result<()> {
        let _owner = lock(&self.lifecycle)?;
        for kind in [Tree, Wal] {
            for v in &self.volumes {
                if let Some(id) = Self::current(v, kind, store, group)? {
                    let mut v = lock(v)?;
                    v.discard_current(kind, id)?;
                }
            }
        }
        Ok(())
    }
}
