// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! WAL segment addresses in the host's local block volumes. Paths in the
//! engine are pipeline selectors. Only interval metadata is used on disk.

use super::{record::SegmentEpoch, segment::parse_segment_filename};
use crowdb_common::local_disk::{BindingInfo, BoundBlocks, InstanceId, LocalStore::Wal, LocalVolume};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard},
};

pub type SharedVolume = Arc<Mutex<LocalVolume>>;

#[derive(Clone)]
pub struct LocalWalSet {
    writers: Vec<Arc<()>>,
    id: InstanceId,
    prefixes: Arc<Vec<PathBuf>>,
    disks: Arc<BTreeMap<PathBuf, SharedVolume>>,
    manifest: Arc<Vec<u8>>,
    segment_bytes: u64,
}

impl std::fmt::Debug for LocalWalSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalWalSet")
            .field("id", &self.id)
            .field("pipelines", &self.disks.keys())
            .finish_non_exhaustive()
    }
}

fn invalid(s: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, s)
}
fn lock(v: &SharedVolume) -> io::Result<MutexGuard<'_, LocalVolume>> {
    v.lock()
        .map_err(|_| io::Error::other("local volume owner stopped"))
}

impl LocalWalSet {
    /// Create the declared WAL instance on each supplied disk, or open the
    /// same incarnation after a partial creation. For ordinary startup use
    /// `open` which requires every directory entry to exist.
    /// # Errors
    /// Returns a crossed disk set, stale identity, or publication error.
    pub fn create(
        id: InstanceId,
        pipelines: &[(PathBuf, SharedVolume)],
        segment_bytes: u64,
    ) -> io::Result<Self> {
        Self::mount(id, id, pipelines, segment_bytes, true)
    }
    /// Open the recorded disks in configuration order.
    /// # Errors
    /// Missing, swapped, archived and mismatched incarnations are rejected.
    pub fn open(
        id: InstanceId,
        pipelines: &[(PathBuf, SharedVolume)],
        segment_bytes: u64,
    ) -> io::Result<Self> {
        Self::mount(id, id, pipelines, segment_bytes, false)
    }
    pub(super) fn manifest(tree: InstanceId, uuids: impl IntoIterator<Item = [u8; 16]>) -> Vec<u8> {
        let mut manifest = b"WAL1".to_vec();
        manifest.extend(tree.store.to_le_bytes());
        manifest.extend(tree.group.to_le_bytes());
        manifest.extend(tree.replica.to_le_bytes());
        manifest.extend(tree.creation);
        for uuid in uuids {
            manifest.extend(uuid);
        }
        manifest
    }
    pub(super) fn manifest_tree(state: &[u8]) -> io::Result<InstanceId> {
        let mut bytes = state
            .strip_prefix(b"WAL1")
            .ok_or_else(|| invalid("missing WAL manifest"))?;
        let mut word = || {
            let head = bytes.get(..8).ok_or_else(|| invalid("incomplete WAL manifest"))?;
            bytes = &bytes[8..];
            Ok::<_, io::Error>(u64::from_le_bytes(head.try_into().unwrap()))
        };
        let (store, group, replica) = (word()?, word()?, word()?);
        let creation = bytes
            .get(..16)
            .ok_or_else(|| invalid("missing WAL Tree identity"))?
            .try_into()
            .unwrap();
        Ok(InstanceId {
            store,
            group,
            replica,
            creation,
        })
    }
    pub(super) fn mount(
        id: InstanceId,
        tree: InstanceId,
        pipelines: &[(PathBuf, SharedVolume)],
        segment_bytes: u64,
        create: bool,
    ) -> io::Result<Self> {
        if pipelines.is_empty() || segment_bytes == 0 {
            return Err(invalid("empty WAL disk set or segment capacity"));
        }
        let mut uuids = Vec::with_capacity(pipelines.len());
        let mut seen = BTreeSet::new();
        let mut dirs = BTreeMap::new();
        for (prefix, vol) in pipelines {
            let uuid = lock(vol)?.uuid();
            if !seen.insert(uuid)
                || prefix.as_os_str().is_empty()
                || dirs
                    .insert(prefix.join(format!("group{}", id.group)), vol.clone())
                    .is_some()
            {
                return Err(invalid("duplicate WAL disk identity or pipeline"));
            }
            uuids.push(uuid);
        }
        let manifest = Self::manifest(tree, uuids);
        // Check all supplied identities before extending a partially created set.
        let mut missing = Vec::new();
        for (_, vol) in pipelines {
            let v = lock(vol)?;
            let existing = v
                .instances(Wal)
                .find(|(e, a)| *e == id || (!*a && e.group == id.group && e.store == id.store));
            if let Some((current, archived)) = existing {
                if current != id || archived {
                    return Err(invalid("WAL identity is archived or replaced"));
                }
                let (_, state) = v.state(Wal, id)?;
                if state.len() != manifest.len() + 8 || !state.starts_with(&manifest) {
                    return Err(invalid("WAL disk set differs from persistent membership"));
                }
            } else if create {
                missing.push(vol.clone());
            } else {
                return Err(io::ErrorKind::NotFound.into());
            }
        }
        let mut initial = manifest.clone();
        initial.extend(0u64.to_le_bytes());
        for vol in missing {
            lock(&vol)?.create_instance(Wal, id, &initial)?;
        }
        Ok(Self {
            writers: Vec::new(),
            id,
            prefixes: Arc::new(pipelines.iter().map(|(p, _)| p.clone()).collect()),
            disks: Arc::new(dirs),
            manifest: Arc::new(manifest),
            segment_bytes,
        })
    }

    pub(super) fn writer(&self, group: u64, config: &super::WalConfig) -> io::Result<Self> {
        self.validate(group, config)?;
        let mut set = self.clone();
        if !set.writers.is_empty() {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        for disk in self.disks.values() {
            set.writers.push(lock(disk)?.claim_writer(Wal, self.id)?);
        }
        Ok(set)
    }
    pub(super) fn validate(&self, group: u64, config: &super::WalConfig) -> io::Result<()> {
        if config.wal_skip_fsync
            || group != self.id.group
            || config.wal_disks != *self.prefixes
            || config.wal_segment_size != self.segment_bytes
        {
            return Err(invalid(
                "local WAL requires durable writes and its declared group, pipelines and segment size",
            ));
        }
        Ok(())
    }
    pub(super) fn remove_file(&self, path: &Path) -> io::Result<()> {
        let key = path
            .file_name()
            .and_then(|s| s.to_str())
            .and_then(parse_segment_filename)
            .ok_or_else(|| invalid("invalid WAL segment name"))?;
        self.remove(path.parent().ok_or_else(|| invalid("missing WAL pipeline"))?, key)
    }
    #[must_use]
    pub fn pipeline_paths(&self) -> &[PathBuf] {
        &self.prefixes
    }
    fn volume(&self, dir: &Path) -> io::Result<&SharedVolume> {
        self.disks.get(dir).ok_or_else(|| invalid("unknown WAL pipeline"))
    }
    pub(super) fn has_dir(&self, dir: &Path) -> bool {
        self.disks.contains_key(dir)
    }
    pub(super) fn directory(&self, dir: &Path) -> io::Result<Vec<PathBuf>> {
        Ok(lock(self.volume(dir)?)?
            .bindings(Wal, self.id)?
            .map(|(id, _)| dir.join(format!("seg-{id:07}.ck")))
            .collect())
    }
    pub(super) fn file(&self, path: &Path, create: Option<SegmentEpoch>) -> io::Result<VolumeSegment> {
        let dir = path.parent().ok_or_else(|| invalid("missing WAL pipeline"))?;
        let key = path
            .file_name()
            .and_then(|s| s.to_str())
            .and_then(parse_segment_filename)
            .ok_or_else(|| invalid("invalid WAL segment name"))?;
        let volume = self.volume(dir)?.clone();
        let v = lock(&volume)?;
        let binding = v.binding(Wal, self.id, key);
        let (block, epoch) = match (create, binding) {
            (Some(epoch), Err(e)) if e.kind() == io::ErrorKind::NotFound => (None, epoch),
            (Some(_), Ok(_)) => return Err(io::ErrorKind::AlreadyExists.into()),
            (None, Ok(block)) => {
                let epoch = SegmentEpoch::from_bits(u128::from_le_bytes(block.info().identity))
                    .ok_or_else(|| invalid("invalid segment binding epoch"))?;
                (Some(block), epoch)
            }
            (_, Err(e)) => return Err(e),
        };
        let align = u64::from(v.alignment());
        drop(v);
        Ok(VolumeSegment {
            set: self.clone(),
            volume,
            key,
            epoch,
            block,
            align,
            writable: create.is_some(),
        })
    }

    pub(super) fn metadata(&self, dir: &Path) -> io::Result<(Vec<u8>, u64, BTreeMap<u64, BindingInfo>)> {
        let v = lock(self.volume(dir)?)?;
        let (_, state) = v.state(Wal, self.id)?;
        let high = u64::from_le_bytes(
            state[self.manifest.len()..]
                .try_into()
                .map_err(|_| invalid("invalid segment high watermark"))?,
        );
        let bindings = v.bindings(Wal, self.id)?.collect();
        Ok((v.metadata_stream(Wal, self.id)?.to_vec(), high, bindings))
    }
    pub(super) fn write_meta(&self, dir: &Path, len: u64, replace: bool, bytes: &[u8]) -> io::Result<()> {
        lock(self.volume(dir)?)?.write_metadata_stream(Wal, self.id, len, replace, bytes)
    }

    pub(super) fn release_for_gc(
        &self,
        dir: &Path,
        key: u64,
        now: u64,
        retention: u64,
    ) -> io::Result<GcRelease> {
        let mut volume = lock(self.volume(dir)?)?;
        let info = match volume.binding(Wal, self.id, key) {
            Ok(handle) => handle.info(),
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(GcRelease::Absent),
            Err(e) => return Err(e),
        };
        if now < info.created_ms.saturating_add(retention) {
            return Ok(GcRelease::Busy);
        }
        match volume.release(Wal, self.id, key, info.revision) {
            Ok(()) => Ok(GcRelease::Released),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => Ok(GcRelease::Busy),
            Err(e) => Err(e),
        }
    }

    pub(super) fn remove(&self, dir: &Path, segment: u64) -> io::Result<()> {
        let mut v = lock(self.volume(dir)?)?;
        let info = match v.binding(Wal, self.id, segment) {
            Ok(b) => b.info(),
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e),
        };
        v.release(Wal, self.id, segment, info.revision)
    }
}

pub(super) enum GcRelease {
    Released,
    Absent,
    Busy,
}

pub(crate) struct VolumeSegment {
    set: LocalWalSet,
    volume: SharedVolume,
    key: u64,
    pub epoch: SegmentEpoch,
    block: Option<BoundBlocks>,
    align: u64,
    writable: bool,
}
impl VolumeSegment {
    pub fn len(&self) -> u64 {
        self.block.as_ref().map_or(0, BoundBlocks::capacity)
    }
    pub fn sync(&self) -> io::Result<()> {
        self.block.as_ref().map_or(Ok(()), BoundBlocks::sync)
    }
    fn ensure(&mut self, bytes: u64) -> io::Result<&BoundBlocks> {
        if !self.writable {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        if self.block.is_none() {
            let mut v = lock(&self.volume)?;
            let mut state = v.state(Wal, self.set.id)?.1.to_vec();
            let off = self.set.manifest.len();
            let high = u64::from_le_bytes(
                state[off..]
                    .try_into()
                    .map_err(|_| invalid("invalid WAL state"))?,
            );
            if self.key <= high {
                return Err(invalid("cannot reuse a published WAL segment number"));
            }
            state[off..].copy_from_slice(&self.key.to_le_bytes());
            let blocks = self.set.segment_bytes.max(bytes).div_ceil(v.block_size());
            let now = super::record::write_time_debug_ms();
            self.block = Some(v.allocate_with_state(
                Wal,
                self.set.id,
                self.key,
                blocks,
                self.epoch.bits().to_le_bytes(),
                now,
                Some(&state),
            )?);
        }
        let b = self.block.as_ref().unwrap();
        if bytes > b.capacity() {
            return Err(invalid("WAL write exceeds its reserved contiguous extent"));
        }
        Ok(b)
    }

    pub(super) fn reserve(&mut self, end: u64) -> io::Result<()> {
        self.ensure(end).map(|_| ())
    }
    pub fn writev(&mut self, bufs: &[io::IoSlice<'_>], at: u64) -> io::Result<usize> {
        let n = bufs.iter().try_fold(0usize, |n, b| {
            n.checked_add(b.len())
                .ok_or_else(|| invalid("WAL batch size overflow"))
        })?;
        if n == 0 {
            return Ok(0);
        }
        let end = at
            .checked_add(n as u64)
            .ok_or_else(|| invalid("WAL offset overflow"))?;
        let a = self.align;
        let start = at / a * a;
        let rounded = end
            .checked_next_multiple_of(a)
            .ok_or_else(|| invalid("WAL aligned offset overflow"))?;
        let b = self.ensure(rounded)?;
        let mut bytes =
            vec![0; usize::try_from(rounded - start).map_err(|_| invalid("WAL write too large"))?];
        if start != at {
            b.read_at(start, &mut bytes[..usize::try_from(a).map_err(io::Error::other)?])?;
        }
        // The writer appends records monotonically. Bytes after this batch
        // are unacknowledged. No valid prefix other than the first unit overlaps.
        let mut cursor = usize::try_from(at - start).map_err(io::Error::other)?;
        for part in bufs {
            bytes[cursor..cursor + part.len()].copy_from_slice(part);
            cursor += part.len();
        }
        b.write_at(start, &bytes)?;
        Ok(n)
    }
    pub fn read(&self, out: &mut [u8], at: u64) -> io::Result<usize> {
        let Some(b) = &self.block else {
            return Ok(0);
        };
        let n = usize::try_from(b.capacity().saturating_sub(at).min(out.len() as u64))
            .map_err(io::Error::other)?;
        if n == 0 {
            return Ok(0);
        }
        let first = at / self.align * self.align;
        let end = (at + n as u64).next_multiple_of(self.align);
        if first == at && end - at == n as u64 {
            b.read_at(at, &mut out[..n])?;
        } else {
            let mut data = vec![0; usize::try_from(end - first).map_err(|_| invalid("WAL read too large"))?];
            b.read_at(first, &mut data)?;
            let offset = usize::try_from(at - first).map_err(io::Error::other)?;
            out[..n].copy_from_slice(&data[offset..offset + n]);
        }
        Ok(n)
    }
}
