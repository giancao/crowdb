// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Local WAL and Tree directories. In-memory handles pin the physical extent
//! through its last I/O. Only metadata updates need exclusive volume access.

mod instances;
mod stream;

use super::{
    arena::Arena,
    descriptor::Descriptor,
    invalid,
    layout::{self, corrupt},
    radix::{Changes, Table},
    BlockExtent, LocalBlockPool, LocalDiskRange,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    sync::Arc,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub enum LocalStore {
    Wal,
    Tree,
}

impl LocalStore {
    fn index(self) -> usize {
        match self {
            Self::Wal => 0,
            Self::Tree => 1,
        }
    }
    fn superblock(self) -> u32 {
        match self {
            Self::Wal => layout::WAL,
            Self::Tree => layout::TREE,
        }
    }
    fn directory(self) -> Table {
        Table {
            kind: 5 + u32::from(self as u8),
            key_bytes: 40,
        }
    }
    fn descriptor(self) -> u32 {
        7 + u32::from(self as u8)
    }
    fn stream(self) -> Table {
        Table {
            kind: 11 + u32::from(self as u8),
            key_bytes: 8,
        }
    }
    fn bindings(self) -> Table {
        Table {
            kind: 9 + u32::from(self as u8),
            key_bytes: 8,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct InstanceId {
    pub store: u64,
    pub group: u64,
    pub replica: u64,
    pub creation: [u8; 16],
}

impl InstanceId {
    fn encode(self) -> Vec<u8> {
        let mut k = Vec::with_capacity(40);
        for v in [self.store, self.group, self.replica] {
            k.extend(v.to_be_bytes());
        }
        k.extend(self.creation);
        k
    }
    fn decode(k: &[u8]) -> io::Result<Self> {
        if k.len() != 40 {
            return Err(corrupt("invalid instance directory key"));
        }
        let get = |i: usize| u64::from_be_bytes(k[i..i + 8].try_into().unwrap());
        let creation = k[24..].try_into().unwrap();
        if creation == [0; 16] {
            return Err(corrupt("empty instance creation identity"));
        }
        Ok(Self {
            store: get(0),
            group: get(8),
            replica: get(16),
            creation,
        })
    }
}

#[derive(Clone, Copy)]
struct DirectoryEntry {
    slots: [u64; 2],
    archived: bool,
}
impl DirectoryEntry {
    fn encode(self) -> Vec<u8> {
        let mut v = vec![u8::from(self.archived)];
        for slot in self.slots {
            v.extend(slot.to_le_bytes());
        }
        v
    }
    fn decode(v: &[u8]) -> io::Result<Self> {
        if v.len() != 17 || v[0] > 1 {
            return Err(corrupt("invalid local directory entry"));
        }
        Ok(Self {
            slots: [layout::word(v, 1), layout::word(v, 9)],
            archived: v[0] != 0,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BindingInfo {
    pub extent: BlockExtent,
    pub revision: u64,
    pub identity: [u8; 16],
    pub created_ms: u64,
}
impl BindingInfo {
    fn encode(self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(48);
        for n in [
            self.extent.first,
            self.extent.blocks,
            self.revision,
            self.created_ms,
        ] {
            bytes.extend(n.to_le_bytes());
        }
        bytes.extend(self.identity);
        bytes
    }
    fn decode(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() != 48 || layout::word(bytes, 16) == 0 {
            return Err(corrupt("invalid block binding"));
        }
        Ok(Self {
            extent: BlockExtent {
                first: layout::word(bytes, 0),
                blocks: layout::word(bytes, 8),
            },
            revision: layout::word(bytes, 16),
            created_ms: layout::word(bytes, 24),
            identity: bytes[32..].try_into().unwrap(),
        })
    }
}

/// Clones pin this exact binding. I/O is always relative to this extent.
#[derive(Clone)]
pub struct BoundBlocks(Arc<BoundRegion>);
struct BoundRegion {
    _claim: Arc<super::pool::Claim>,
    info: BindingInfo,
    medium: LocalDiskRange,
    address: u64,
    bytes: u64,
}
impl BoundBlocks {
    #[must_use]
    pub fn info(&self) -> BindingInfo {
        self.0.info
    }
    #[must_use]
    pub fn capacity(&self) -> u64 {
        self.0.bytes
    }
    fn address(&self, off: u64, len: usize) -> io::Result<u64> {
        if off.checked_add(len as u64).map_or(true, |e| e > self.0.bytes) {
            return Err(invalid("I/O exceeds bound extent"));
        }
        Ok(self.0.address + off)
    }
    /// Reads complete aligned units from the pinned extent.
    /// # Errors
    /// Returns alignment, bounds or medium errors.
    pub fn read_at(&self, off: u64, bytes: &mut [u8]) -> io::Result<()> {
        self.0.medium.read_at(self.address(off, bytes.len())?, bytes)
    }
    /// Writes complete aligned units to the pinned extent.
    /// # Errors
    /// Returns alignment, bounds or medium errors.
    pub fn write_at(&self, off: u64, bytes: &[u8]) -> io::Result<()> {
        self.0.medium.write_at(self.address(off, bytes.len())?, bytes)
    }
    /// Persist preceding writes.
    /// # Errors
    /// Returns the medium's barrier error.
    pub fn sync(&self) -> io::Result<()> {
        self.0.medium.sync()
    }
}

struct Instance {
    owner: std::sync::Weak<()>,
    stream: Vec<u8>,
    archived: bool,
    desc: Descriptor,
    bindings: BTreeMap<u64, BoundBlocks>,
}

pub struct LocalVolume {
    arena: Arena,
    directories: [Descriptor; 2],
    instances: BTreeMap<(LocalStore, InstanceId), Instance>,
}

impl LocalVolume {
    /// Formats an explicitly supplied interval with empty WAL and Tree directories.
    /// # Errors
    /// Rejects invalid geometry, reused identity or incomplete persistence.
    pub fn format(medium: LocalDiskRange, uuid: [u8; 16], block_size: u64) -> io::Result<Self> {
        let empty = Descriptor::initial([0, 0], layout::WAL, Vec::new(), Vec::new()).payload();
        let pool = LocalBlockPool::initialize(medium, uuid, block_size, &empty)?;
        Self::load(pool)
    }
    /// Validates the complete directory graph before reconciling either slot
    /// or returning orphaned allocations to the pool.
    /// # Errors
    /// Fences inconsistent identities, graph references, geometry and I/O errors.
    pub fn open(medium: LocalDiskRange) -> io::Result<Self> {
        Self::load(LocalBlockPool::mount(medium, false)?)
    }

    /// Verify deployment identity and geometry before repairing any metadata.
    /// # Errors
    /// Returns an error if the interval identity, allocation unit or metadata do not verify.
    pub fn open_expected(medium: LocalDiskRange, uuid: [u8; 16], block_size: u64) -> io::Result<Self> {
        let pool = LocalBlockPool::mount(medium, false)?;
        if pool.uuid != uuid || pool.layout.block_size != block_size {
            return Err(corrupt("unexpected local volume identity or block size"));
        }
        Self::load(pool)
    }
    fn load(pool: LocalBlockPool) -> io::Result<Self> {
        let mut arena = Arena::new(pool);
        let mut instances = BTreeMap::new();
        let mut owners = BTreeSet::new();
        let mut roots = Vec::new();
        let mut data = BTreeMap::new();
        for kind in [LocalStore::Wal, LocalStore::Tree] {
            let k = kind.superblock();
            let slots = [arena.pool.layout.offset(k, 0), arena.pool.layout.offset(k, 1)];
            let root = Descriptor::mount(&arena, slots, k, vec![])?;
            if !root.state.is_empty() || root.stream.is_some() || root.stream_len != 0 {
                return Err(corrupt("unexpected directory state"));
            }
            for (key, row) in kind.directory().entries(&mut arena, root.root)? {
                let id = InstanceId::decode(&key)?;
                let entry = DirectoryEntry::decode(&row)?;
                if !entry.archived && !owners.insert((kind, id.store, id.group)) {
                    return Err(corrupt("two current instances of one local group"));
                }
                for slot in entry.slots {
                    arena.mark(slot)?;
                }
                let desc = Descriptor::mount(&arena, entry.slots, kind.descriptor(), key)?;
                let mut stream = Vec::new();
                for (start, part) in kind.stream().entries(&mut arena, desc.stream)? {
                    let at = u64::from_be_bytes(start.try_into().unwrap());
                    if at != stream.len() as u64
                        || part.is_empty()
                        || at
                            .checked_add(part.len() as u64)
                            .map_or(true, |e| e > desc.stream_len)
                    {
                        return Err(corrupt("hole or overlap in committed metadata stream"));
                    }
                    stream.extend(part);
                }
                if stream.len() as u64 != desc.stream_len {
                    return Err(corrupt("incomplete local metadata stream"));
                }
                let mut bindings = BTreeMap::new();
                for (key, bytes) in kind.bindings().entries(&mut arena, desc.root)? {
                    let b = BindingInfo::decode(&bytes)?;
                    if b.revision > desc.generation {
                        return Err(corrupt("binding is newer than its descriptor"));
                    }
                    let region = Self::region(&arena, b)?;
                    let first = b.extent.first;
                    let end = first + b.extent.blocks;
                    if data
                        .range(..end)
                        .next_back()
                        .is_some_and(|(_, existing)| *existing > first)
                    {
                        return Err(corrupt("overlapping live extent bindings"));
                    }
                    data.insert(first, end);
                    bindings.insert(u64::from_be_bytes(key.try_into().unwrap()), region);
                }
                instances.insert(
                    (kind, id),
                    Instance {
                        owner: std::sync::Weak::new(),
                        stream,
                        archived: entry.archived,
                        desc,
                        bindings,
                    },
                );
            }
            roots.push(root);
        }
        let mut bits = vec![0; arena.pool.layout.map_len];
        for b in 0..arena.pool.block_count() {
            let used = data.range(..=b).next_back().is_some_and(|(_, end)| *end > b);
            if used && arena.is_metadata(b) {
                return Err(corrupt("data extent overlaps a metadata page"));
            }
            if used || arena.is_metadata(b) {
                bits[(b / 8) as usize] |= 1 << (b % 8);
            }
        }
        for root in roots.iter().chain(instances.values().map(|i| &i.desc)) {
            root.write(&mut arena)?;
        }
        arena.reconcile(bits)?;
        arena.pool.repair_geometry()?;
        let directories = roots
            .try_into()
            .map_err(|_| corrupt("missing local directories"))?;
        Ok(Self {
            arena,
            directories,
            instances,
        })
    }

    fn region(arena: &Arena, info: BindingInfo) -> io::Result<BoundBlocks> {
        Ok(BoundBlocks(Arc::new(BoundRegion {
            _claim: arena.pool.claim.clone(),
            address: arena.pool.byte_offset(info.extent)?,
            bytes: info.extent.blocks * arena.pool.block_size(),
            medium: arena.pool.medium.clone(),
            info,
        })))
    }

    #[must_use]
    pub fn uuid(&self) -> [u8; 16] {
        self.arena.pool.uuid
    }
    #[must_use]
    pub fn block_size(&self) -> u64 {
        self.arena.pool.block_size()
    }
    #[must_use]
    pub fn alignment(&self) -> u32 {
        self.arena.pool.medium.alignment()
    }
    /// All current and archived local instances of the chosen kind.
    pub fn instances(&self, kind: LocalStore) -> impl Iterator<Item = (InstanceId, bool)> + '_ {
        self.instances
            .iter()
            .filter_map(move |(&(k, id), i)| (k == kind).then_some((id, i.archived)))
    }
    fn ready(&self) -> io::Result<()> {
        if self.arena.pool.failed {
            return Err(io::Error::other("local volume requires recovery"));
        }
        Ok(())
    }
    fn instance(&self, kind: LocalStore, id: InstanceId) -> io::Result<&Instance> {
        self.ready()?;
        self.instances
            .get(&(kind, id))
            .ok_or(io::ErrorKind::NotFound.into())
    }
    fn writable(&self, kind: LocalStore, id: InstanceId) -> io::Result<&Instance> {
        let i = self.instance(kind, id)?;
        if i.archived {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        Ok(i)
    }

    fn publish(
        &mut self,
        mut next: Descriptor,
        table: Table,
        key: &[u8],
        value: Option<&[u8]>,
    ) -> io::Result<Descriptor> {
        let mut changes = Changes::default();
        match table.change(&mut self.arena, next.root, key, value, &mut changes) {
            Ok(root) => next.root = root,
            Err(err) => {
                if !self.arena.pool.failed {
                    for p in changes.added {
                        self.arena.release_unit(p)?;
                    }
                }
                return Err(err);
            }
        }
        self.finish_publication(&next, changes)?;
        Ok(next)
    }

    fn finish_publication(&mut self, next: &Descriptor, changes: Changes) -> io::Result<()> {
        if !changes.added.is_empty() {
            if let Err(error) = self.arena.pool.medium.sync() {
                self.arena.pool.failed = true;
                return Err(error);
            }
        }
        next.write(&mut self.arena)?;
        for p in changes.retired {
            if let Err(error) = self.arena.release_unit(p) {
                self.arena.pool.failed = true;
                return Err(error);
            }
        }
        Ok(())
    }

    /// Creates an empty address table with caller-supplied persistent instance metadata.
    /// # Errors
    /// Refuses identity collisions and a different current instance for the same store/group.
    pub fn create_instance(&mut self, kind: LocalStore, id: InstanceId, state: &[u8]) -> io::Result<()> {
        self.create_with_data(kind, id, state, &[], 0)
    }

    /// Publishes the instance only after its initial logical blocks and descriptor
    /// have reached stable storage. An interrupted creation has no routable entry.
    /// # Errors
    /// Refuses existing identities, invalid initial data, exhausted space and failed barriers.
    pub fn create_with_data(
        &mut self,
        kind: LocalStore,
        id: InstanceId,
        state: &[u8],
        data: &[u8],
        created_ms: u64,
    ) -> io::Result<()> {
        self.ready()?;
        if data.len() as u64 % u64::from(self.alignment()) != 0 {
            return Err(invalid("unaligned initial data"));
        }
        if id.creation == [0; 16] || state.len() + layout::HEADER + 76 > self.arena.page_size() {
            return Err(invalid("invalid local instance identity or metadata size"));
        }
        if self
            .instances
            .keys()
            .any(|&(k, existing)| k == kind && existing == id)
            || self
                .instances(kind)
                .any(|(e, archived)| !archived && e.group == id.group && e.store == id.store)
        {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        let next = self.directories[kind.index()].next()?;
        let first = self.arena.reserve_unit(false)?;
        let second = match self.arena.reserve_unit(false) {
            Ok(p) => p,
            Err(e) => {
                self.arena.release_unit(first)?;
                return Err(e);
            }
        };
        let slots = [first, second];
        let desc = Descriptor::initial(slots, kind.descriptor(), id.encode(), state.to_vec());
        desc.write(&mut self.arena)?;
        let row = DirectoryEntry {
            slots,
            archived: false,
        }
        .encode();
        self.instances.insert(
            (kind, id),
            Instance {
                owner: std::sync::Weak::new(),
                stream: Vec::new(),
                archived: false,
                desc,
                bindings: BTreeMap::new(),
            },
        );
        // The entry is visible only under this exclusive borrow. On disk the
        // directory still has its old root until every initial write is durable.
        let prepared = (|| {
            for (key, chunk) in data
                .chunks(
                    usize::try_from(self.block_size())
                        .map_err(|_| invalid("pool block exceeds address space"))?,
                )
                .enumerate()
            {
                let block = self.allocate(kind, id, key as u64, 1, id.creation, created_ms)?;
                block.write_at(0, chunk)?;
            }
            if !data.is_empty() {
                self.arena.pool.medium.sync()?;
            }
            self.publish(next, kind.directory(), &id.encode(), Some(&row))
        })();
        match prepared {
            Ok(root) => self.directories[kind.index()] = root,
            Err(e) => {
                let staged = self
                    .instances
                    .remove(&(kind, id))
                    .ok_or_else(|| corrupt("local instance disappeared"))?;
                if !self.arena.pool.failed {
                    for addr in kind.bindings().pages(&self.arena, staged.desc.root)? {
                        self.arena.release_unit(addr)?;
                    }
                    for b in staged.bindings.into_values() {
                        self.arena.release_data(b.info().extent)?;
                    }
                    for addr in slots {
                        self.arena.release_unit(addr)?;
                    }
                }
                return Err(e);
            }
        }
        Ok(())
    }

    /// Obtains an aligned I/O handle to a current binding.
    /// # Errors
    /// A stale or archived identity cannot acquire a writable handle.
    pub fn binding(&self, kind: LocalStore, id: InstanceId, key: u64) -> io::Result<BoundBlocks> {
        self.writable(kind, id)?
            .bindings
            .get(&key)
            .cloned()
            .ok_or(io::ErrorKind::NotFound.into())
    }

    /// Allocates contiguous blocks and publishes both binding descriptors.
    /// # Errors
    /// Returns a conflict, insufficient contiguous capacity, or an I/O error.
    pub fn allocate(
        &mut self,
        kind: LocalStore,
        id: InstanceId,
        key: u64,
        blocks: u64,
        identity: [u8; 16],
        created_ms: u64,
    ) -> io::Result<BoundBlocks> {
        self.allocate_with_state(kind, id, key, blocks, identity, created_ms, None)
    }

    /// Publish address and upper-layer metadata in the same revision.
    /// # Errors
    /// As for allocation, including an oversized instance descriptor.
    #[allow(clippy::too_many_arguments)]
    pub fn allocate_with_state(
        &mut self,
        kind: LocalStore,
        id: InstanceId,
        key: u64,
        blocks: u64,
        identity: [u8; 16],
        created_ms: u64,
        state: Option<&[u8]>,
    ) -> io::Result<BoundBlocks> {
        let i = self.writable(kind, id)?;
        if i.bindings.contains_key(&key) {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        let mut next = i.desc.next()?;
        if let Some(state) = state {
            if state.len() + layout::HEADER + 76 > self.arena.page_size() {
                return Err(invalid("instance metadata too large"));
            }
            next.state = state.to_vec();
        }
        let extent = self.arena.allocate_data(blocks)?;
        let b = BindingInfo {
            extent,
            revision: next.generation,
            identity,
            created_ms,
        };
        let handle = Self::region(&self.arena, b)?;
        // Stale valid frames and commit records of the previous owner cannot
        // become valid input to a reader of a newly published binding.
        let chunk = self.arena.page_size().max(65536);
        let zeros = vec![0; chunk];
        let mut at = 0;
        while at < handle.capacity() {
            let n = usize::try_from(handle.capacity() - at)
                .unwrap_or(usize::MAX)
                .min(chunk);
            if let Err(e) = handle.write_at(at, &zeros[..n]) {
                self.arena.release_data(extent)?;
                return Err(e);
            }
            at += n as u64;
        }
        if let Err(e) = handle.sync() {
            self.arena.pool.failed = true;
            return Err(e);
        }
        let published = match self.publish(next, kind.bindings(), &key.to_be_bytes(), Some(&b.encode())) {
            Ok(d) => d,
            Err(e) => {
                if !self.arena.pool.failed {
                    self.arena.release_data(extent)?;
                }
                return Err(e);
            }
        };
        let i = self
            .instances
            .get_mut(&(kind, id))
            .ok_or_else(|| corrupt("local instance disappeared"))?;
        i.desc = published;
        i.bindings.insert(key, handle.clone());
        Ok(handle)
    }

    /// Removes the exact published binding after its callers have drained I/O.
    /// # Errors
    /// Refuses a newer binding, outstanding I/O handles, and uncertain commits.
    pub fn release(&mut self, kind: LocalStore, id: InstanceId, key: u64, revision: u64) -> io::Result<()> {
        let i = self.writable(kind, id)?;
        let r = i.bindings.get(&key).ok_or(io::ErrorKind::NotFound)?;
        if r.info().revision != revision {
            return Err(invalid("stale binding revision"));
        }
        if Arc::strong_count(&r.0) != 1 {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let extent = r.info().extent;
        let next = i.desc.next()?;
        let published = self.publish(next, kind.bindings(), &key.to_be_bytes(), None)?;
        let i = self
            .instances
            .get_mut(&(kind, id))
            .ok_or_else(|| corrupt("local instance disappeared"))?;
        i.bindings.remove(&key);
        i.desc = published;
        self.arena.release_data(extent)
    }

    /// Archives an instance, preserving all its data and address bindings.
    /// # Errors
    /// Refuses live I/O handles or an unknown identity.
    pub fn archive(&mut self, kind: LocalStore, id: InstanceId) -> io::Result<()> {
        let i = self.instance(kind, id)?;
        if i.archived {
            return Ok(());
        }
        if i.owner.strong_count() != 0 || i.bindings.values().any(|b| Arc::strong_count(&b.0) != 1) {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let row = DirectoryEntry {
            slots: i.desc.slots,
            archived: true,
        }
        .encode();
        let next = self.directories[kind.index()].next()?;
        self.directories[kind.index()] = self.publish(next, kind.directory(), &id.encode(), Some(&row))?;
        self.instances
            .get_mut(&(kind, id))
            .ok_or_else(|| corrupt("local instance disappeared"))?
            .archived = true;
        Ok(())
    }
}
