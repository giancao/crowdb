// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::layout::{self, corrupt, page, read, Layout, Page, BITMAP, GEOMETRY, TREE, WAL};
use super::{invalid, LocalDiskRange};
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

pub(super) struct Claim(Arc<AtomicBool>);

impl Claim {
    fn take(medium: &LocalDiskRange) -> io::Result<Self> {
        if !medium.writable {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        medium
            .allocator_claim
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| io::Error::from(io::ErrorKind::WouldBlock))?;
        Ok(Self(medium.allocator_claim.clone()))
    }
}
impl Drop for Claim {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

/// A contiguous extent within this interval, counted in allocation blocks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockExtent {
    pub first: u64,
    pub blocks: u64,
}

/// Single allocator for all WAL and Tree bindings in a local interval.
/// Metadata commits take exclusive access; I/O inside an allocated extent
/// uses the shared interval handle and does not modify the bitmap.
pub struct LocalBlockPool {
    pub(super) medium: LocalDiskRange,
    pub(super) uuid: [u8; 16],
    pub(super) layout: Layout,
    generation: u64,
    pub(super) bits: Vec<u8>,
    pub(super) failed: bool,
    pub(super) claim: Arc<Claim>,
    pub(super) degraded_bitmap: bool,
    pub(super) missing_geometry: Option<u64>,
}

impl LocalBlockPool {
    /// Explicitly initializes an interval. Zero references are published
    /// before either geometry slot announces the new format identity.
    /// # Errors
    /// Returns invalid geometry or a failed metadata write or barrier.
    pub fn format(medium: LocalDiskRange, uuid: [u8; 16], block_size: u64) -> io::Result<Self> {
        Self::initialize(medium, uuid, block_size, &[])
    }

    pub(super) fn initialize(
        medium: LocalDiskRange,
        uuid: [u8; 16],
        block_size: u64,
        root: &[u8],
    ) -> io::Result<Self> {
        let claim = Claim::take(&medium)?;
        if uuid == [0; 16] {
            return Err(invalid("format identity must be nonzero"));
        }
        let layout = Layout::new(&medium, block_size)?;
        let bits = vec![0; layout.map_len];
        let size = medium.alignment().max(4096) as usize;
        // Never reset an existing identity: its old data might have been
        // published under exactly this geometry and directory generation.
        for slot in 0..2 {
            match read(&medium, layout.offset(GEOMETRY, slot), size, GEOMETRY) {
                Ok(header) if header.uuid == uuid => return Err(invalid("format identity already exists")),
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::InvalidData => {}
                Err(error) => return Err(error),
            }
        }
        for kind in [WAL, TREE] {
            let empty = page(kind, &uuid, 0, root, size)?;
            for slot in 0..2 {
                medium.write_at(layout.offset(kind, slot), &empty)?;
            }
        }
        for slot in 0..2 {
            let empty = page(BITMAP, &uuid, slot, &bits, layout.map_slot)?;
            medium.write_at(layout.offset(BITMAP, slot), &empty)?;
        }
        medium.sync()?;
        let header = page(GEOMETRY, &uuid, 0, &layout.geometry(&medium), size)?;
        for slot in 0..2 {
            medium.write_at(layout.offset(GEOMETRY, slot), &header)?;
        }
        medium.sync()?;
        Ok(Self {
            medium,
            uuid,
            layout,
            generation: 1,
            bits,
            failed: false,
            claim: Arc::new(claim),
            degraded_bitmap: false,
            missing_geometry: None,
        })
    }

    /// Opens a fully verifiable metadata pair. A degraded bitmap needs a
    /// complete walk of both upper-level directories before any new allocation.
    /// # Errors
    /// Rejects mixed identities, mismatched geometry, or unverified generations.
    pub fn open(medium: LocalDiskRange) -> io::Result<Self> {
        Self::mount(medium, true)
    }

    pub(super) fn mount(medium: LocalDiskRange, require_empty: bool) -> io::Result<Self> {
        let claim = Claim::take(&medium)?;
        let size = medium.alignment().max(4096) as usize;
        let one = layout::candidate(&medium, 0, size)?;
        let two = layout::candidate(&medium, size as u64, size)?;
        let (header, missing_geometry) = match (one, two) {
            (Some(a), Some(b))
                if a.kind == b.kind
                    && a.uuid == b.uuid
                    && a.generation == b.generation
                    && a.payload == b.payload =>
            {
                (a, None)
            }
            (Some(a), None) if !require_empty => (a, Some(size as u64)),
            (None, Some(b)) if !require_empty => (b, Some(0)),
            _ => return Err(corrupt("interval descriptors disagree")),
        };
        if header.kind != GEOMETRY || header.generation != 0 || header.payload.len() != 56 {
            return Err(corrupt("invalid geometry descriptor"));
        }
        let uuid = header.uuid;
        let layout = Layout::new(&medium, layout::word(&header.payload, 24))?;
        if layout.geometry(&medium) != header.payload {
            return Err(corrupt("disk interval differs from its recorded geometry"));
        }
        if require_empty {
            for kind in [WAL, TREE] {
                for slot in 0..2 {
                    let root = read(&medium, layout.offset(kind, slot), size, kind)?;
                    if root.uuid != uuid || root.generation != 0 || !root.payload.is_empty() {
                        return Err(corrupt("unverified local directory root"));
                    }
                }
            }
        }
        let bitmap = |slot| -> io::Result<Option<Page>> {
            let Some(map) = layout::candidate(&medium, layout.offset(BITMAP, slot), layout.map_slot)? else {
                return Ok(None);
            };
            if map.kind != BITMAP
                || map.uuid != uuid
                || map.payload.len() != layout.map_len
                || map.generation % 2 != slot
            {
                return Err(corrupt("invalid bitmap shape, identity or generation"));
            }
            let remainder = layout.count % 8;
            if remainder > 0 && map.payload[layout.map_len - 1] >> remainder != 0 {
                return Err(corrupt("bitmap references a block beyond the interval"));
            }
            Ok(Some(map))
        };
        let (latest, degraded_bitmap) = match (bitmap(0)?, bitmap(1)?) {
            (Some(a), Some(b)) if a.generation.abs_diff(b.generation) == 1 => {
                (if a.generation > b.generation { a } else { b }, false)
            }
            (Some(a), None) | (None, Some(a)) if !require_empty => (a, true),
            _ => return Err(corrupt("no verifiable bitmap generation pair")),
        };
        let bits = if degraded_bitmap {
            // Do not use the older free bits to reject a newer live directory
            // reference. Nothing can allocate until the entire graph has been
            // validated and both bitmap slots have been reestablished.
            vec![0xff; layout.map_len]
        } else {
            let encoded = page(BITMAP, &uuid, latest.generation, &latest.payload, layout.map_slot)?;
            medium.write_at(layout.offset(BITMAP, latest.generation % 2), &encoded)?;
            medium.sync()?;
            latest.payload
        };
        Ok(Self {
            medium,
            uuid,
            layout,
            generation: latest.generation,
            bits,
            failed: false,
            claim: Arc::new(claim),
            degraded_bitmap,
            missing_geometry,
        })
    }

    #[must_use]
    pub fn block_count(&self) -> u64 {
        self.layout.count
    }

    #[must_use]
    pub fn block_size(&self) -> u64 {
        self.layout.block_size
    }

    pub(super) fn used(&self, block: u64) -> bool {
        self.bits[(block / 8) as usize] & (1 << (block % 8)) != 0
    }

    /// Allocates a single contiguous extent, committing only its bitmap.
    /// # Errors
    /// Reports insufficient contiguous space or a failed metadata commit.
    pub fn allocate(&mut self, blocks: u64) -> io::Result<BlockExtent> {
        self.available()?;
        if blocks == 0 {
            return Err(invalid("cannot allocate zero blocks"));
        }
        let mut free = 0;
        for block in 0..self.layout.count {
            free = if self.used(block) { 0 } else { free + 1 };
            if free == blocks {
                let extent = BlockExtent {
                    first: block + 1 - blocks,
                    blocks,
                };
                self.commit(extent, true)?;
                return Ok(extent);
            }
        }
        Err(super::no_space())
    }

    /// Returns an extent after the caller has durably removed its WAL/Tree
    /// references and drained readers and pending writes to the extent.
    /// # Errors
    /// Rejects out-of-range, unallocated, and partially free extents.
    pub fn release(&mut self, extent: BlockExtent) -> io::Result<()> {
        self.available()?;
        self.byte_offset(extent)?;
        self.commit(extent, false)
    }

    /// Validates the extent and translates its start for I/O on the shared medium.
    /// # Errors
    /// Returns an error if any requested block is outside the allocated set.
    pub fn byte_offset(&self, extent: BlockExtent) -> io::Result<u64> {
        self.available()?;
        let end = extent
            .first
            .checked_add(extent.blocks)
            .ok_or_else(|| invalid("extent overflow"))?;
        if extent.blocks == 0 || end > self.layout.count || !(extent.first..end).all(|block| self.used(block))
        {
            return Err(invalid("extent is not allocated"));
        }
        Ok(self.layout.data + extent.first * self.layout.block_size)
    }

    fn available(&self) -> io::Result<()> {
        if self.failed {
            return Err(io::Error::other("uncertain bitmap commit; allocation is fenced"));
        }
        Ok(())
    }

    fn commit(&mut self, extent: BlockExtent, used: bool) -> io::Result<()> {
        let mut next = self.bits.clone();
        for block in extent.first..extent.first + extent.blocks {
            let bit = 1 << (block % 8);
            let part = &mut next[(block / 8) as usize];
            if used {
                *part |= bit;
            } else {
                *part &= !bit;
            }
        }
        self.commit_bitmap(next)
    }

    pub(super) fn repair_geometry(&mut self) -> io::Result<()> {
        if let Some(off) = self.missing_geometry.take() {
            let bytes = page(
                GEOMETRY,
                &self.uuid,
                0,
                &self.layout.geometry(&self.medium),
                self.medium.alignment().max(4096) as usize,
            )?;
            self.medium.write_at(off, &bytes)?;
            self.medium.sync()?;
        }
        Ok(())
    }

    pub(super) fn commit_bitmap(&mut self, next: Vec<u8>) -> io::Result<()> {
        if next.len() != self.layout.map_len {
            return Err(invalid("wrong allocation bitmap length"));
        }
        let generation = self
            .generation
            .checked_add(1)
            .ok_or_else(|| invalid("bitmap generation exhausted"))?;
        let bytes = page(BITMAP, &self.uuid, generation, &next, self.layout.map_slot)?;
        self.failed = true;
        self.medium
            .write_at(self.layout.offset(BITMAP, generation % 2), &bytes)?;
        self.medium.sync()?;
        self.generation = generation;
        self.bits = next;
        self.failed = false;
        Ok(())
    }
}
