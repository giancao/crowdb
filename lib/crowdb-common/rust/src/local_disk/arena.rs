// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Metadata units inside the same allocation blocks used for WAL and Tree.
//! Only a verified reachable reference establishes the use of a unit on mount.

use super::layout::{corrupt, page, read, Page};
use super::{BlockExtent, LocalBlockPool};
use std::collections::{BTreeMap, BTreeSet};
use std::io;

/// A 64-bit binding key has at most sixteen radix levels. Deleting a leaf
/// rewrites at most its sixteen ancestors. The two descriptor slots are fixed.
const DELETE_UNITS: u64 = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Reference {
    pub offset: u64,
    pub crc: u32,
}

pub(super) struct Arena {
    pub pool: LocalBlockPool,
    units: BTreeMap<u64, BTreeSet<u64>>,
    free_blocks: u64,
}

impl Arena {
    pub fn new(pool: LocalBlockPool) -> Self {
        let free_blocks = (0..pool.block_count()).filter(|b| !pool.used(*b)).count() as u64;
        Self {
            pool,
            units: BTreeMap::new(),
            free_blocks,
        }
    }

    pub fn unit(&self) -> u64 {
        self.pool.layout.unit
    }

    pub fn page_size(&self) -> usize {
        self.pool.medium.alignment().max(4096) as usize
    }

    fn locate(&self, offset: u64) -> io::Result<(u64, u64)> {
        let local = offset
            .checked_sub(self.pool.layout.data)
            .ok_or_else(|| corrupt("metadata inside fixed headers"))?;
        let block = local / self.pool.block_size();
        if local % self.unit() != 0 || block >= self.pool.block_count() || !self.pool.used(block) {
            return Err(corrupt("metadata page outside allocated space"));
        }
        Ok((block, local % self.pool.block_size() / self.unit()))
    }

    pub fn mark(&mut self, offset: u64) -> io::Result<()> {
        let (block, slot) = self.locate(offset)?;
        if !self.units.entry(block).or_default().insert(slot) {
            return Err(corrupt("metadata unit referenced twice"));
        }
        Ok(())
    }

    fn free_units(&self) -> u64 {
        let per = self.pool.block_size() / self.unit();
        self.free_blocks * per
            + self
                .units
                .values()
                .map(|used| per - used.len() as u64)
                .sum::<u64>()
    }

    pub fn allocate_data(&mut self, count: u64) -> io::Result<BlockExtent> {
        let units = count
            .checked_mul(self.pool.block_size() / self.unit())
            .ok_or_else(super::no_space)?;
        if self.free_units().saturating_sub(units) < DELETE_UNITS {
            return Err(super::no_space());
        }
        let extent = self.pool.allocate(count)?;
        self.free_blocks -= count;
        Ok(extent)
    }

    pub fn release_data(&mut self, extent: BlockExtent) -> io::Result<()> {
        self.pool.release(extent)?;
        self.free_blocks += extent.blocks;
        Ok(())
    }

    pub fn reserve_unit(&mut self, deleting: bool) -> io::Result<u64> {
        if !deleting && self.free_units() <= DELETE_UNITS {
            return Err(super::no_space());
        }
        let per = self.pool.block_size() / self.unit();
        let available = self.units.iter().find_map(|(&block, used)| {
            ((used.len() as u64) < per).then(|| (block, (0..per).find(|slot| !used.contains(slot)).unwrap()))
        });
        let (block, slot) = if let Some(at) = available {
            at
        } else {
            let extent = self.pool.allocate(1)?;
            self.free_blocks -= 1;
            (extent.first, 0)
        };
        let offset = self.pool.layout.data + block * self.pool.block_size() + slot * self.unit();
        self.mark(offset)?;
        Ok(offset)
    }

    pub fn release_unit(&mut self, offset: u64) -> io::Result<()> {
        let (block, slot) = self.locate(offset)?;
        let used = self
            .units
            .get_mut(&block)
            .ok_or_else(|| corrupt("unknown metadata block"))?;
        if !used.remove(&slot) {
            return Err(corrupt("unknown metadata unit"));
        }
        if used.is_empty() {
            self.units.remove(&block);
            self.release_data(BlockExtent {
                first: block,
                blocks: 1,
            })?;
        }
        Ok(())
    }

    pub fn write(&self, offset: u64, kind: u32, generation: u64, payload: &[u8]) -> io::Result<Reference> {
        let bytes = page(kind, &self.pool.uuid, generation, payload, self.page_size())?;
        self.pool.medium.write_at(offset, &bytes)?;
        Ok(Reference {
            offset,
            crc: u32::from_le_bytes(bytes[44..48].try_into().unwrap()),
        })
    }

    pub fn read(&self, offset: u64, kind: u32) -> io::Result<Page> {
        let p = read(&self.pool.medium, offset, self.page_size(), kind)?;
        if p.uuid != self.pool.uuid {
            return Err(corrupt("metadata belongs to another interval"));
        }
        Ok(p)
    }

    pub fn immutable(&self, r: Reference, kind: u32) -> io::Result<Vec<u8>> {
        self.locate(r.offset)?;
        let page = self.read(r.offset, kind)?;
        if page.generation != 0 || page.crc != r.crc {
            return Err(corrupt("immutable page differs from parent reference"));
        }
        Ok(page.payload)
    }

    pub fn reconcile(&mut self, bits: Vec<u8>) -> io::Result<()> {
        let count = bits.iter().map(|b| u64::from(b.count_ones())).sum::<u64>();
        if self.pool.degraded_bitmap {
            self.pool.commit_bitmap(bits.clone())?;
            self.pool.commit_bitmap(bits)?;
            self.pool.degraded_bitmap = false;
        } else if self.pool.bits != bits {
            self.pool.commit_bitmap(bits)?;
        }
        self.free_blocks = self.pool.block_count() - count;
        Ok(())
    }

    pub fn is_metadata(&self, block: u64) -> bool {
        self.units.contains_key(&block)
    }
}
