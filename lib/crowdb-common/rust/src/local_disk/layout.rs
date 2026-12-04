// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Fixed metadata positions relative to the deployed interval.

use super::{invalid, LocalDiskRange};
use crate::ec_isal::crc32c_update;
use std::io;

pub(super) const HEADER: usize = 48;
const MAGIC: &[u8; 8] = b"CRDBPOOL";
const VERSION: u32 = 1;
pub(super) const GEOMETRY: u32 = 1;
pub(super) const WAL: u32 = 2;
pub(super) const TREE: u32 = 3;
pub(super) const BITMAP: u32 = 4;

pub(super) fn corrupt(detail: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, detail)
}

pub(super) fn word(bytes: &[u8], index: usize) -> u64 {
    u64::from_le_bytes(bytes[index..index + 8].try_into().unwrap())
}

pub(super) struct Layout {
    pub unit: u64,
    pub block_size: u64,
    pub map_len: usize,
    pub map_slot: usize,
    pub data: u64,
    pub count: u64,
}

impl Layout {
    pub fn new(medium: &LocalDiskRange, block_size: u64) -> io::Result<Self> {
        let unit = u64::from(medium.alignment()).max(4096);
        if !block_size.is_power_of_two() || block_size < unit {
            return Err(invalid("allocation blocks must contain a whole metadata unit"));
        }
        let capacity = medium.capacity();
        let maximum_bits = capacity / block_size;
        let map_slot = (maximum_bits.div_ceil(8) + HEADER as u64).div_ceil(unit) * unit;
        let data = (6 * unit + 2 * map_slot).next_multiple_of(unit);
        let count = capacity.saturating_sub(data) / block_size;
        if count.div_ceil(8) > u64::from(u32::MAX) {
            return Err(invalid("bitmap exceeds the metadata format limit"));
        }
        if count == 0 {
            return Err(invalid("interval cannot hold metadata and an allocation block"));
        }
        Ok(Self {
            unit,
            block_size,
            map_len: usize::try_from(count.div_ceil(8))
                .map_err(|_| invalid("bitmap exceeds address space"))?,
            map_slot: usize::try_from(map_slot).map_err(|_| invalid("bitmap slot exceeds address space"))?,
            data,
            count,
        })
    }

    pub fn offset(&self, kind: u32, slot: u64) -> u64 {
        if kind == BITMAP {
            6 * self.unit + slot * self.map_slot as u64
        } else {
            (2 * u64::from(kind - 1) + slot) * self.unit
        }
    }

    pub fn geometry(&self, range: &LocalDiskRange) -> Vec<u8> {
        [
            range.start,
            range.length,
            u64::from(range.alignment),
            self.block_size,
            self.data,
            self.count,
            self.map_slot as u64,
        ]
        .into_iter()
        .flat_map(u64::to_le_bytes)
        .collect()
    }
}

// Version, type, identity, generation, length and padding all participate in
// the CRC. An address from a different interval or type cannot pass validation.
pub(super) fn page(
    kind: u32,
    uuid: &[u8; 16],
    generation: u64,
    payload: &[u8],
    len: usize,
) -> io::Result<Vec<u8>> {
    if payload.len() > len.saturating_sub(HEADER) {
        return Err(invalid("metadata payload exceeds its slot"));
    }
    let payload_len = u32::try_from(payload.len()).map_err(|_| invalid("metadata length exhausted"))?;
    let mut bytes = vec![0; len];
    bytes[..8].copy_from_slice(MAGIC);
    bytes[8..12].copy_from_slice(&VERSION.to_le_bytes());
    bytes[12..16].copy_from_slice(&kind.to_le_bytes());
    bytes[16..32].copy_from_slice(uuid);
    bytes[32..40].copy_from_slice(&generation.to_le_bytes());
    bytes[40..44].copy_from_slice(&payload_len.to_le_bytes());
    bytes[HEADER..HEADER + payload.len()].copy_from_slice(payload);
    let crc = crc32c_update(0, &bytes);
    bytes[44..48].copy_from_slice(&crc.to_le_bytes());
    Ok(bytes)
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Page {
    pub kind: u32,
    pub crc: u32,
    pub uuid: [u8; 16],
    pub generation: u64,
    pub payload: Vec<u8>,
}

pub(super) fn read(medium: &LocalDiskRange, offset: u64, len: usize, kind: u32) -> io::Result<Page> {
    candidate(medium, offset, len)?
        .filter(|p| p.kind == kind)
        .ok_or_else(|| corrupt("invalid local metadata page"))
}

pub(super) fn candidate(medium: &LocalDiskRange, offset: u64, len: usize) -> io::Result<Option<Page>> {
    let mut bytes = vec![0; len];
    medium.read_at(offset, &mut bytes)?;
    if bytes.iter().all(|&b| b == 0) {
        return Ok(None);
    }
    let expected = u32::from_le_bytes(bytes[44..48].try_into().unwrap());
    bytes[44..48].fill(0);
    let payload_len = u32::from_le_bytes(bytes[40..44].try_into().unwrap()) as usize;
    let uuid: [u8; 16] = bytes[16..32].try_into().unwrap();
    if crc32c_update(0, &bytes) != expected {
        return Ok(None);
    }
    if &bytes[..8] != MAGIC
        || bytes[8..12] != VERSION.to_le_bytes()
        || uuid == [0; 16]
        || payload_len > len - HEADER
    {
        return Err(corrupt("unsupported or crossed local metadata format"));
    }
    Ok(Some(Page {
        kind: u32::from_le_bytes(bytes[12..16].try_into().unwrap()),
        crc: expected,
        uuid,
        generation: word(&bytes, 32),
        payload: bytes[HEADER..HEADER + payload_len].to_vec(),
    }))
}
