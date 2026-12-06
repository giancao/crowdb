// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The two copies of a directory or instance descriptor agree before an
//! update returns. A mount validates the newer tree before repairing its peer.

use super::{
    arena::Arena,
    layout::{self, corrupt},
    radix::{get_ref, put_ref},
    Reference,
};
use std::io;

#[derive(Clone, Debug)]
pub(super) struct Descriptor {
    pub slots: [u64; 2],
    pub kind: u32,
    pub generation: u64,
    pub root: Option<Reference>,
    pub stream: Option<Reference>,
    pub stream_len: u64,
    pub identity: Vec<u8>,
    pub state: Vec<u8>,
}

impl Descriptor {
    pub fn initial(slots: [u64; 2], kind: u32, identity: Vec<u8>, state: Vec<u8>) -> Self {
        Self {
            slots,
            kind,
            generation: 0,
            root: None,
            stream: None,
            stream_len: 0,
            identity,
            state,
        }
    }

    // Distinguish an interval from an empty unmanaged allocator. Mutable
    // descriptors carry the identity expected by their immutable parent.
    pub fn payload(&self) -> Vec<u8> {
        let mut bytes = b"VOL1".to_vec();
        bytes.extend(&self.identity);
        put_ref(&mut bytes, self.root);
        put_ref(&mut bytes, self.stream);
        bytes.extend(self.stream_len.to_le_bytes());
        bytes.extend(&self.state);
        bytes
    }

    pub fn mount(arena: &Arena, slots: [u64; 2], kind: u32, identity: Vec<u8>) -> io::Result<Self> {
        let mut good = Vec::with_capacity(2);
        for (index, offset) in slots.into_iter().enumerate() {
            // A torn page may be recovered from its other copy. A valid
            // page of another interval, kind, or instance is a crossed binding.
            let Some(p) = layout::candidate(&arena.pool.medium, offset, arena.page_size())? else {
                continue;
            };
            if p.uuid != arena.pool.uuid
                || p.kind != kind
                || !p.payload.starts_with(b"VOL1")
                || p.payload.get(4..4 + identity.len()) != Some(identity.as_slice())
                || p.payload.len() < 36 + identity.len()
            {
                return Err(corrupt("crossed directory or instance descriptor"));
            }
            good.push((index, p));
        }
        good.sort_unstable_by_key(|(_, p)| p.generation);
        let (latest, last) = good
            .pop()
            .ok_or_else(|| corrupt("both directory or instance descriptors are invalid"))?;
        if good.first().is_some_and(|(_, prev)| {
            last.generation - prev.generation > 1
                || (last.generation == prev.generation && last.payload != prev.payload)
        }) {
            return Err(corrupt("inconsistent descriptor revisions"));
        }
        let at = 4 + identity.len();
        Ok(Self {
            slots: [slots[1 - latest], slots[latest]],
            kind,
            generation: last.generation,
            root: get_ref(&last.payload[at..at + 12])?,
            identity,
            stream: get_ref(&last.payload[at + 12..at + 24])?,
            stream_len: layout::word(&last.payload, at + 24),
            state: last.payload[at + 32..].to_vec(),
        })
    }

    pub fn write(&self, arena: &mut Arena) -> io::Result<()> {
        let payload = self.payload();
        // Encode before issuing either write. After any uncertain write the
        // next writable mount reconciles the full graph before reuse.
        let image = layout::page(
            self.kind,
            &arena.pool.uuid,
            self.generation,
            &payload,
            arena.page_size(),
        )?;
        arena.pool.failed = true;
        for offset in self.slots {
            arena.pool.medium.write_at(offset, &image)?;
            arena.pool.medium.sync()?;
        }
        arena.pool.failed = false;
        Ok(())
    }

    pub fn next(&self) -> io::Result<Self> {
        let mut next = self.clone();
        next.generation = next
            .generation
            .checked_add(1)
            .ok_or_else(|| corrupt("descriptor revision exhausted"))?;
        Ok(next)
    }
}
