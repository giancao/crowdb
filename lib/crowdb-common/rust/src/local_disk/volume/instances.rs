// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::{corrupt, invalid, BindingInfo, InstanceId, LocalStore, LocalVolume};
use std::{io, sync::Arc};

impl LocalVolume {
    /// Claim one writer across all page stores or WAL engines sharing this mount.
    /// # Errors
    /// Returns an error for an archived, unknown or already claimed instance.
    pub fn claim_writer(&mut self, kind: LocalStore, id: InstanceId) -> io::Result<Arc<()>> {
        self.writable(kind, id)?;
        let i = self
            .instances
            .get_mut(&(kind, id))
            .ok_or(io::ErrorKind::NotFound)?;
        if i.owner.strong_count() != 0 {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let owner = Arc::new(());
        i.owner = Arc::downgrade(&owner);
        Ok(owner)
    }
    /// Enumerate published bindings, including an explicitly named archive.
    /// # Errors
    /// Unknown instances or fenced volumes cannot be inspected.
    pub fn bindings(
        &self,
        kind: LocalStore,
        id: InstanceId,
    ) -> io::Result<impl Iterator<Item = (u64, BindingInfo)> + '_> {
        Ok(self
            .instance(kind, id)?
            .bindings
            .iter()
            .map(|(&key, b)| (key, b.info())))
    }

    /// Find a bound logical block without walking holes in a sparse store.
    /// # Errors
    /// Returns an error when the instance is unavailable.
    pub fn next_binding(&self, kind: LocalStore, id: InstanceId, start: u64) -> io::Result<Option<u64>> {
        Ok(self
            .writable(kind, id)?
            .bindings
            .range(start..)
            .next()
            .map(|(&k, _)| k))
    }
    /// Upper bound on logical blocks used by this instance.
    /// # Errors
    /// Returns an error when the instance is unavailable.
    pub fn last_binding(&self, kind: LocalStore, id: InstanceId) -> io::Result<Option<u64>> {
        Ok(self
            .writable(kind, id)?
            .bindings
            .last_key_value()
            .map(|(&k, _)| k))
    }
    /// Barrier over data writes issued to the interval.
    /// # Errors
    /// Returns any barrier or volume failure.
    pub fn sync(&self) -> io::Result<()> {
        self.ready()?;
        self.arena.pool.medium.sync()
    }

    /// Snapshot of the instance's persistent upper-layer metadata and revision.
    /// # Errors
    /// Returns an error for an unknown instance or fenced volume.
    pub fn state(&self, kind: LocalStore, id: InstanceId) -> io::Result<(u64, &[u8])> {
        let d = &self.instance(kind, id)?.desc;
        Ok((d.generation, &d.state))
    }

    /// Compare and publish upper-layer state while retaining the latest address table.
    /// # Errors
    /// Refuses a stale revision, archived owner, oversized state, or failed barrier.
    pub fn update_state(
        &mut self,
        kind: LocalStore,
        id: InstanceId,
        revision: u64,
        state: &[u8],
    ) -> io::Result<()> {
        let i = self.writable(kind, id)?;
        if i.desc.generation != revision {
            return Err(invalid("stale instance descriptor"));
        }
        if i.desc.state == state {
            return Ok(());
        }
        let mut next = i.desc.next()?;
        next.state = state.to_vec();
        next.write(&mut self.arena)?;
        self.instances
            .get_mut(&(kind, id))
            .ok_or_else(|| corrupt("local instance disappeared"))?
            .desc = next;
        Ok(())
    }

    /// Discard one explicitly archived incarnation after all its readers have drained.
    /// # Errors
    /// Current instances, pinned bindings and uncertain metadata commits cannot be removed.
    pub fn purge_archive(&mut self, kind: LocalStore, id: InstanceId) -> io::Result<()> {
        self.discard_instance(kind, id, true)
    }

    /// Remove the current incarnation named by a committed group deletion.
    /// # Errors
    /// Rejects pinned or archived instances and propagates any commit failure.
    pub fn discard_current(&mut self, kind: LocalStore, id: InstanceId) -> io::Result<()> {
        self.discard_instance(kind, id, false)
    }
    fn discard_instance(&mut self, kind: LocalStore, id: InstanceId, archive: bool) -> io::Result<()> {
        let i = self.instance(kind, id)?;
        if i.archived != archive {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        if i.owner.strong_count() != 0 || i.bindings.values().any(|b| Arc::strong_count(&b.0) != 1) {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let mut pages = kind.bindings().pages(&self.arena, i.desc.root)?;
        pages.extend(kind.stream().pages(&self.arena, i.desc.stream)?);
        let next = self.directories[kind.index()].next()?;
        self.directories[kind.index()] = self.publish(next, kind.directory(), &id.encode(), None)?;
        let retired = self
            .instances
            .remove(&(kind, id))
            .ok_or_else(|| corrupt("local instance disappeared"))?;
        for b in retired.bindings.into_values() {
            self.arena.release_data(b.info().extent)?;
        }
        for offset in pages.into_iter().chain(retired.desc.slots) {
            self.arena.release_unit(offset)?;
        }
        Ok(())
    }
}
