// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The unpublished WAL of an isolated replica. The host owns its writer
//! exclusively and keeps the replica out of serving and GC during repair.

use super::{replay::ReplayResult, IoBackend, RecordType, WALRecord, WalConfig, WalEngine};
use crate::paxos::roles::{PxLogEntry, PxProposalNumber, SlotIndex};
use crate::paxos::PxGroupId;
use std::{collections::BTreeSet, io, sync::Arc};

/// Reads the verified prefixes of every pipeline and writes only new segments.
/// An interrupted repair leaves the original missing seals discoverable.
pub struct SegmentRepairWal {
    group_id: PxGroupId,
    next_segment: u64,
    config: WalConfig,
    backend: Arc<IoBackend>,
    held: BTreeSet<(SlotIndex, PxProposalNumber)>,
    writer: Option<Arc<WalEngine>>,
}

impl SegmentRepairWal {
    /// Construct from the current scan while the host holds the replica offline.
    /// The first batch needing repair creates the replacement writer.
    ///
    /// # Errors
    /// Refuses a sealed journal, inconsistent group or exhausted segment space.
    pub fn from_replay(
        backend: Arc<IoBackend>,
        mut config: WalConfig,
        group_id: PxGroupId,
        replay: &ReplayResult,
    ) -> io::Result<Self> {
        if !replay.pending_entries.iter().any(|entry| entry.unsealed)
            || replay.records.iter().any(|r| r.group_id != group_id)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "WAL repair needs an isolated active segment",
            ));
        }
        let next_segment = replay
            .max_segment_id
            .checked_add(1)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "WAL segment id exhausted"))?;
        config.wal_skip_fsync = false;
        let held = replay
            .records
            .iter()
            .filter(|r| r.record_type == RecordType::Accepted)
            .map(|r| (r.slot, PxProposalNumber::new(r.term, r.ballot)))
            .collect();
        Ok(Self {
            group_id,
            next_segment,
            config,
            backend,
            held,
            writer: None,
        })
    }

    pub(crate) fn group_id(&self) -> PxGroupId {
        self.group_id
    }

    pub(crate) fn holds(&self, slot: SlotIndex, number: PxProposalNumber) -> bool {
        self.held.contains(&(slot, number))
    }

    pub(crate) async fn write_chosen(&mut self, entries: &[PxLogEntry]) -> io::Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        if self.writer.is_none() {
            self.writer = Some(
                WalEngine::create_with_next_segment_id(
                    self.backend.clone(),
                    self.config.clone(),
                    self.group_id,
                    self.next_segment,
                )
                .await?,
            );
        }
        let wal = self.writer.as_ref().expect("replacement writer opened");
        let records: Vec<_> = entries
            .iter()
            .map(|e| WALRecord::from_accepted(self.group_id, e))
            .collect();
        futures::future::try_join_all(records.iter().map(|r| wal.append(r))).await?;
        self.held.extend(entries.iter().map(|e| (e.slot, e.number())));
        Ok(())
    }
}
