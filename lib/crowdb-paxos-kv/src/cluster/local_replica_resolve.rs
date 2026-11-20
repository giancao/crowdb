// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The answering side of resolve: what this replica accepted, read only.
//! Nothing here promises, accepts or writes the journal.

use crate::cluster::local_replica::PxLocalReplica;
use crate::paxos::resolve::{PxResolveQueryReply, PxResolveSlot};
use crate::paxos::roles::{PxLogEntry, PxProposalNumber, SlotIndex};
use std::collections::BTreeMap;

/// Payload bytes one resolve fetch reply carries before it stops adding
/// entries. A reply always carries the first entry it holds.
pub const RESOLVE_FETCH_REPLY_BYTES: usize = 1024 * 1024;

impl PxLocalReplica {
    /// The accepted entries of `start_slot..=end_slot` in slot order, each
    /// with whether the journal holds its record. The journal is where the
    /// applied slots are read from: they leave the acceptor's memory once
    /// their record is written, and a restart does not load them.
    ///
    /// # Errors
    /// Returns the journal's read error: the range cannot be answered.
    pub async fn accepted_history(
        &self,
        start_slot: SlotIndex,
        end_slot: SlotIndex,
    ) -> std::io::Result<Vec<(PxLogEntry, bool)>> {
        let held = self.acceptor.accepted_range_with_durability(start_slot, end_slot);
        // Read after the walk: a slot cleared during it is at or below this.
        let applied = self.contiguous_applied().min(end_slot);
        let first = start_slot.max(self.acceptor.trim_slot());
        let Some(wal) = self.wal.as_ref().filter(|_| first <= applied) else {
            return Ok(held);
        };
        let journal = wal.read_slot_range(first, applied).await?;
        let mut merged: BTreeMap<SlotIndex, (PxLogEntry, bool)> = held
            .into_iter()
            .map(|(entry, durable)| (entry.slot, (entry, durable)))
            .collect();
        for (slot, journal) in journal.slots {
            let Some(entry) = journal.accepted else {
                continue;
            };
            // What the journal holds is what a restart would find.
            let newer = merged
                .get(&slot)
                .map_or(true, |(held, durable)| !durable || entry.number() > held.number());
            if newer {
                merged.insert(slot, (entry, true));
            }
        }
        Ok(merged.into_values().collect())
    }

    /// Applied slots whose record the journal holds leave the acceptor's
    /// memory. A replica without a journal keeps them: memory is all it has.
    pub(crate) fn clear_applied_history(&self) {
        if self.wal.is_some() {
            self.acceptor.clear_applied(self.contiguous_applied());
        }
    }

    /// The accepted proposals of `start_slot..=end_slot` and this replica's
    /// applied and trim positions.
    ///
    /// # Errors
    /// Returns the journal's read error: the range cannot be answered.
    pub async fn answer_resolve_query(
        &self,
        start_slot: SlotIndex,
        end_slot: SlotIndex,
    ) -> std::io::Result<PxResolveQueryReply> {
        let history = self.accepted_history(start_slot, end_slot).await?;
        Ok(self.resolve_reply_of(&history))
    }

    /// The query reply that reports `history`, read by
    /// [`Self::accepted_history`].
    #[must_use]
    pub fn resolve_reply_of(&self, history: &[(PxLogEntry, bool)]) -> PxResolveQueryReply {
        let slots = history
            .iter()
            .map(|(entry, durable)| PxResolveSlot {
                slot: entry.slot,
                number: entry.number(),
                durable: *durable,
            })
            .collect();
        // Read after the history: a slot trimmed during it is below this
        // trim position, so its absence is not read as "holds nothing".
        let trim_slot = self.acceptor.trim_slot();
        PxResolveQueryReply {
            contiguous_applied: self.contiguous_applied(),
            trim_slot,
            highest_accepted_slot: self.acceptor.accepted_log_tip().map_or(0, |(_, slot)| slot),
            slots,
            journal_bytes: 0,
        }
    }

    /// Bytes of journal this replica holds in segments that may carry slots
    /// at or above `first`. A replica without a journal holds none.
    ///
    /// # Errors
    /// Returns the journal's error when its segment metadata cannot be read.
    pub async fn journal_bytes_from(&self, first: SlotIndex) -> std::io::Result<u64> {
        match self.wal.as_ref() {
            Some(wal) => wal.journal_bytes_from(first).await,
            None => Ok(0),
        }
    }

    /// The entries among `wanted` that this replica holds with the same
    /// number, in request order, up to the reply size limit.
    ///
    /// # Errors
    /// Returns the journal's read error: the entries cannot be given.
    pub async fn answer_resolve_fetch(
        &self,
        wanted: &[(SlotIndex, PxProposalNumber)],
    ) -> std::io::Result<Vec<PxLogEntry>> {
        let (Some(first), Some(last)) = (
            wanted.iter().map(|(slot, _)| *slot).min(),
            wanted.iter().map(|(slot, _)| *slot).max(),
        ) else {
            return Ok(Vec::new());
        };
        let held: BTreeMap<SlotIndex, PxLogEntry> = self
            .accepted_history(first, last)
            .await?
            .into_iter()
            .map(|(entry, _)| (entry.slot, entry))
            .collect();
        let mut entries = Vec::new();
        let mut bytes = 0usize;
        for (slot, number) in wanted {
            let Some(entry) = held.get(slot) else {
                continue;
            };
            if entry.number() != *number {
                continue;
            }
            bytes += entry.payload.len();
            entries.push(entry.clone());
            if bytes >= RESOLVE_FETCH_REPLY_BYTES {
                break;
            }
        }
        Ok(entries)
    }
}
