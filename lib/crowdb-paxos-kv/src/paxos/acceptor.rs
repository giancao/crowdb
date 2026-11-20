// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Acceptor state machine for one consensus group.
//!
//! Implements P1 M1 consensus logic. Holds per-slot promised and accepted
//! state in a lock-free ordered map with retained entries during reclamation.
//!
//! Invariants enforced:
//! - **C2 — Proposal number monotonic per slot.** `prepare`/`accept` reject any
//!   proposal number strictly lower than the slot's current promise; accepts
//!   of an equal number are idempotent. A number is `(term, ballot)`, see
//!   [`PxProposalNumber`].

use crate::paxos::roles::{
    Acceptor, PxAcceptReply, PxBallot, PxLogEntry, PxPrepareReply, PxProposalNumber, SlotIndex,
};
use crate::paxos::slot_node::{PxSlotNode, PxSlotState};
use crate::paxos::PxTerm;
use crossbeam_skiplist::{map::Entry, SkipMap};
use std::ops::Bound;
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug, PartialEq, Eq)]
enum PxAcceptResult {
    Accepted { slot: SlotIndex, ballot: PxBallot },
    Rejected(PxProposalNumber),
}

/// The slot was trimmed: nothing is promised there any more.
const TRIMMED: PxBallot = PxBallot::new(0, 0);

#[derive(Default)]
pub struct PxAcceptor {
    slots: SkipMap<SlotIndex, PxSlotNode>,
    trim_slot: AtomicU64,
    /// Highest slot index ever opened on this acceptor via `prepare` or
    /// `accept`. Used as the bulk-Phase-1 ceiling input so a new leader
    /// can re-Prepare every slot a previous leader may have touched here,
    /// even ones whose values were never chosen.
    highest_seen_slot: AtomicU64,
    /// Highest slot an entry was accepted at (monotonic). The log tip is
    /// read from the entry there, so trim and reclaim leave that entry in
    /// place even where the slot is applied or below the trim point.
    highest_accepted_slot: AtomicU64,
    /// Slots at or below this are applied by the replica (monotonic). Their
    /// entries leave memory once the journal holds their record: the journal
    /// is where an applied slot's history is read from.
    applied_floor: AtomicU64,
    /// Slots below this were visited by a clearing pass.
    clear_cursor: AtomicU64,
}

impl PxAcceptor {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Highest slot ever opened (monotonic). `SeqCst` here and in the bump:
    /// a vote reads it after publishing its term, see
    /// `PxLocalReplica::publish_term`.
    #[must_use]
    pub fn highest_seen_slot(&self) -> SlotIndex {
        self.highest_seen_slot.load(Ordering::SeqCst)
    }

    /// Term and slot of the accepted entry at the highest accepted slot.
    /// Both come from that one entry; it stays below the trim point too.
    #[must_use]
    pub fn accepted_log_tip(&self) -> Option<(PxTerm, SlotIndex)> {
        let mut slot = self.highest_accepted_slot.load(Ordering::Acquire);
        while slot != 0 {
            let tip = self.slots.get(&slot).and_then(|node| {
                node.value()
                    .state()?
                    .accepted()
                    .map(|entry| (entry.term, entry.slot))
            });
            if tip.is_some() {
                return tip;
            }
            // The highest accepted slot moved on and reclaim took the entry
            // that was read for: read again.
            let latest = self.highest_accepted_slot.load(Ordering::Acquire);
            if latest == slot {
                return None;
            }
            slot = latest;
        }
        None
    }

    /// Slot-ordered iteration over accepted entries in
    /// `[start_slot, end_slot_exclusive)`. Yields `(slot, PxLogEntry)`
    /// clones for slots that have an accepted value; gaps (slots with no
    /// accepted entry, or slots below the trim point) are skipped. Used
    /// by `JournalScan` (diskdb R73 strategy 2 replay).
    ///
    /// Lock-free and safe under concurrent writers: each yielded entry
    /// is a clone taken while retaining the map entry.
    pub fn accepted_iter_range(
        &self,
        start_slot: SlotIndex,
        end_slot_exclusive: SlotIndex,
    ) -> Vec<(SlotIndex, PxLogEntry)> {
        let start = start_slot.max(self.trim_slot());
        if start >= end_slot_exclusive {
            return Vec::new();
        }
        // crossbeam-skiplist 0.1.3's range iterator retains previously visited
        // nodes. Walk RAII entries so scans cannot pin reclaimed payloads.
        let mut cursor = self.slots.lower_bound(Bound::Included(&start));
        let mut entries = Vec::new();
        while let Some(node) = cursor {
            if *node.key() >= end_slot_exclusive {
                break;
            }
            if let Some(entry) = node.value().state().and_then(PxSlotState::accepted) {
                entries.push((*node.key(), entry.clone()));
            }
            cursor = node.next();
        }
        entries
    }

    /// The accepted entries of `start_slot..=end_slot` in slot order, each
    /// with whether the journal holds its record. Slots below the trim point
    /// are skipped.
    #[must_use]
    pub fn accepted_range_with_durability(
        &self,
        start_slot: SlotIndex,
        end_slot: SlotIndex,
    ) -> Vec<(PxLogEntry, bool)> {
        let start = start_slot.max(self.trim_slot());
        let mut cursor = self.slots.lower_bound(Bound::Included(&start));
        let mut entries = Vec::new();
        while let Some(node) = cursor {
            if *node.key() > end_slot {
                break;
            }
            if let Some(state) = node.value().state() {
                if let Some(entry) = state.accepted() {
                    entries.push((entry.clone(), state.accepted_is_durable()));
                }
            }
            cursor = node.next();
        }
        entries
    }

    /// Current trim slot — slots below this have been GC'd and are no
    /// longer readable. `JournalScan` returns `KV_ERROR_JOURNAL_SCAN_GC_GAP`
    /// when `min_slot < trim_slot`.
    #[must_use]
    pub fn trim_slot(&self) -> SlotIndex {
        self.trim_slot.load(Ordering::Acquire)
    }

    #[must_use]
    pub fn retained_slots(&self) -> usize {
        self.slots.len()
    }

    /// The journal holds the Accepted record of the proposal `number` at
    /// `slot`. Called once the record's write completed, or at once on a
    /// replica that keeps no journal.
    pub fn mark_accepted_durable(&self, slot: SlotIndex, number: PxProposalNumber) {
        if let Some(node) = self.slots.get(&slot) {
            node.value().mark_durable(number);
        }
        // An applied slot that waited for its record.
        if slot <= self.applied_floor.load(Ordering::Acquire) {
            self.clear_slot(slot);
        }
    }

    /// The replica has applied every slot through `applied` and keeps a
    /// journal: remove from memory the entries of those slots whose record
    /// the journal holds, and the slots that hold a promise only. An entry
    /// whose record is not written yet stays until it is; one that is never
    /// written stays for trim and reclaim. The entry of the highest accepted
    /// slot stays for the log tip. Returns how many slots were removed.
    pub fn clear_applied(&self, applied: SlotIndex) -> usize {
        self.applied_floor.fetch_max(applied, Ordering::AcqRel);
        let tip = self.highest_accepted_slot.load(Ordering::Acquire);
        let from = self.clear_cursor.load(Ordering::Acquire);
        let mut cursor = self.slots.lower_bound(Bound::Included(&from));
        let mut removed = 0;
        while let Some(node) = cursor {
            if *node.key() > applied {
                break;
            }
            cursor = node.next();
            if *node.key() != tip && Self::clearable(&node) && node.remove() {
                removed += 1;
            }
        }
        self.clear_cursor
            .fetch_max(applied.saturating_add(1), Ordering::AcqRel);
        removed
    }

    /// Remove one applied slot from memory if it may leave it.
    pub(crate) fn clear_slot(&self, slot: SlotIndex) {
        if slot == self.highest_accepted_slot.load(Ordering::Acquire) {
            return;
        }
        if let Some(node) = self.slots.get(&slot) {
            if Self::clearable(&node) {
                node.remove();
            }
        }
    }

    /// No accepted entry, or one whose record the journal holds.
    fn clearable(node: &Entry<'_, SlotIndex, PxSlotNode>) -> bool {
        node.value().state().map_or(true, |state| {
            state.accepted().is_none() || state.accepted_is_durable()
        })
    }

    /// The accepted entry at `slot`, and whether the journal holds its
    /// record. An entry is in the acceptor before its record is written:
    /// until then a restart would not find it.
    #[must_use]
    pub fn accepted_with_durability(&self, slot: SlotIndex) -> Option<(PxLogEntry, bool)> {
        if slot < self.trim_slot() {
            return None;
        }
        let node = self.slots.get(&slot)?;
        let state = node.value().state()?;
        Some((state.accepted()?.clone(), state.accepted_is_durable()))
    }

    fn open_slot(&self, slot: SlotIndex) -> Option<Entry<'_, SlotIndex, PxSlotNode>> {
        if slot < self.trim_slot() {
            return None;
        }
        let node = self.slots.get_or_insert_with(slot, PxSlotNode::default);
        // A concurrent trim may have passed the initial admission check.
        // Retaining this entry keeps all node fields alive through rejection.
        if slot < self.trim_slot() {
            node.remove();
            return None;
        }
        Some(node)
    }

    fn bump_highest_seen(&self, slot: SlotIndex) {
        let mut prev = self.highest_seen_slot.load(Ordering::Relaxed);
        while slot > prev {
            match self.highest_seen_slot.compare_exchange_weak(
                prev,
                slot,
                Ordering::SeqCst,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => prev = actual,
            }
        }
    }

    // ---------- internals ----------

    #[allow(clippy::unused_async, clippy::unused_async_trait_impl)]
    async fn prepare(&self, slot: SlotIndex, term: PxTerm, ballot: PxBallot) -> PxPrepareReply {
        let Some(guard) = self.open_slot(slot) else {
            return PxPrepareReply::Rejected {
                slot,
                current_promised: TRIMMED,
            };
        };
        let node = guard.value();
        self.bump_highest_seen(slot);
        let number = PxProposalNumber::new(term, ballot);
        loop {
            let current = node.state();
            if let Some(promised) = current.map(PxSlotState::promised) {
                if number <= promised {
                    // A promise to a later term is that term's fence on
                    // this slot; within the term the ballot decides.
                    return if term < promised.term {
                        PxPrepareReply::TermStale {
                            slot,
                            new_term: promised.term,
                        }
                    } else {
                        PxPrepareReply::Rejected {
                            slot,
                            current_promised: promised.ballot,
                        }
                    };
                }
            }
            // The promise carries the accepted value of the state it
            // replaces: an Accept that got in first makes the CAS fail.
            let accepted = current.and_then(PxSlotState::accepted).cloned();
            if node.replace(current, PxSlotState::new(number, accepted.clone())) {
                return PxPrepareReply::Promised { slot, accepted };
            } // another writer raced, retry
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn inner_accept(&self, entry: &PxLogEntry) -> Option<PxAcceptResult> {
        let slot = entry.slot;
        let ballot = entry.ballot;
        let number = entry.number();
        let guard = self.open_slot(slot)?;
        let node = guard.value();
        self.bump_highest_seen(slot);
        loop {
            let current = node.state();
            if let Some(promised) = current.map(PxSlotState::promised) {
                if number < promised {
                    return Some(PxAcceptResult::Rejected(promised));
                }
            }
            // Accepting promises the accept number (Paxos formulation), so a
            // later Prepare below it cannot take the value's place. A promise
            // above the number that got in first makes the CAS fail.
            if node.replace(current, PxSlotState::new(number, Some(entry.clone()))) {
                // After the entry is in its slot: a reader of the tip finds
                // an entry at the slot this names.
                let former = self.highest_accepted_slot.fetch_max(slot, Ordering::AcqRel);
                // The former tip entry was kept for the tip alone.
                if former < slot && former <= self.applied_floor.load(Ordering::Acquire) {
                    self.clear_slot(former);
                }
                return Some(PxAcceptResult::Accepted { slot, ballot });
            } // another writer raced, retry
        }
    }
}

impl Acceptor for PxAcceptor {
    #[allow(clippy::unused_async, clippy::unused_async_trait_impl)]
    async fn accept(&self, entry: &PxLogEntry) -> PxAcceptReply {
        let slot = entry.slot;
        match self.inner_accept(entry) {
            Some(PxAcceptResult::Accepted { slot: s, ballot: b }) => {
                PxAcceptReply::Accepted { slot: s, ballot: b }
            }
            // See `prepare` for the two kinds of rejection.
            Some(PxAcceptResult::Rejected(promised)) if entry.term < promised.term => {
                PxAcceptReply::TermStale {
                    slot,
                    new_term: promised.term,
                }
            }
            Some(PxAcceptResult::Rejected(promised)) => PxAcceptReply::Rejected {
                slot,
                current_promised: promised.ballot,
            },
            None => PxAcceptReply::Rejected {
                slot,
                current_promised: TRIMMED,
            },
        }
    }
    #[allow(clippy::unused_async, clippy::unused_async_trait_impl)]
    async fn prepare(&self, slot: SlotIndex, term: PxTerm, ballot: PxBallot) -> PxPrepareReply {
        self.prepare(slot, term, ballot).await
    }

    fn accepted_at(&self, slot: SlotIndex) -> Option<PxLogEntry> {
        if slot < self.trim_slot() {
            return None;
        }
        self.slots.get(&slot)?.value().state()?.accepted().cloned()
    }
    fn promised_at(&self, slot: SlotIndex) -> Option<PxProposalNumber> {
        if slot < self.trim_slot() {
            return None;
        }
        Some(self.slots.get(&slot)?.value().state()?.promised())
    }
    fn reclaim(&self) -> usize {
        // Only below the highest accepted slot read here: that slot's entry
        // carries the log tip, and a concurrent accept only raises it.
        let before = self
            .trim_slot()
            .min(self.highest_accepted_slot.load(Ordering::Acquire));
        // The full iterator releases its cursor references as it advances;
        // the dependency's range iterator does not.
        self.slots
            .iter()
            .take_while(|node| *node.key() < before)
            .filter(Entry::remove)
            .count()
    }
    fn trim(&self, before_slot: SlotIndex) {
        self.trim_slot.fetch_max(before_slot, Ordering::AcqRel);
    }
    fn trim_slot(&self) -> SlotIndex {
        self.trim_slot()
    }
}
