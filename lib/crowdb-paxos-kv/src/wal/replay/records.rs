// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use std::collections::BTreeMap;

use crate::paxos::roles::PxProposalNumber;
use crate::paxos::{PxNodeId, PxTerm};
use crate::wal::record::{RecordType, WALRecord};

#[derive(Default)]
pub(super) struct ReplayRecords {
    slots: BTreeMap<(u64, u8), WALRecord>,
    votes: Vec<WALRecord>,
    /// Slot records at or below this are not kept: the engine holds those
    /// slots, and their history is read from the journal when asked for.
    covered: u64,
    /// The accepted record of the highest slot, of any slot: the log tip.
    tip: Option<WALRecord>,
    pub(super) current_term: PxTerm,
    pub(super) voted_for: Option<PxNodeId>,
    pub(super) scanned: u64,
}

impl ReplayRecords {
    pub(super) fn after(covered: u64) -> Self {
        Self {
            covered,
            ..Self::default()
        }
    }

    /// Highest accepted slot read so far, zero before the first.
    pub(super) fn tip_slot(&self) -> u64 {
        self.tip.as_ref().map_or(0, |record| record.slot)
    }

    /// The election facts of a segment that was not read, from its entry:
    /// its highest term, and its vote of its highest vote term.
    pub(super) fn note_unread(&mut self, max_term: PxTerm, vote: Option<(PxTerm, PxNodeId)>) {
        if max_term > self.current_term {
            self.current_term = max_term;
            self.voted_for = None;
        }
        if let Some((term, voted_for)) = vote {
            if term == self.current_term {
                self.voted_for = Some(voted_for);
            }
        }
    }

    pub(super) fn push(&mut self, record: WALRecord) {
        self.scanned += 1;
        // Election safety depends on every verified record, including accepts
        // superseded by a higher ballot and records physically ordered by disk.
        if record.term > self.current_term {
            self.current_term = record.term;
            self.voted_for = None;
        }
        if record.record_type == RecordType::VoteGranted {
            if record.term == self.current_term {
                self.voted_for = record.voted_for_id();
            }
            self.votes.push(record);
            return;
        }
        let number = |record: &WALRecord| PxProposalNumber::new(record.term, record.ballot);
        if record.record_type == RecordType::Accepted
            && self.tip.as_ref().map_or(true, |tip| {
                (record.slot, number(&record)) >= (tip.slot, number(tip))
            })
        {
            self.tip = Some(record.clone());
        }
        if record.slot <= self.covered {
            return;
        }
        // A later promise must never erase an older accepted value. Retain the
        // highest accepted number and the highest promised number independently.
        let key = (record.slot, record.record_type as u8);
        match self.slots.entry(key) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(record);
            }
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                if number(&record) >= number(entry.get()) {
                    entry.insert(record);
                }
            }
        }
    }

    pub(super) fn into_records(mut self) -> Vec<WALRecord> {
        // The log tip is kept wherever it is: votes compare it.
        if let Some(tip) = self.tip.take().filter(|tip| tip.slot <= self.covered) {
            self.votes.push(tip);
        }
        self.votes.extend(self.slots.into_values());
        self.votes
    }
}
