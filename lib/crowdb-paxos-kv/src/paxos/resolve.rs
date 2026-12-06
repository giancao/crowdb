// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Which proposal a slot's replies prove chosen.
//!
//! Resolve finds the value a decided slot was given; it decides nothing
//! itself. It reads what acceptors have accepted and takes no promise, so it
//! may take a value only for a slot that was decided before the replies were
//! asked for.

use crate::paxos::roles::{PxProposalNumber, SlotIndex};

/// Most slots one resolve query may cover.
pub const MAX_RESOLVE_QUERY_SLOTS: u64 = 1024;

/// An accepted proposal a member reports for a slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PxResolveSlot {
    pub slot: SlotIndex,
    pub number: PxProposalNumber,
    /// The journal holds the proposal's Accepted record.
    pub durable: bool,
}

/// One member's reply to a resolve query over a slot range.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PxResolveQueryReply {
    pub contiguous_applied: SlotIndex,
    /// Slots below this are not answered: the member no longer holds them.
    pub trim_slot: SlotIndex,
    pub highest_accepted_slot: SlotIndex,
    /// The slots of the range that hold an accepted proposal, in slot order.
    pub slots: Vec<PxResolveSlot>,
    /// Bytes of journal the member holds in segments that may carry slots
    /// at or above the first slot asked for. 0 unless the query asked.
    pub journal_bytes: u64,
}

impl PxResolveQueryReply {
    /// What this reply says about `slot` of the queried range.
    #[must_use]
    pub fn slot_reply(&self, slot: SlotIndex, voting: bool) -> PxSlotReply {
        let answer = if slot < self.trim_slot {
            PxSlotAnswer::Pending
        } else {
            match self.slots.binary_search_by_key(&slot, |held| held.slot) {
                Ok(index) if self.slots[index].durable => PxSlotAnswer::Accepted(self.slots[index].number),
                Ok(_) => PxSlotAnswer::Pending,
                Err(_) => PxSlotAnswer::Nothing,
            }
        };
        PxSlotReply {
            voting,
            answer,
            applied: slot <= self.contiguous_applied,
        }
    }
}

/// A resolve reply, or the responder's refusal to answer for another
/// membership epoch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PxResolveAnswer<T> {
    Reply(T),
    EpochMismatch { responder_epoch: u64 },
}

/// What one member's journal holds for a slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PxSlotAnswer {
    /// No accepted proposal.
    Nothing,
    /// The accepted proposal with the highest number.
    Accepted(PxProposalNumber),
    /// No answer: an accept whose record is not in the journal yet, or a
    /// slot the member no longer holds.
    Pending,
}

/// One member's reply for a slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PxSlotReply {
    pub voting: bool,
    pub answer: PxSlotAnswer,
    /// The member has applied the slot.
    pub applied: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PxSlotVerdict {
    Chosen(PxProposalNumber),
    /// A reply reports the slot applied, which the asker did not know when
    /// it asked: replies given earlier may predate the decision. Ask again
    /// and decide on those replies.
    AskAgain,
    /// Left to the proposal path.
    Unproven,
}

/// Decide one slot from the replies to one query. `decided` says the asker
/// knew the slot was decided before it sent the query.
///
/// A quorum of voting members must have answered. They need not hold the
/// same value: of a decided slot, the highest-numbered accepted proposal
/// among them is the chosen one.
#[must_use]
pub fn decide_slot(replies: &[PxSlotReply], quorum: usize, decided: bool) -> PxSlotVerdict {
    let answers = replies
        .iter()
        .filter(|reply| reply.voting && reply.answer != PxSlotAnswer::Pending);
    let accepted: Vec<PxProposalNumber> = answers
        .clone()
        .filter_map(|reply| match reply.answer {
            PxSlotAnswer::Accepted(number) => Some(number),
            _ => None,
        })
        .collect();
    // A quorum that accepted one proposal is what chosen means.
    if let Some(number) = accepted
        .iter()
        .find(|number| accepted.iter().filter(|other| other == number).count() >= quorum)
    {
        return PxSlotVerdict::Chosen(*number);
    }
    if !decided {
        // Learning here that the slot is decided is worth another query
        // even when too few members answered this one.
        return if replies.iter().any(|reply| reply.applied) {
            PxSlotVerdict::AskAgain
        } else {
            PxSlotVerdict::Unproven
        };
    }
    if answers.count() < quorum {
        return PxSlotVerdict::Unproven;
    }
    // No accepted proposal among a quorum of a decided slot means the
    // journals lost it: that is not a no-op, which is a proposal too.
    accepted
        .into_iter()
        .max()
        .map_or(PxSlotVerdict::Unproven, PxSlotVerdict::Chosen)
}
