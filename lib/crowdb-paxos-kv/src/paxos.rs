// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Per-slot Paxos machinery: acceptor (P1 M1), minimal proposer + RPC integration (P1 M2),
//! full proposer / replicator / repair (P1 M4).

pub(crate) type PxNodeId = u64;
pub(crate) type PxGroupId = u64;

/// Election term, monotonically increasing across the cluster.
///
/// `0` is the pre-election sentinel (no leader has been elected yet). The
/// election driver bumps the term once on every `become_candidate` transition.
/// `term` fences stale-leader `Accept` / `Prepare` requests under the
/// `(term, ballot)` two-fence rule.
///
/// The high half is the membership epoch and the low half counts elections
/// within that epoch: a leader elected in a configuration outranks every
/// term used in an earlier one, whose voters it may never have met.
pub(crate) type PxTerm = u64;

/// Bits of a term that count elections within one membership epoch.
pub const TERM_ELECTION_BITS: u32 = 32;

/// Highest membership epoch a term can carry.
pub const MAX_MEMBERSHIP_EPOCH: u64 = (1 << (u64::BITS - TERM_ELECTION_BITS)) - 1;

/// Lowest term of membership epoch `epoch`: no election has run in it yet.
#[must_use]
pub const fn membership_epoch_floor(epoch: u64) -> u64 {
    debug_assert!(epoch <= MAX_MEMBERSHIP_EPOCH);
    epoch << TERM_ELECTION_BITS
}

/// Membership epoch that `term` belongs to.
#[must_use]
pub const fn term_membership_epoch(term: u64) -> u64 {
    term >> TERM_ELECTION_BITS
}

/// The term a candidate stands for after `term`, or `None` once the epoch
/// of `term` has used all its terms.
#[must_use]
pub const fn next_election_term(term: u64) -> Option<u64> {
    if term & ((1 << TERM_ELECTION_BITS) - 1) == (1 << TERM_ELECTION_BITS) - 1 {
        None
    } else {
        Some(term + 1)
    }
}

pub mod acceptor;
pub mod error;
pub mod slot_list;
pub mod slot_node;

pub mod learner;
pub mod resolve;
pub mod roles;
