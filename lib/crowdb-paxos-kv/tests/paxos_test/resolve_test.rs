// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Which proposal a slot's replies prove chosen.
//!
//! Three replicas a, b, c with a quorum of two unless a test says otherwise.
//! Y of term 2 was accepted by a and b and is chosen; c holds X of term 1.

use crowdb_paxos_kv::paxos::resolve::{decide_slot, PxSlotAnswer, PxSlotReply, PxSlotVerdict};
use crowdb_paxos_kv::paxos::roles::{PxBallot, PxProposalNumber};

fn x() -> PxProposalNumber {
    PxProposalNumber::new(1, PxBallot::new(0, 3))
}

fn y() -> PxProposalNumber {
    PxProposalNumber::new(2, PxBallot::new(0, 1))
}

fn holds(number: PxProposalNumber, applied: bool) -> PxSlotReply {
    PxSlotReply {
        voting: true,
        answer: PxSlotAnswer::Accepted(number),
        applied,
    }
}

fn nothing() -> PxSlotReply {
    PxSlotReply {
        voting: true,
        answer: PxSlotAnswer::Nothing,
        applied: false,
    }
}

#[test]
fn a_quorum_holding_one_proposal_proves_it() {
    let replies = [holds(y(), false), holds(y(), false)];
    assert_eq!(decide_slot(&replies, 2, false), PxSlotVerdict::Chosen(y()));
}

/// a is down and b has applied the slot: b and c answer with different
/// values, and the higher number is the chosen one.
#[test]
fn a_decided_slot_takes_the_highest_number_of_a_quorum_of_answers() {
    let replies = [holds(y(), true), holds(x(), false)];
    assert_eq!(decide_slot(&replies, 2, true), PxSlotVerdict::Chosen(y()));
}

/// The same replies when the asker learns only from them that the slot is
/// decided: another reply may have been given before the decision.
#[test]
fn a_slot_first_reported_applied_in_these_replies_is_asked_again() {
    let replies = [holds(y(), true), holds(x(), false)];
    assert_eq!(decide_slot(&replies, 2, false), PxSlotVerdict::AskAgain);
}

/// a is down and b holds Y without having applied it: nobody knows the slot
/// is decided, so a leader's Phase 1 and Phase 2 must choose it again.
#[test]
fn different_values_of_an_undecided_slot_prove_nothing() {
    let replies = [holds(y(), false), holds(x(), false)];
    assert_eq!(decide_slot(&replies, 2, false), PxSlotVerdict::Unproven);
}

#[test]
fn fewer_answers_than_a_quorum_decide_nothing() {
    assert_eq!(
        decide_slot(&[holds(x(), false)], 2, true),
        PxSlotVerdict::Unproven
    );
    // b applied a fetched Y and its journal still holds X: alone it cannot
    // give the value.
    assert_eq!(decide_slot(&[holds(x(), true)], 2, true), PxSlotVerdict::Unproven);
}

/// Members a to e with a quorum of three. e asks; a answers before it
/// accepts Y; d applied a fetched Y and answers X. Taking the highest number
/// of these three would take X.
#[test]
fn replies_given_before_the_decision_do_not_take_a_value() {
    let replies = [holds(x(), false), nothing(), holds(x(), true)];
    assert_eq!(decide_slot(&replies, 3, false), PxSlotVerdict::AskAgain);
    // Asked again, a answers Y.
    let replies = [holds(x(), false), holds(y(), false), holds(x(), true)];
    assert_eq!(decide_slot(&replies, 3, true), PxSlotVerdict::Chosen(y()));
}

#[test]
fn an_accept_that_is_not_in_the_journal_is_no_answer() {
    let pending = PxSlotReply {
        voting: true,
        answer: PxSlotAnswer::Pending,
        applied: false,
    };
    assert_eq!(
        decide_slot(&[holds(x(), false), pending], 2, true),
        PxSlotVerdict::Unproven
    );
}

#[test]
fn a_non_voting_member_answers_for_no_quorum() {
    let learner = PxSlotReply {
        voting: false,
        ..holds(y(), true)
    };
    assert_eq!(
        decide_slot(&[holds(y(), false), learner], 2, false),
        PxSlotVerdict::AskAgain
    );
    assert_eq!(
        decide_slot(&[holds(y(), false), learner], 2, true),
        PxSlotVerdict::Unproven
    );
}

/// A decided slot whose quorum of answers holds no proposal lost it from
/// the journals. That is not a no-op.
#[test]
fn a_decided_slot_without_any_accepted_proposal_is_unproven() {
    assert_eq!(
        decide_slot(&[nothing(), nothing()], 2, true),
        PxSlotVerdict::Unproven
    );
}
