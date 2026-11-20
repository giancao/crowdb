// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#![allow(unsafe_code)]

use crate::paxos::roles::{PxLogEntry, PxProposalNumber, SlotIndex};
use crate::paxos::slot_list::PxSlotList;
use std::ptr::null_mut;
use std::sync::atomic::{AtomicBool, AtomicPtr, Ordering};

// ------------------------------------------------------------------
// Slot node
// ------------------------------------------------------------------

/// What an acceptor holds for one slot: the highest proposal number it
/// promised, and the proposal it accepted last.
///
/// A published state never changes, except that its accepted proposal
/// becomes durable. Prepare and Accept replace the whole state with one CAS,
/// so the accepted value a promise reports and the promise an Accept is
/// checked against belong to the same instant.
pub struct PxSlotState {
    promised: PxProposalNumber,
    accepted: Option<PxLogEntry>,
    /// The journal holds the Accepted record of `accepted`. Memory only: the
    /// entry enters the acceptor before its record is written, and what a
    /// restart replays from the journal is durable by being there.
    durable: AtomicBool,
    /// Next older state in the node's list of replaced states.
    retired_next: AtomicPtr<PxSlotState>,
}

impl PxSlotState {
    #[must_use]
    pub fn new(promised: PxProposalNumber, accepted: Option<PxLogEntry>) -> Self {
        Self {
            promised,
            accepted,
            durable: AtomicBool::new(false),
            retired_next: AtomicPtr::new(null_mut()),
        }
    }

    /// Highest proposal number promised or accepted.
    #[must_use]
    pub fn promised(&self) -> PxProposalNumber {
        self.promised
    }

    #[must_use]
    pub fn accepted(&self) -> Option<&PxLogEntry> {
        self.accepted.as_ref()
    }

    /// Whether the journal holds the Accepted record of [`Self::accepted`].
    #[must_use]
    pub fn accepted_is_durable(&self) -> bool {
        self.durable.load(Ordering::SeqCst)
    }

    fn accepted_number(&self) -> Option<PxProposalNumber> {
        self.accepted.as_ref().map(PxLogEntry::number)
    }
}

// The node shares its states between threads through raw pointers, which
// the compiler does not check.
const _: () = {
    const fn shared_between_threads<T: Send + Sync>() {}
    shared_between_threads::<PxSlotState>();
};

/// Per-slot state stored inside a `SlotList`.
///
/// The node pointer itself is installed once via `SlotList::insert` or a CAS on
/// the slot pointer; after that only the state inside the node is replaced,
/// keeping the outer pointer stable.
#[derive(Default)]
pub struct PxSlotNode {
    /// Null until the first Prepare or Accept.
    state: AtomicPtr<PxSlotState>,
    /// Replaced states, reclaimed when the node drops: a reader keeps using
    /// the state it loaded for as long as it holds the node.
    retired: AtomicPtr<PxSlotState>,
}

impl Drop for PxSlotNode {
    fn drop(&mut self) {
        for head in [&self.state, &self.retired] {
            let mut state = head.load(Ordering::Acquire);
            while !state.is_null() {
                let state_box = unsafe { Box::from_raw(state) };
                state = state_box.retired_next.load(Ordering::Acquire);
            }
        }
    }
}

impl PxSlotNode {
    /// The slot's current state, `None` before the first Prepare or Accept.
    pub fn state(&self) -> Option<&PxSlotState> {
        unsafe { self.state.load(Ordering::Acquire).as_ref() }
    }

    /// Publish `next` if `current` is still the slot's state. Returns `false`
    /// if another writer replaced it first; the caller decides again on the
    /// state it finds then.
    pub fn replace(&self, current: Option<&PxSlotState>, next: PxSlotState) -> bool {
        let current = current.map_or(null_mut(), |state| std::ptr::addr_of!(*state).cast_mut());
        let next = Box::into_raw(Box::new(next));
        if self
            .state
            .compare_exchange(current, next, Ordering::SeqCst, Ordering::Acquire)
            .is_err()
        {
            unsafe {
                drop(Box::from_raw(next));
            }
            return false;
        }
        if let Some(replaced) = unsafe { current.as_ref() } {
            // A journal record covers a proposal, not a state: a promise
            // copies the accepted entry, and an Accept may repeat it. The
            // mark may be set on `replaced` while it is being replaced, so
            // read it after the CAS; `mark_durable` reads the state after
            // setting the mark, and one of the two sees the other.
            let next = unsafe { &*next };
            if replaced.accepted_number().is_some()
                && replaced.accepted_number() == next.accepted_number()
                && replaced.accepted_is_durable()
            {
                next.durable.store(true, Ordering::SeqCst);
            }
            // Only the writer that replaced a state links it, and links it once.
            let mut head = self.retired.load(Ordering::Acquire);
            loop {
                replaced.retired_next.store(head, Ordering::Release);
                match self
                    .retired
                    .compare_exchange(head, current, Ordering::AcqRel, Ordering::Acquire)
                {
                    Ok(_) => break,
                    Err(actual) => head = actual,
                }
            }
        }
        true
    }

    /// Record that the journal holds the Accepted record of the proposal
    /// `number`. Does nothing if the slot holds another proposal by now.
    pub fn mark_durable(&self, number: PxProposalNumber) {
        loop {
            let Some(state) = self.state() else { return };
            if state.accepted_number() != Some(number) {
                return;
            }
            state.durable.store(true, Ordering::SeqCst);
            // See `replace` for a state that was replaced meanwhile.
            if std::ptr::eq(self.state.load(Ordering::SeqCst), state) {
                return;
            }
        }
    }
}

/// Fast path: tail-first lookup for already-created slots.
/// Slow path: `insert_if_empty` to create the chunk and slot node.
pub fn get_or_prepare_slot(list: &PxSlotList<PxSlotNode>, slot: SlotIndex) -> Option<&PxSlotNode> {
    if let Some(ptr_guard) = list.get_tail_ptr(slot) {
        let slot_atomic = &*ptr_guard;
        let node_ptr = slot_atomic.load(Ordering::Acquire);
        if !node_ptr.is_null() {
            return Some(unsafe { &*node_ptr });
        }
        // Chunk exists but slot is empty → CAS-install default node.
        let new = Box::into_raw(Box::new(PxSlotNode::default()));
        match slot_atomic.compare_exchange(null_mut(), new, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return Some(unsafe { &*new }),
            Err(p) => {
                unsafe {
                    drop(Box::from_raw(new));
                }
                return Some(unsafe { &*p });
            }
        }
    }
    // Slow path: chunk does not exist yet → use insert to create it.
    let guard = list.insert_if_empty(slot, PxSlotNode::default());
    #[allow(clippy::explicit_auto_deref)]
    let node: &PxSlotNode = &*guard;
    let ptr = node as *const PxSlotNode;
    // guard is dropped here (chunk pin released), but the node itself
    // remains valid because SlotList::insert never replaces a slot pointer.
    Some(unsafe { &*ptr })
}
