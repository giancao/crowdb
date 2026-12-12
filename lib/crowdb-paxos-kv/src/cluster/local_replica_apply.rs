// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#![allow(clippy::cast_possible_truncation)]

use crate::cluster::group_inflight::InflightPermit;
use crate::cluster::local_replica::PxLocalReplica;
use crate::common::report::OperationReport;
use crate::kv::AdmittedApply;
use crate::metrics::Counter;
use crate::paxos::acceptor::PxAcceptor;
use crate::paxos::learner::PxLearner;
use crate::paxos::roles::{Acceptor, PxLogEntry, PxProposalNumber, RequestIdentity, SlotIndex};
use crate::paxos::PxTerm;
use parking_lot::Mutex;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tracing::{info_span, trace, Instrument};

/// Bounded batch size for the background apply loop. Limits the number
/// of entries processed in one iteration before re-checking cancellation and
/// `known_commit_slot` advances.
const MAX_APPLY_PER_BATCH: u64 = 64;

impl PxLocalReplica {
    /// Learn a chosen entry (apply to state machine) and record each
    /// request identity against the slot. A single-key proposal passes one;
    /// a coalesced batch passes one per client op; repair/election pass
    /// none.
    pub async fn learn_chosen(&self, entry: &PxLogEntry, request_identities: &[RequestIdentity]) {
        self.learn_chosen_admitted(entry.clone(), request_identities, None, None)
            .await;
    }

    pub(crate) async fn learn_chosen_admitted(
        &self,
        entry: PxLogEntry,
        request_identities: &[RequestIdentity],
        admission: Option<Box<dyn AdmittedApply>>,
        window: Option<InflightPermit>,
    ) {
        if self.learner.engine().requires_contiguous_apply() {
            // Cancelling this waiter detaches the owned task. Already chosen
            // native work still advances the Rust frontier and drops its guard.
            if let Err(error) = self
                .spawn_owned_chosen(entry, request_identities, admission, window)
                .await
            {
                tracing::error!(error = %error, "critical: accepted Tree apply task failed; next step: inspect the native operation and restore from WAL");
            }
        } else {
            let _window = window;
            self.learner
                .learn_admitted(entry, request_identities, admission)
                .await;
        }
        self.clear_applied_history();
    }

    /// Defer the engine apply (`apply_entry` + applied-frontier
    /// advance) to a detached background task, while advancing the chosen
    /// frontier and recording request results **synchronously**. Used when
    /// `async_engine_apply` is enabled — the value is already Paxos-chosen,
    /// so the FFI/memtable insert can happen asynchronously.
    ///
    /// The chosen frontier (`contiguous_chosen`) and request-result cache must advance
    /// before `propose` returns so a subsequent Linearizable read's
    /// `read_slot = contiguous_chosen` reflects this slot — the apply
    /// fence then waits for `contiguous_applied >= read_slot` (the spawned
    /// apply) before serving the read, preserving read-your-writes. The
    /// learner's `apply_entry` is idempotent, and the frontier/cache
    /// updates are atomic, so a delayed apply is safe.
    pub fn spawn_learn_chosen(&self, entry: PxLogEntry, request_identities: &[RequestIdentity]) {
        self.spawn_learn_chosen_admitted(entry, request_identities, None, None);
    }

    pub(crate) fn spawn_learn_chosen_admitted(
        &self,
        entry: PxLogEntry,
        request_identities: &[RequestIdentity],
        admission: Option<Box<dyn AdmittedApply>>,
        window: Option<InflightPermit>,
    ) {
        drop(self.spawn_owned_chosen(entry, request_identities, admission, window));
    }

    fn spawn_owned_chosen(
        &self,
        entry: PxLogEntry,
        request_identities: &[RequestIdentity],
        admission: Option<Box<dyn AdmittedApply>>,
        window: Option<InflightPermit>,
    ) -> tokio::task::JoinHandle<()> {
        let slot = entry.slot;
        let learner = Arc::clone(&self.learner);
        let clearing = self.wal.is_some().then(|| Arc::clone(&self.acceptor));
        let accepted = learner.track_apply_task();
        // Sync: chosen frontier + request result (cheap atomics; must precede
        // `propose` returning `Chosen` for read-your-writes).
        learner.update_chosen_frontier(entry.slot, entry.term);
        learner.record_request_results(request_identities, entry.slot);
        let started = admission.map(|permit| learner.start_admitted_apply(slot, permit));
        // Native admission is already submitted. Defer completion and the
        // compatibility apply path without holding up the Chosen response.
        let span = info_span!(
            "learn_chosen",
            s = self.log_store_id.load(Ordering::Acquire),
            g = self.log_group_id.load(Ordering::Acquire),
            replica = self.id,
            slot
        );
        tokio::spawn(
            async move {
                let _accepted = accepted;
                // The Chosen reply may already be delivered. Keep native
                // apply inside the proposal window through frontier advance.
                let _window = window;
                if learner
                    .finish_apply_entry(entry.slot, &entry.payload, started)
                    .await
                    .is_ok()
                {
                    learner.advance_applied_frontier(entry.slot);
                    if let Some(acceptor) = &clearing {
                        acceptor.clear_applied(learner.contiguous_applied());
                    }
                }
            }
            .instrument(span),
        )
    }

    /// Advance `known_commit_slot` to at least `slot` via `fetch_max`.
    /// Called by `handle_heartbeat` (with the leader's `committed_safe_slot`)
    /// and by `handle_accept_inner` (with the accepted slot). The background
    /// apply loop reads this to know how far it can apply.
    pub(crate) fn advance_known_commit_slot(&self, slot: SlotIndex) {
        self.known_commit_slot.fetch_max(slot, Ordering::AcqRel);
    }

    /// The prefix of slots this replica knows to be decided: a leader's
    /// commit prefix, or what another member reported applied.
    pub(crate) fn known_commit_slot(&self) -> SlotIndex {
        self.known_commit_slot.load(Ordering::Acquire)
    }

    /// Wake the background apply loop. Also ensures the loop is running
    /// (lazily spawned on first call). Called after `advance_known_commit_slot`
    /// from `handle_heartbeat` and `handle_accept_inner`.
    pub(crate) fn wake_apply_loop(&self) {
        self.ensure_apply_loop();
        self.apply_notify.notify_one();
    }

    /// Lazily spawn the background apply loop if it hasn't been started
    /// yet. The loop runs for the replica's lifetime (cancelled in
    /// [`PxLocalReplica::shutdown`]); it reads `known_commit_slot`, collects entries
    /// from the acceptor, and applies them via the learner. Engines that
    /// require contiguous admission pause at the first gap until a repair
    /// or chosen notification arrives; other engines may apply later slots.
    fn ensure_apply_loop(&self) {
        let mut apply_loop = self.apply_loop_handle.lock();
        if apply_loop.is_some() || self.apply_loop_cancel.is_cancelled() {
            return;
        }
        let task = ApplyLoop {
            known: Arc::clone(&self.known_commit_slot),
            learner: Arc::clone(&self.learner),
            acceptor: Arc::clone(&self.acceptor),
            notify: Arc::clone(&self.apply_notify),
            gap_slots: Arc::clone(&self.gap_slots),
            resolve_notify: Arc::clone(&self.resolve_notify),
            clears: self.wal.is_some(),
            unproven_slots: self.replication_handles.get().map(|h| h.apply_loop_skip.clone()),
            cancel: self.apply_loop_cancel.clone(),
        };
        let span = info_span!(
            "replica_apply",
            s = self.log_store_id.load(Ordering::Acquire),
            g = self.log_group_id.load(Ordering::Acquire),
            replica = self.id
        );
        *apply_loop = Some(tokio::spawn(task.run().instrument(span)));
    }

    /// A leader's notice that proposal `chosen` was chosen at `slot`. The
    /// entry this replica accepted is applied if it has that number;
    /// otherwise the slot is decided without a proven value here and is left
    /// to resolve. A notice for a slot this
    /// replica has applied tells it nothing. Returns whether the value at
    /// hand was proven by this notice.
    pub fn on_chosen_notice(&self, slot: SlotIndex, chosen: PxProposalNumber) -> bool {
        if slot <= self.contiguous_applied() {
            return false;
        }
        let accepted = self.acceptor.accepted_at(slot);
        if accepted.as_ref().is_some_and(|entry| entry.number() == chosen) {
            self.learner.update_chosen_frontier(slot, chosen.term);
            self.wake_apply_loop();
            return true;
        }
        self.note_chosen(slot, chosen.term);
        self.record_gap(slot);
        if accepted.is_some() {
            self.incr_chosen_notice_stale();
        } else {
            self.incr_chosen_notice_missing();
        }
        false
    }

    /// How many slots are noted as decided without a proven value here.
    #[cfg(feature = "test-util")]
    pub fn noted_gap_count(&self) -> usize {
        self.gap_slots.lock().len()
    }

    /// Record a slot a notice named chosen for which this replica has no
    /// proven value, and wake resolve. Idempotent.
    pub(crate) fn record_gap(&self, slot: SlotIndex) {
        self.gap_slots.lock().insert(slot);
        self.resolve_notify.notify_one();
    }

    /// Count a notice for a slot where this replica holds another proposal.
    fn incr_chosen_notice_stale(&self) {
        if let Some(h) = self.replication_handles.get() {
            h.chosen_notice_stale_ballot.inc();
        }
    }

    /// Count a notice for a slot where this replica holds nothing.
    fn incr_chosen_notice_missing(&self) {
        if let Some(h) = self.replication_handles.get() {
            h.chosen_notice_missing_value.inc();
        }
    }

    /// Count one resolve round and what it proved and fetched.
    pub(crate) fn count_resolve_round(&self, proven: u64, fetched: u64) {
        if let Some(h) = self.replication_handles.get() {
            h.resolve_rounds.inc();
            h.resolve_proven.inc_by(proven);
            h.resolve_fetched.inc_by(fetched);
        }
    }

    /// Update replication gauges from current state. Called by the resolve
    /// driver.
    pub(crate) fn update_replication_gauges(&self) {
        if let Some(h) = self.replication_handles.get() {
            h.gap_count.set(self.gap_slots.lock().len() as u64);
            h.known_commit_slot
                .set(self.known_commit_slot.load(Ordering::Acquire));
        }
    }

    /// Stop and join the background apply loop. Called in
    /// [`PxLocalReplica::shutdown`]. A timeout first requests cooperative
    /// cancellation, then aborts and joins the task so shutdown never
    /// returns while the owned apply task is still detached.
    pub(super) async fn stop_apply_loop(&self, timeout: Duration) -> OperationReport {
        let mut report = OperationReport::new();
        self.apply_loop_cancel.cancel();
        let Some(mut handle) = self.apply_loop_handle.lock().take() else {
            return report;
        };
        match tokio::time::timeout(timeout, &mut handle).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) if error.is_cancelled() => {}
            Ok(Err(error)) => {
                report.push_error(format!(
                    "critical: replica {} apply loop join failed: {error}",
                    self.id
                ));
            }
            Err(_) => {
                handle.abort();
                let join_result = handle.await;
                report.push_error(format!(
                    "critical: replica {} apply loop shutdown timed out after {} ms; task aborted and joined ({})",
                    self.id,
                    timeout.as_millis(),
                    match join_result {
                        Ok(()) => "clean exit after abort".to_string(),
                        Err(error) if error.is_cancelled() => "cancelled after abort".to_string(),
                        Err(error) => format!("join failed after abort: {error}"),
                    }
                ));
            }
        }
        report
    }

    /// Receive a peer-side `ChosenNotice` for `(slot, term)`.
    ///
    /// Advances the `(last_chosen_slot, last_chosen_term)` high-water mark only
    /// (never the contiguous-chosen / contiguous-applied watermarks, since a
    /// `ChosenNotice` carries no payload to apply). The high-water mark is the
    /// follower's signal that committed slots exist past its applied frontier,
    /// which drives `repair_once` and heartbeat catch-up to fetch the real
    /// values via the background apply loop.
    ///
    /// W7: this used to be neutered (always `false`) because the election
    /// log-up-to-date check read `last_chosen_slot`, so advancing it from a
    /// payload-less notice could let a value-missing replica win leadership
    /// (the missing-key / resurrection bug). The check
    /// now compares the **durable acceptor log tip** instead
    /// ([`PxLocalReplica::candidate_log_up_to_date`] → [`PxLocalReplica::accepted_log_tip`]), so the
    /// notice no longer influences electability and the advance is safe again.
    ///
    /// Returns `true` if the high-water mark advanced.
    pub fn note_chosen(&self, slot: SlotIndex, term: PxTerm) -> bool {
        let advanced = self.learner.note_chosen(slot, term);
        trace!(
            replica = self.id,
            slot,
            term,
            advanced,
            "note_chosen: advanced chosen high-water mark"
        );
        advanced
    }

    /// The value this replica accepted at a slot: from the acceptor's
    /// memory, or from the journal once the slot is applied and cleared.
    pub async fn accepted_at(&self, slot: u64) -> Option<PxLogEntry> {
        self.accepted_history(slot, slot)
            .await
            .ok()?
            .pop()
            .map(|(entry, _)| entry)
    }

    /// Read the currently promised proposal number at a slot (for verification).
    #[allow(clippy::unused_async, clippy::unused_async_trait_impl)]
    pub async fn promised_at(&self, slot: u64) -> Option<PxProposalNumber> {
        self.acceptor.promised_at(slot)
    }

    // ---------------- Learner / acceptor frontier accessors ----------------
    //
    // Learner watermarks and acceptor cursor accessors.

    /// Highest slot ever seen as chosen by the local learner (gaps allowed).
    #[must_use]
    pub fn last_chosen_slot(&self) -> SlotIndex {
        self.learner.last_chosen_slot()
    }

    /// Term of the entry at [`PxLocalReplica::last_chosen_slot`].
    #[must_use]
    pub fn last_chosen_term(&self) -> PxTerm {
        self.learner.last_chosen_term()
    }

    /// Highest contiguous-chosen slot.
    #[must_use]
    pub fn contiguous_chosen(&self) -> SlotIndex {
        self.learner.contiguous_chosen()
    }

    /// Highest contiguous-applied slot.
    #[must_use]
    pub fn contiguous_applied(&self) -> SlotIndex {
        self.learner.contiguous_applied()
    }

    /// Apply fence: wait until the local applied frontier reaches
    /// `slot`. Delegates to [`PxLearner::await_applied`]. Used by the
    /// Linearizable read path after the leadership barrier so a read does
    /// not return a just-chosen-but-not-yet-applied value when
    /// `async_engine_apply` is on.
    pub async fn await_apply_fence(&self, slot: SlotIndex) {
        self.learner.await_applied(slot).await;
    }

    /// Highest slot ever opened on this replica's acceptor.
    #[must_use]
    pub fn highest_seen_slot(&self) -> SlotIndex {
        self.acceptor.highest_seen_slot()
    }

    #[must_use]
    pub fn accepted_log_tip(&self) -> (PxTerm, SlotIndex) {
        self.acceptor.accepted_log_tip().unwrap_or((0, 0))
    }

    // ---------------- Election handler internals ----------------

    /// Compute the responder's frontier triple (used by `PreVote` /
    /// `RequestVote` / `Heartbeat` replies).
    pub(super) fn frontier_triple(&self) -> (SlotIndex, PxTerm, SlotIndex) {
        (
            self.contiguous_chosen(),
            self.last_chosen_term(),
            self.highest_seen_slot(),
        )
    }
}

/// What the background apply loop works on.
struct ApplyLoop {
    known: Arc<AtomicU64>,
    learner: Arc<PxLearner>,
    acceptor: Arc<PxAcceptor>,
    notify: Arc<tokio::sync::Notify>,
    gap_slots: Arc<Mutex<BTreeSet<SlotIndex>>>,
    resolve_notify: Arc<tokio::sync::Notify>,
    /// The replica keeps a journal: applied slots leave the acceptor.
    clears: bool,
    unproven_slots: Option<Arc<Counter>>,
    cancel: tokio_util::sync::CancellationToken,
}

impl ApplyLoop {
    /// Applies, in slot order, the slots whose chosen value this replica
    /// has: a staged entry that resolve took from another member, or the
    /// acceptor's entry once it is proven to be the chosen proposal. A
    /// decided slot without a proven value is left to resolve: the commit
    /// prefix says that a slot is decided, not that the value accepted here
    /// is the one chosen. Engines with contiguous admission pause at the
    /// first slot they cannot apply; other engines may apply higher slots
    /// while their contiguous frontier waits.
    async fn run(self) {
        let Self {
            known,
            learner,
            acceptor,
            notify,
            gap_slots,
            resolve_notify,
            clears,
            unproven_slots,
            cancel,
        } = self;
        let requires_contiguous = learner.engine().requires_contiguous_apply();
        loop {
            if cancel.is_cancelled() {
                return;
            }
            // The commit prefix and the highest slot a notice named.
            let target = known.load(Ordering::Acquire).max(learner.last_chosen_slot());
            let current = learner.contiguous_applied();
            if current >= target {
                tokio::select! {
                    () = notify.notified() => {}
                    () = cancel.cancelled() => return,
                }
                continue;
            }
            let mut next = current.saturating_add(1);
            let end = target.min(next.saturating_add(MAX_APPLY_PER_BATCH).saturating_sub(1));
            let before = current;
            let mut unproven = false;
            while next <= end {
                if cancel.is_cancelled() {
                    return;
                }
                // stage_chosen publishes the payload before the proof. Observe
                // the proof first so a stale local accept cannot win that race.
                let chosen = learner.is_chosen(next);
                let entry = if chosen {
                    learner.staged(next).or_else(|| {
                        // The staged payload can disappear once another apply
                        // advances the frontier. Its old local accept stays stale.
                        (next > learner.contiguous_applied())
                            .then(|| acceptor.accepted_at(next))
                            .flatten()
                    })
                } else {
                    None
                };
                if let Some(entry) = entry {
                    // Only advance `contiguous_applied` if the apply succeeded.
                    if learner.apply_entry(entry.slot, &entry.payload).await.is_ok() {
                        learner.advance_applied_frontier(entry.slot);
                    }
                } else {
                    // Chosen with a value that is neither staged nor in the
                    // acceptor, or decided without a proven value: resolve.
                    if chosen && next > learner.contiguous_applied() {
                        gap_slots.lock().insert(next);
                    }
                    if chosen || next <= known.load(Ordering::Acquire) || gap_slots.lock().contains(&next) {
                        unproven = true;
                        if let Some(c) = &unproven_slots {
                            c.inc();
                        }
                    }
                }
                if requires_contiguous && learner.contiguous_applied() < next {
                    break;
                }
                next += 1;
            }
            if unproven {
                resolve_notify.notify_one();
            }
            if clears && learner.contiguous_applied() != before {
                acceptor.clear_applied(learner.contiguous_applied());
            }
            // If contiguous_applied didn't advance (stuck at a gap with only
            // out-of-order applies), wait for a wake-up before retrying —
            // avoids busy-looping on gaps that haven't been filled yet.
            if learner.contiguous_applied() == before {
                tokio::select! {
                    () = notify.notified() => {}
                    () = cancel.cancelled() => return,
                }
            }
        }
    }
}
