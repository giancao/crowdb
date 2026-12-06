// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#![allow(clippy::cast_possible_truncation)]
#![cfg(feature = "test-util")]

use crate::cluster::group::{PxGroup, RepairOutcome};
use crate::cluster::group_election::LeaderElection;
use crate::paxos::roles::SlotIndex;
use crate::paxos::PxNodeId;

/// Where a test can hold an election attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ElectionGatePoint {
    /// The `PreVote` round is won; the replica is not a candidate yet.
    BeforeCandidacy,
    /// The candidate has its quorum of votes; it is not leader yet.
    BeforeLeader,
}

pub(crate) struct ResolveFetchGate {
    pub received: tokio::sync::oneshot::Sender<()>,
    pub release: tokio::sync::oneshot::Receiver<()>,
}

pub(crate) struct ElectionGate {
    point: ElectionGatePoint,
    entered: tokio::sync::oneshot::Sender<()>,
    release: tokio::sync::oneshot::Receiver<()>,
}

impl PxGroup {
    /// Hold the next election attempt when it reaches `point`. The receiver
    /// resolves once the attempt is held there; the attempt goes on when the
    /// sender is used or dropped.
    pub fn set_election_gate_for_tests(
        &self,
        point: ElectionGatePoint,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (entered, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release) = tokio::sync::oneshot::channel();
        *self.election_gate.lock() = Some(ElectionGate {
            point,
            entered,
            release,
        });
        (entered_rx, release_tx)
    }

    /// Wait at `point` if a test armed a gate there.
    pub(crate) async fn pass_election_gate(&self, point: ElectionGatePoint) {
        let gate = {
            let mut armed = self.election_gate.lock();
            if armed.as_ref().is_some_and(|gate| gate.point == point) {
                armed.take()
            } else {
                None
            }
        };
        if let Some(gate) = gate {
            let _ = gate.entered.send(());
            let _ = gate.release.await;
        }
    }

    /// One election attempt as the election driver runs it when the
    /// deadline fires. Wraps the internal [`Self::run_election_attempt`].
    pub async fn run_election_attempt_for_tests(self: &std::sync::Arc<Self>) {
        let cfg = self.election_config();
        self.run_election_attempt(&cfg, &tokio_util::sync::CancellationToken::new())
            .await;
    }
}

/// Test-only hooks (compiled under the `test-util` feature). These expose
/// crate-internal mechanisms — the proposer admission semaphore, a single
/// repair step, and peer-applied injection — to integration tests under
/// `tests/` without permanently widening the production public API.
impl PxGroup {
    /// Observe a missing chosen value without delivering its Accepted frame.
    pub fn note_missing_chosen_for_tests(&self, slot: SlotIndex) {
        let replica = self.local_replica();
        replica.record_gap(slot);
        replica.note_chosen(slot, replica.current_term_snapshot());
        replica.wake_apply_loop();
    }

    /// Whether a conditional mutation currently owns one key's admission.
    #[must_use]
    pub fn conditional_write_pending_for_tests(&self, key: &[u8]) -> bool {
        self.cas_transient_map.get(key).is_some()
    }

    pub fn reclamation_certificate_for_tests(&self) -> u64 {
        self.reclamation_certificate()
    }

    pub fn local_reclamation_slot_for_tests(&self) -> u64 {
        self.local_reclamation_slot()
    }

    pub fn record_reclamation_heartbeat_for_tests(&self, request: &super::replica::HeartbeatRequestPayload) {
        self.record_reclamation_heartbeat(request);
    }
    /// Run one heartbeat round without depending on the election timer.
    pub async fn heartbeat_round_for_tests(self: &std::sync::Arc<Self>) -> bool {
        matches!(
            self.run_heartbeat_round(
                &self.election_config(),
                self.local_replica().current_term_snapshot()
            )
            .await,
            crate::cluster::group_election::HeartbeatOutcome::Continued { quorum_acked: true }
        )
    }

    /// Acquire all inflight admission permits across all queues so a
    /// test can exhaust the window and observe `ProposeResult::Busy`
    /// (Reject mode) or blocking (Queue mode). Returns permits that
    /// release on drop.
    pub fn try_acquire_all_inflight_permits(&self) -> Vec<tokio::sync::SemaphorePermit<'_>> {
        self.inflight.try_acquire_all()
    }

    /// Borrow the inflight semaphore for tests that need direct access.
    #[must_use]
    pub fn inflight_semaphore(&self) -> &tokio::sync::Semaphore {
        &self.inflight.semaphore
    }

    /// Hold the next gap repair to model slow prepare or persistence IO.
    pub fn pause_repair_for_tests(&self) {
        self.repair_gate.store(1, std::sync::atomic::Ordering::Release);
    }

    #[must_use]
    pub fn repair_is_paused_for_tests(&self) -> bool {
        self.repair_gate.load(std::sync::atomic::Ordering::Acquire) == 2
    }

    pub fn resume_repair_for_tests(&self) {
        self.repair_gate.store(3, std::sync::atomic::Ordering::Release);
    }

    /// Make the candidate of `term` leader as a won election does, with the
    /// frontiers its voters reported. Wraps the internal
    /// [`Self::finalize_leader`].
    pub fn finalize_leader_for_tests(&self, term: u64, peer_floor: u64, peer_ceiling: u64) {
        self.finalize_leader(term, peer_floor, peer_ceiling);
    }

    /// Prove what a restarted replica's journal accepted the way a
    /// single-member group does in production: the replica is elected and
    /// recovers its open prefix.
    ///
    /// # Panics
    /// Panics if the replica cannot stand for the next term or its recovery
    /// does not complete.
    pub async fn elect_and_recover_for_tests(&self) {
        use super::group_election::LeaderElection;
        let term = crate::paxos::next_election_term(self.local_replica().current_term_snapshot())
            .expect("a term is left in the epoch");
        assert!(self.local_replica().become_candidate(term));
        self.finalize_leader(term, 0, 0);
        self.pending_leader_handoff.lock().take();
        self.run_bulk_phase1(
            term,
            0,
            0,
            self.election_config(),
            tokio_util::sync::CancellationToken::new(),
        )
        .await;
        assert!(self.leader_read_ready(), "recovery did not complete");
    }

    /// [`Self::elect_and_recover_for_tests`] on a new group around `replica`.
    pub async fn recover_single_for_tests(
        group_id: u64,
        replica: super::local_replica::PxLocalReplica,
    ) -> std::sync::Arc<Self> {
        let group = std::sync::Arc::new(Self::new(group_id, replica));
        group.set_self_weak();
        group.elect_and_recover_for_tests().await;
        group
    }

    /// One step of the resolve driver. Wraps the internal
    /// [`Self::resolve_step`].
    pub async fn resolve_step_for_tests(&self) -> crate::cluster::group_resolve::ResolveStep {
        self.resolve_step(0).await
    }

    /// Suspend a fetched reply before the requesting learner can stage it.
    pub fn hold_resolve_fetch_for_tests(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (received, ready) = tokio::sync::oneshot::channel();
        let (resume, release) = tokio::sync::oneshot::channel();
        *self.resolve_fetch_gate.lock() = Some(ResolveFetchGate { received, release });
        (ready, resume)
    }

    /// Payload bytes still waiting for ordered apply.
    pub fn staged_bytes_for_tests(&self) -> usize {
        self.local_replica().learner.staged_bytes()
    }

    /// One resolve round over `start..=end`. Wraps the internal
    /// [`Self::resolve_range`].
    pub async fn resolve_range_for_tests(
        &self,
        start: SlotIndex,
        end: SlotIndex,
        decided_through: SlotIndex,
    ) -> crate::cluster::group_resolve::ResolveRound {
        self.resolve_range(start, end, decided_through, false, 0).await
    }

    /// Run one background-repair step, returning the slot that was filled
    /// (`Some`) or `None` when there was no gap to repair / repair did not
    /// choose. Wraps the internal [`Self::repair_once`].
    pub async fn repair_once_for_tests(&self) -> Option<u64> {
        match self.repair_once().await {
            RepairOutcome::Filled { slot } => Some(slot),
            RepairOutcome::NoGap | RepairOutcome::NotLeader | RepairOutcome::Failed => None,
        }
    }

    /// Inject a peer's reported `contiguous_applied` watermark, normally driven
    /// by the leader heartbeat round, so a test can exercise group-safe-slot
    /// computation deterministically. Wraps the internal [`Self::note_peer_applied`].
    pub fn note_peer_applied_for_tests(&self, peer_id: PxNodeId, applied: SlotIndex) {
        self.note_peer_applied(peer_id, applied);
    }

    /// Inject a peer's reported `durable_snapshot_slot` watermark, normally
    /// driven by the leader heartbeat round, so a test can exercise
    /// group-snapshot-slot computation deterministically. Wraps the
    /// internal [`Self::note_peer_durable`].
    pub fn note_peer_durable_for_tests(&self, peer_id: PxNodeId, durable: SlotIndex) {
        self.note_peer_durable(peer_id, durable);
    }

    /// Inject the coverage of the oldest persistent root a peer retains,
    /// normally driven by the leader heartbeat round. Wraps the internal
    /// [`Self::note_peer_retained`].
    pub fn note_peer_retained_for_tests(&self, peer_id: PxNodeId, retained: SlotIndex) {
        self.note_peer_retained(peer_id, retained);
    }

    /// Clear all peer-applied/-durable tracking and reset the published
    /// `group_safe_slot`/`group_snapshot_slot` to `0`, so a test can
    /// exercise the new-leader-tenure reset deterministically without
    /// driving a real election. Wraps the internal
    /// [`Self::reset_safe_slot_tracking`].
    pub fn reset_safe_slot_tracking_for_tests(&self) {
        self.reset_safe_slot_tracking();
    }

    /// Run one [`crate::cluster::group_maintenance`] pass synchronously,
    /// without spawning/waiting on the periodic loop's timer, so a test can
    /// exercise engine-snapshot / GC-watermark / WAL-GC wiring
    /// deterministically.
    pub async fn run_maintenance_pass_for_tests(&self) {
        crate::cluster::group_maintenance::run_pass(self, true).await;
    }

    /// Install a one-shot gate that holds the next `ReadIndex` heartbeat
    /// round open until `release` is consumed. The test keeps the
    /// `oneshot::Sender` and sends `()` once the batch of concurrent
    /// reads has been fired, so the round leader blocks long enough for
    /// the other reads to enqueue on the pending-barrier queue. Consumed
    /// by the first round that runs after this call.
    pub fn set_readindex_round_gate_for_tests(&self, release: tokio::sync::oneshot::Receiver<()>) {
        *self.readindex_round_gate.lock() = Some(release);
    }

    /// Whether a `ReadIndex` heartbeat round is currently in flight (i.e.
    /// a pending-barrier batch exists). Used by tests to wait until the
    /// round leader has registered its batch before firing the waiters.
    #[must_use]
    pub fn has_pending_read_barrier_for_tests(&self) -> bool {
        self.pending_read_barrier.lock().is_some()
    }

    /// Number of waiters currently queued on the in-flight `ReadIndex`
    /// round. Used by tests to confirm all concurrent reads have batched
    /// onto one round before releasing the gate.
    #[must_use]
    pub fn pending_read_barrier_waiters_for_tests(&self) -> usize {
        self.pending_read_barrier
            .lock()
            .as_ref()
            .map_or(0, |p| p.waiters.len())
    }

    /// Install a one-shot gate that holds the next coalescer round open
    /// until the test releases it, so concurrent ops deterministically
    /// join the pending batch. The test keeps the `oneshot::Sender` and
    /// sends `()` once the batch of concurrent ops has been fired.
    pub fn set_coalesce_round_gate_for_tests(&self, release: tokio::sync::oneshot::Receiver<()>) {
        *self.coalesce_round_gate.lock() = Some(release);
    }

    /// Pause one empty drain after releasing its queue guard.
    pub fn arm_coalesce_empty_drain_for_tests(&self) {
        self.coalesce_empty_drain_gate
            .store(1, std::sync::atomic::Ordering::Release);
    }

    /// Whether the armed drain has reached its queue transition.
    pub fn coalesce_empty_drain_paused_for_tests(&self) -> bool {
        self.coalesce_empty_drain_gate
            .load(std::sync::atomic::Ordering::Acquire)
            == 2
    }

    /// Let the paused drain finish.
    pub fn release_coalesce_empty_drain_for_tests(&self) {
        self.coalesce_empty_drain_gate
            .store(3, std::sync::atomic::Ordering::Release);
    }

    /// Whether a coalescer round is in flight (pending batch exists).
    #[must_use]
    pub fn has_coalesce_pending_for_tests(&self) -> bool {
        self.coalescer.lock().is_some()
    }

    /// Number of ops in the current pending batch.
    #[must_use]
    pub fn coalesce_pending_count_for_tests(&self) -> u16 {
        self.coalescer.lock().as_ref().map_or(0, |b| b.op_count)
    }

    /// Set the `max_keys` for testing.
    pub fn set_coalesce_max_keys_for_tests(&self, max_keys: u16) {
        self.coalesce_max_keys
            .store(max_keys, std::sync::atomic::Ordering::Relaxed);
    }

    /// Hold one unrelated proposal-window permit while exercising coalescer
    /// drain behavior.
    ///
    /// # Panics
    ///
    /// Panics when the test has already exhausted the proposal window.
    pub fn hold_inflight_permit_for_tests(&self) -> tokio::sync::SemaphorePermit<'_> {
        self.inflight
            .semaphore
            .try_acquire()
            .expect("test inflight permit")
    }
}
