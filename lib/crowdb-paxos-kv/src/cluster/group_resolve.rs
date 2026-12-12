// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The asking side of resolve: find the value a decided slot was given from
//! what the members accepted.
//!
//! A round asks every member for the proposals it accepted in a slot range,
//! takes the chosen proposal of each slot the replies prove, and fetches the
//! chosen entries this replica does not hold. Nothing is promised, accepted
//! or journaled by it: a fetched entry is staged for the apply loop only.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};
use std::time::Duration;

use futures::stream::{FuturesUnordered, StreamExt};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::cluster::group::PxGroup;

mod segment_recovery;
use crate::paxos::resolve::{
    decide_slot, PxResolveAnswer, PxResolveQueryReply, PxSlotAnswer, PxSlotReply, PxSlotVerdict,
    MAX_RESOLVE_QUERY_SLOTS,
};
use crate::paxos::roles::{PxLogEntry, PxProposalNumber, SlotIndex};
use crate::paxos::PxNodeId;
pub use segment_recovery::SegmentRecoveryWindow;

/// Payload bytes of fetched entries that may wait for the apply loop. A
/// round fetches no more once this much is staged.
pub(crate) const STAGED_BYTES_LIMIT: usize = 64 * 1024 * 1024;

/// What one resolve round did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ResolveRound {
    /// Slots this round proved chosen with a value at hand.
    pub proven: u64,
    /// Of those, the slots whose entry came from another member.
    pub fetched: u64,
}

/// What the resolve driver found to do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResolveStep {
    /// Every decided slot this replica knows of has a proven value.
    Idle,
    /// A round proved slots or learned of decided ones: there may be more.
    Progress,
    /// Decided slots stay unproven: too few members answered, the holders
    /// of a chosen entry did not, or the apply loop is behind.
    Stalled,
}

/// Follower-side catch-up. Proves, and fetches where needed, the chosen
/// values of the slots this replica has no proven value for: slots of the
/// commit prefix whose Accept or notice it missed, and after a restart the
/// slots its journal holds an accepted entry for. Woken by the apply loop
/// and the notice handlers; a stalled step is retried at the heartbeat
/// interval, the pace at which the commit prefix moves.
pub(crate) async fn run_resolve_driver(group: Weak<PxGroup>, cancel: CancellationToken) {
    let (notify, retry) = {
        let Some(group) = group.upgrade() else {
            return;
        };
        (
            Arc::clone(&group.local_replica().resolve_notify),
            Duration::from_millis(group.config.election.heartbeat_interval_ms.max(1)),
        )
    };
    let mut rotation = 0usize;
    loop {
        if cancel.is_cancelled() {
            return;
        }
        let step = {
            let Some(group) = group.upgrade() else {
                return;
            };
            group.local_replica().update_replication_gauges();
            group.resolve_step(rotation).await
        };
        rotation = rotation.wrapping_add(1);
        match step {
            ResolveStep::Progress => {}
            ResolveStep::Idle => tokio::select! {
                () = cancel.cancelled() => return,
                () = notify.notified() => {}
            },
            ResolveStep::Stalled => tokio::select! {
                () = cancel.cancelled() => return,
                () = notify.notified() => {}
                () = tokio::time::sleep(retry) => {}
            },
        }
    }
}

/// What a round knew to be decided before it asked, and the replies.
struct Asked {
    quorum: usize,
    decided_through: SlotIndex,
    noted: BTreeSet<SlotIndex>,
    local: PxResolveQueryReply,
    local_voting: bool,
    replies: Vec<(PxNodeId, bool, PxResolveQueryReply)>,
}

impl Asked {
    fn decided(&self, slot: SlotIndex) -> bool {
        slot <= self.decided_through || self.noted.contains(&slot)
    }

    fn verdict(&self, slot: SlotIndex, buffer: &mut Vec<PxSlotReply>) -> PxSlotVerdict {
        buffer.clear();
        buffer.push(self.local.slot_reply(slot, self.local_voting));
        buffer.extend(
            self.replies
                .iter()
                .map(|(_, voting, reply)| reply.slot_reply(slot, *voting)),
        );
        decide_slot(buffer, self.quorum, self.decided(slot))
    }

    /// The proposal this replica's acceptor holds at `slot`.
    fn held(&self, slot: SlotIndex) -> Option<PxProposalNumber> {
        let held = &self.local.slots;
        held.binary_search_by_key(&slot, |held| held.slot)
            .ok()
            .map(|index| held[index].number)
    }

    /// The members whose journal holds the proposal `number` at `slot`.
    fn holders(&self, slot: SlotIndex, number: PxProposalNumber) -> Vec<PxNodeId> {
        self.replies
            .iter()
            .filter(|(_, _, reply)| reply.slot_reply(slot, true).answer == PxSlotAnswer::Accepted(number))
            .map(|(member, _, _)| *member)
            .collect()
    }
}

impl PxGroup {
    /// One step of follower-side catch-up: a resolve round over the first
    /// decided slots this replica has no proven value for.
    pub(crate) async fn resolve_step(&self, rotation: usize) -> ResolveStep {
        let replica = &self.local_replica;
        // A leader proves its open prefix in its own recovery.
        if replica.is_leader() {
            return ResolveStep::Idle;
        }
        let learner = &replica.learner;
        let proven = learner.contiguous_chosen();
        let first_gap = {
            let applied = learner.contiguous_applied();
            let mut gaps = replica.gap_slots.lock();
            while gaps.first().is_some_and(|slot| *slot <= applied) {
                gaps.pop_first();
            }
            gaps.first().copied()
        };
        let start = first_gap.map_or(proven + 1, |gap| gap.min(proven + 1));
        let known = replica.known_commit_slot();
        let target = known
            .max(learner.last_chosen_slot())
            .max(replica.resolve_tip.load(Ordering::Acquire));
        if start > target {
            return ResolveStep::Idle;
        }
        // Slots up to the boundary belong to earlier configurations: this
        // one does not judge them. The group status reports the replica.
        if start <= self.membership_boundary_slot() {
            return ResolveStep::Idle;
        }
        if learner.staged_bytes() > STAGED_BYTES_LIMIT {
            return ResolveStep::Stalled;
        }
        let round = self.resolve_range(start, target, 0, false, rotation).await;
        replica.count_resolve_round(round.proven, round.fetched);
        if round.proven > 0 || replica.known_commit_slot() > known {
            ResolveStep::Progress
        } else {
            ResolveStep::Stalled
        }
    }

    /// A member answered a Prepare or Accept for `slot` with `Decided`: find
    /// the slot's value by resolve. Returns whether it is proven here.
    pub(crate) async fn resolve_decided_slot(&self, slot: SlotIndex) -> bool {
        let replica = &self.local_replica;
        replica.record_gap(slot);
        self.resolve_range(slot, slot, 0, true, 0).await;
        slot <= replica.contiguous_applied() || replica.learner.is_chosen(slot)
    }

    /// What this replica reports of `start..=end`. If its journal cannot be
    /// read it answers for no slot of the range.
    async fn local_resolve_reply(&self, start: SlotIndex, end: SlotIndex) -> PxResolveQueryReply {
        let replica = &self.local_replica;
        match replica.accepted_history(start, end).await {
            Ok(history) => replica.resolve_reply_of(&history),
            Err(error) => {
                warn!(start, end, %error, "resolve: the local journal cannot be read");
                PxResolveQueryReply {
                    trim_slot: end.saturating_add(1),
                    ..replica.resolve_reply_of(&[])
                }
            }
        }
    }

    /// One round of resolve over `start..=end`, cut to the size of one
    /// query.
    ///
    /// A slot's value is taken from the replies only when the slot was
    /// decided before the members were asked: it is in the commit prefix, a
    /// notice named it, or it is at or below `decided_through`. Any other
    /// slot is proven only by a quorum that accepted one proposal. What the
    /// replies say of applied slots raises the commit prefix for the next
    /// round.
    ///
    /// The round ends when every member has replied, or earlier once a
    /// quorum has and no further reply is needed: each slot that was decided
    /// before has its value and, unless `settle_at_quorum`, so has every
    /// other slot. A caller that proposes for what stays unproven sets
    /// `settle_at_quorum` and does not wait for a slow member.
    ///
    /// `rotation` picks among the members that hold a chosen entry, so that
    /// a later round asks another one.
    pub(crate) async fn resolve_range(
        &self,
        start: SlotIndex,
        end: SlotIndex,
        decided_through: SlotIndex,
        settle_at_quorum: bool,
        rotation: usize,
    ) -> ResolveRound {
        let replica = &self.local_replica;
        let learner = &replica.learner;
        let end = end.min(start.saturating_add(MAX_RESOLVE_QUERY_SLOTS - 1));
        let mut round = ResolveRound::default();
        if end < start {
            return round;
        }
        let local = self.local_resolve_reply(start, end).await;
        let asked = self
            .resolve_ask(start, end, decided_through, settle_at_quorum, Some(local))
            .await;

        let mut buffer = Vec::new();
        let mut wanted: Vec<(SlotIndex, PxProposalNumber)> = Vec::new();
        for slot in start..=end {
            if slot <= learner.contiguous_applied() {
                continue;
            }
            let PxSlotVerdict::Chosen(number) = asked.verdict(slot, &mut buffer) else {
                continue;
            };
            if asked.held(slot) == Some(number) {
                if !learner.is_chosen(slot) {
                    learner.update_chosen_frontier(slot, number.term);
                    round.proven += 1;
                }
            } else if learner.staged(slot).is_none() {
                wanted.push((slot, number));
            }
        }

        // A reply carries a bounded number of bytes: ask again for the rest
        // while each pass brings something.
        while !wanted.is_empty() && learner.staged_bytes() <= STAGED_BYTES_LIMIT {
            let fetched = self.resolve_fetch(&wanted, &asked, rotation).await;
            if fetched.is_empty() {
                break;
            }
            #[cfg(feature = "test-util")]
            {
                let gate = self.resolve_fetch_gate.lock().take();
                if let Some(gate) = gate {
                    let _ = gate.received.send(());
                    let _ = gate.release.await;
                }
            }
            round.proven += fetched.len() as u64;
            round.fetched += fetched.len() as u64;
            for entry in fetched {
                wanted.retain(|(slot, _)| *slot != entry.slot);
                learner.stage_chosen(entry);
            }
        }

        // What a member applied is decided: the next round may take its value.
        if let Some(applied) = asked
            .replies
            .iter()
            .map(|(_, _, reply)| reply.contiguous_applied)
            .max()
        {
            replica.advance_known_commit_slot(applied);
        }
        replica.gap_slots.lock().retain(|slot| !learner.is_chosen(*slot));
        if round.proven > 0 {
            replica.wake_apply_loop();
        }
        debug!(
            start,
            end,
            decided_through = asked.decided_through,
            replies = asked.replies.len(),
            proven = round.proven,
            fetched = round.fetched,
            "resolve round"
        );
        round
    }

    /// Ask every member what it accepted in `start..=end`.
    async fn resolve_ask(
        &self,
        start: SlotIndex,
        end: SlotIndex,
        decided_through: SlotIndex,
        settle_at_quorum: bool,
        local: Option<PxResolveQueryReply>,
    ) -> Asked {
        let replica = &self.local_replica;
        let epoch = self.membership_epoch();
        // What is known to be decided is read before any member is asked.
        let trust_local = local.is_some();
        let mut asked = Asked {
            quorum: self.quorum(),
            decided_through: if trust_local {
                decided_through.max(replica.known_commit_slot())
            } else {
                decided_through
            },
            noted: if trust_local {
                replica.gap_slots.lock().range(start..=end).copied().collect()
            } else {
                BTreeSet::new()
            },
            local: local.unwrap_or(PxResolveQueryReply {
                contiguous_applied: 0,
                trim_slot: SlotIndex::MAX,
                highest_accepted_slot: 0,
                slots: Vec::new(),
                journal_bytes: 0,
            }),
            local_voting: trust_local && replica.voting,
            replies: Vec::new(),
        };
        let mut queries: FuturesUnordered<_> = self
            .remote_replicas
            .iter()
            .filter_map(|remote| remote.as_real())
            .map(|remote| async move {
                let reply = remote.send_resolve_query(self.group_id, epoch, start, end).await;
                (remote.node_id, remote.voting, reply)
            })
            .collect();
        let mut voters = usize::from(asked.local_voting);
        let mut buffer = Vec::new();
        while let Some((member, voting, reply)) = queries.next().await {
            match reply {
                Ok(PxResolveAnswer::Reply(reply)) => {
                    voters += usize::from(voting);
                    asked.replies.push((member, voting, reply));
                }
                Ok(PxResolveAnswer::EpochMismatch { responder_epoch }) => {
                    debug!(
                        member,
                        epoch, responder_epoch, "resolve query refused: another membership epoch"
                    );
                }
                Err(error) => debug!(member, %error, "resolve query failed"),
            }
            if voters >= asked.quorum
                && (start..=end).all(|slot| {
                    matches!(asked.verdict(slot, &mut buffer), PxSlotVerdict::Chosen(_))
                        || (settle_at_quorum && !asked.decided(slot))
                })
            {
                break;
            }
        }
        asked
    }

    /// The chosen entries of `start..=end`, at most one query's worth of
    /// slots this replica has applied, for a reader of history. The
    /// acceptor's entry is used where it is the chosen proposal; any other
    /// is fetched from a member that holds it. Nothing is staged, accepted
    /// or journaled. `None` when the replies do not prove every slot, a
    /// chosen entry cannot be fetched, or the range reaches down to the
    /// membership boundary.
    pub(crate) async fn resolve_applied_range(
        &self,
        start: SlotIndex,
        end: SlotIndex,
    ) -> Option<Vec<(SlotIndex, PxLogEntry)>> {
        let replica = &self.local_replica;
        if end < start || end > replica.contiguous_applied() || end - start >= MAX_RESOLVE_QUERY_SLOTS {
            return None;
        }
        // Slots up to the boundary were decided by earlier configurations,
        // whose majorities this one need not meet: a majority of its
        // members may hold a proposal that was never chosen there.
        if start <= self.membership_boundary_slot() {
            return None;
        }
        // What this replica accepted there, from memory or its journal.
        let history = replica.accepted_history(start, end).await.ok()?;
        let local = replica.resolve_reply_of(&history);
        let mut held_entries: BTreeMap<SlotIndex, PxLogEntry> = history
            .into_iter()
            .map(|(entry, _)| (entry.slot, entry))
            .collect();
        // Applied here: every slot was decided before the members are asked.
        let asked = self.resolve_ask(start, end, end, false, Some(local)).await;
        let mut buffer = Vec::new();
        let mut entries = BTreeMap::new();
        let mut wanted: Vec<(SlotIndex, PxProposalNumber)> = Vec::new();
        for slot in start..=end {
            let PxSlotVerdict::Chosen(number) = asked.verdict(slot, &mut buffer) else {
                debug!(slot, start, end, "resolve of applied slots: a slot is not proven");
                return None;
            };
            let held = (asked.held(slot) == Some(number))
                .then(|| held_entries.remove(&slot))
                .flatten();
            match held {
                Some(entry) => {
                    entries.insert(slot, entry);
                }
                None => wanted.push((slot, number)),
            }
        }
        // Each pass asks another holder for what is still missing.
        for rotation in 0..=asked.replies.len() {
            if wanted.is_empty() {
                break;
            }
            for entry in self.resolve_fetch(&wanted, &asked, rotation).await {
                wanted.retain(|(slot, _)| *slot != entry.slot);
                entries.insert(entry.slot, entry);
            }
        }
        wanted.is_empty().then(|| entries.into_iter().collect())
    }

    /// Fetch `wanted` from members whose reply holds the same proposal.
    /// Returns the entries that arrived intact.
    async fn resolve_fetch(
        &self,
        wanted: &[(SlotIndex, PxProposalNumber)],
        asked: &Asked,
        rotation: usize,
    ) -> Vec<PxLogEntry> {
        let epoch = self.membership_epoch();
        let mut by_holder: HashMap<PxNodeId, Vec<(SlotIndex, PxProposalNumber)>> = HashMap::new();
        for (slot, number) in wanted {
            let holders = asked.holders(*slot, *number);
            if let Some(holder) = holders.get(rotation % holders.len().max(1)) {
                by_holder.entry(*holder).or_default().push((*slot, *number));
            }
        }
        let fetches = by_holder.iter().map(|(holder, wanted)| async move {
            let fetch = self
                .get_remote_replica(*holder)?
                .send_resolve_fetch(self.group_id, epoch, wanted)
                .await;
            match fetch {
                Ok(PxResolveAnswer::Reply(entries)) => Some((*holder, wanted, entries)),
                Ok(PxResolveAnswer::EpochMismatch { .. }) => None,
                Err(error) => {
                    debug!(holder, %error, "resolve fetch failed");
                    None
                }
            }
        });
        let mut intact = Vec::new();
        for (holder, wanted, entries) in futures::future::join_all(fetches).await.into_iter().flatten() {
            for entry in entries {
                let asked_for = wanted
                    .binary_search_by_key(&entry.slot, |(slot, _)| *slot)
                    .ok()
                    .map(|index| wanted[index].1);
                if asked_for != Some(entry.number()) {
                    warn!(
                        holder,
                        slot = entry.slot,
                        "resolve fetch returned another entry than asked for"
                    );
                    continue;
                }
                intact.push(entry);
            }
        }
        intact
    }
}
