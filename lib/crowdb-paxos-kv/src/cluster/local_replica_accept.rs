// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#![allow(clippy::cast_possible_truncation)]

use crate::cluster::local_replica::PxLocalReplica;
use crate::cluster::replica::PxReplicaError;
use crate::paxos::roles::{Acceptor, PxAcceptReply, PxBallot, PxLogEntry, PxPrepareReply};
use crate::paxos::PxTerm;
use crate::wal::record::WALRecord;
use std::sync::atomic::Ordering;
use tracing::debug;

impl PxLocalReplica {
    /// Phase-1 `Prepare` handler with election-term fence.
    ///
    /// Two-fence rule (term fencing + acceptor ballot fencing):
    /// - `req.term < current_term` → `PxPrepareReply::TermStale { new_term }`.
    /// - `req.term > current_term` → adopt via [`PxLocalReplica::become_follower`], then
    ///   forward to the acceptor (this replica is now in the new term).
    /// - `req.term == current_term` → forward to the acceptor unchanged.
    ///
    /// # Errors
    /// The promise could not be written to the journal: it is not given.
    pub async fn handle_prepare(
        &self,
        slot: u64,
        ballot: PxBallot,
        term: PxTerm,
    ) -> Result<PxPrepareReply, PxReplicaError> {
        let local_term = self.current_term_snapshot();
        if term < local_term {
            return Ok(PxPrepareReply::TermStale {
                slot,
                new_term: local_term,
            });
        }
        if term > local_term {
            self.become_follower(term);
        }
        // An applied slot is decided: no promise is made for it.
        if slot <= self.contiguous_applied() {
            return Ok(PxPrepareReply::Decided { slot });
        }
        let reply = self.acceptor.prepare(slot, term, ballot).await;
        // The slot may have been applied and its entry cleared between the
        // check and the promise: the promise then saw an empty slot.
        if slot <= self.contiguous_applied() {
            self.acceptor.clear_slot(slot);
            return Ok(PxPrepareReply::Decided { slot });
        }

        // Ack contract (W6): persist Promised record before replying.
        if matches!(reply, PxPrepareReply::Promised { .. }) {
            if let Some(wal) = &self.wal {
                let record = WALRecord::from_promised(wal.group_id(), term, slot, ballot);
                if let Err(e) = wal.append(&record).await {
                    tracing::error!(slot, ?ballot, error = %e, "WAL persist Promised failed");
                    return Err(PxReplicaError::Journal(e.to_string()));
                }
            }
        }

        Ok(reply)
    }

    /// [`Self::handle_prepare`] on a replica whose journal does not fail.
    ///
    /// # Panics
    /// Panics if the journal write fails.
    #[cfg(feature = "test-util")]
    pub async fn on_prepare(&self, slot: u64, ballot: PxBallot, term: PxTerm) -> PxPrepareReply {
        self.handle_prepare(slot, ballot, term)
            .await
            .expect("journal write")
    }

    /// Phase-2 `Accept` handler with election-term fence.
    ///
    /// Same two-fence rule as [`PxLocalReplica::on_prepare`] but the term lives on
    /// `entry.term` (because the accept message carries the value).
    ///
    /// # Errors
    /// The accept could not be written to the journal: it is not acknowledged.
    pub async fn handle_accept(&self, entry: &PxLogEntry) -> Result<PxAcceptReply, PxReplicaError> {
        let reply = self.on_accept_inner(entry).await;
        if matches!(reply, PxAcceptReply::Accepted { .. }) {
            self.on_accept_persist(entry).await?;
        }
        Ok(reply)
    }

    /// [`Self::handle_accept`] on a replica whose journal does not fail.
    ///
    /// # Panics
    /// Panics if the journal write fails.
    #[cfg(feature = "test-util")]
    pub async fn on_accept(&self, entry: &PxLogEntry) -> PxAcceptReply {
        self.handle_accept(entry).await.expect("journal write")
    }

    /// Acceptor CAS only — term fence + `acceptor.accept`, no WAL persist.
    /// The entry is in memory only until [`Self::on_accept_persist`] writes
    /// its record; an accept counts as a vote only after that.
    pub async fn on_accept_inner(&self, entry: &PxLogEntry) -> PxAcceptReply {
        let req_term = entry.term;
        let local_term = self.current_term_snapshot();
        if req_term < local_term {
            return PxAcceptReply::TermStale {
                slot: entry.slot,
                new_term: local_term,
            };
        }
        if req_term > local_term {
            self.become_follower(req_term);
        }
        // An applied slot is decided: nothing more is accepted for it.
        if entry.slot <= self.contiguous_applied() {
            return PxAcceptReply::Decided { slot: entry.slot };
        }

        let reply = self.acceptor.accept(entry).await;
        // Applied, and possibly cleared, between the check and the accept.
        if entry.slot <= self.contiguous_applied() {
            return PxAcceptReply::Decided { slot: entry.slot };
        }
        if matches!(reply, PxAcceptReply::Accepted { .. }) {
            // The term check above and the acceptor's CAS are two steps. A
            // vote for a later term in between promises that term every
            // slot, and its reply may already have told the candidate that
            // this slot is untouched. The entry stays in the acceptor
            // unacknowledged and without a WAL record; the proposer must not
            // count it. Either this load sees the later term, or the vote's
            // reply sees the slot: see `publish_term`.
            let local_term = self.current_term_atomic.load(Ordering::SeqCst);
            if req_term < local_term {
                return PxAcceptReply::TermStale {
                    slot: entry.slot,
                    new_term: local_term,
                };
            }
            debug!(
                replica = self.id,
                slot = entry.slot,
                round = entry.ballot.round,
                leader_id = entry.ballot.leader_id,
                term = entry.term,
                "on_accept_inner: accepted leader proposal"
            );
        }
        reply
    }

    /// WAL persist of an Accepted record. Called after [`PxLocalReplica::on_accept_inner`]
    /// when the reply is `Accepted`; completes before the reply is given (W6 contract).
    ///
    /// # Errors
    /// Returns the journal's write error; the entry is not marked durable.
    pub async fn on_accept_persist(&self, entry: &PxLogEntry) -> Result<(), PxReplicaError> {
        if let Some(wal) = &self.wal {
            let record = WALRecord::from_accepted(wal.group_id(), entry);
            if let Err(e) = wal.append(&record).await {
                tracing::error!(
                    slot = entry.slot,
                    ballot = ?entry.ballot,
                    error = %e,
                    "WAL persist Accepted failed"
                );
                return Err(PxReplicaError::Journal(e.to_string()));
            }
        }
        self.acceptor.mark_accepted_durable(entry.slot, entry.number());
        // The value may be the one a decided slot was given: the apply loop
        // takes it if a notice proved it, resolve proves it otherwise.
        // Acceptance alone does not establish chosen-ness or advance a frontier.
        if self.learner.engine().requires_contiguous_apply() {
            if self.learner.is_chosen(entry.slot) {
                self.wake_apply_loop();
            } else if entry.slot <= self.known_commit_slot.load(Ordering::Acquire) {
                self.resolve_notify.notify_one();
            }
        }
        Ok(())
    }
}
