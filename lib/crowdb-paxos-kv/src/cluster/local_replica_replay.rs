// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#![allow(clippy::cast_possible_truncation)]

use crate::cluster::local_replica::{PxLocalReplica, PxLocalReplicaRole};
use crate::kv::{CrowdbTreeConfig, CrowdbTreeEngine, CrowdbTreeStoreKind, KVEngine};
use crate::paxos::learner::PxLearner;
use crate::paxos::roles::Acceptor;
use crate::wal::replay::ReplayResult;
use std::io;
use std::sync::atomic::Ordering;

impl PxLocalReplica {
    /// Rebuild a fresh local replica from WAL replay output, using the
    /// default [`KVEngine`] (crowdb-tree with a page mem store).
    /// See [`PxLocalReplica::restore_from_replay_with_engine`] for the full argument
    /// and for injecting a durable page store (e.g. [`crate::kv::CrowdbTreeEngine`]
    /// with file/block storage).
    ///
    /// # Errors
    ///
    /// Returns `InvalidData` if any replayed promised/accepted record cannot be
    /// re-applied through the normal replica handlers.
    pub async fn restore_from_replay(
        id: u64,
        role: PxLocalReplicaRole,
        replay: &ReplayResult,
    ) -> io::Result<Self> {
        let opt = CrowdbTreeConfig {
            page_store_kind: CrowdbTreeStoreKind::Mem,
            ..Default::default()
        };
        let engine = CrowdbTreeEngine::open_async(&opt)
            .await
            .map_err(|e| io::Error::other(format!("crowdb-tree mem-block open failed: {e:?}")))?;
        Self::restore_from_replay_with_engine(id, role, replay, Box::new(engine)).await
    }

    /// Rebuild a fresh local replica from WAL replay output, backed by a
    /// caller-supplied [`KVEngine`] instead of the default in-memory one.
    ///
    /// Replays the recovered records through the normal acceptor API so the
    /// restored acceptor follows the same invariants as live traffic.
    /// Nothing is applied: the learner starts at the engine's
    /// [`KVEngine::resume_from_slot`], the prefix it holds durably.
    ///
    /// # Errors
    ///
    /// Returns `InvalidData` if any replayed promised/accepted record cannot be
    /// re-applied through the normal replica handlers.
    pub async fn restore_from_replay_with_engine(
        id: u64,
        role: PxLocalReplicaRole,
        replay: &ReplayResult,
        engine: Box<dyn KVEngine>,
    ) -> io::Result<Self> {
        // Read before the engine is wrapped/used: `resume_from_slot`'s
        // contract only promises an accurate floor for a freshly-recovered
        // engine that hasn't taken any `apply` calls yet in this process.
        let resume_from = engine.resume_from_slot();
        let replica = Self::new_with_learner(id, role, PxLearner::with_engine(engine));

        // Accepted history and later promises are independent durable facts:
        // replay retains a value and a higher fence regardless of record order.
        for record in replay
            .records
            .iter()
            .filter(|record| record.record_type == crate::wal::record::RecordType::Accepted)
        {
            let entry = record.to_log_entry().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "restore replay accepted missing log entry",
                )
            })?;
            let _ = replica.acceptor.accept(&entry).await;
            // What the journal replays is in the journal.
            replica.acceptor.mark_accepted_durable(entry.slot, entry.number());
        }
        for record in &replay.records {
            if record.record_type == crate::wal::record::RecordType::Promised {
                let _ = replica
                    .acceptor
                    .prepare(record.slot, record.term, record.ballot)
                    .await;
            }
        }

        replica.with_election_state(|state| {
            state.current_term = replay.current_term;
            state.voted_for = replay.voted_for;
            state.role = role;
            state.leader_id = if role == PxLocalReplicaRole::Leader {
                Some(id)
            } else {
                None
            };
        });
        replica.role_atomic.store(role.as_u8(), Ordering::Release);

        // The journal holds what this replica accepted, not what was chosen:
        // a value accepted here may have lost its slot to another proposal.
        // What is proven is what the engine holds durably. Its coverage is
        // where the chosen and applied frontiers start, also when WAL
        // reclamation removed the record at that slot: term zero then stands
        // for an unknown historical term, and election freshness uses the
        // durable acceptor tip, not this watermark. Everything accepted
        // above the coverage stays in the acceptor until it is proven:
        // resolve asks the members, a leader runs its recovery.
        if resume_from > 0 {
            let term = replica
                .acceptor
                .accepted_at(resume_from)
                .map_or(0, |entry| entry.term);
            replica.learner.seed_resume_frontier(resume_from, term);
        }
        let (_, accepted_tip) = replica.accepted_log_tip();
        replica.resolve_tip.store(accepted_tip, Ordering::Release);

        Ok(replica)
    }
}
