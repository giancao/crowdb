// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Peer proof and payload retrieval for an isolated WAL under repair.

use super::{Asked, PxGroup, PxSlotVerdict, SlotIndex, MAX_RESOLVE_QUERY_SLOTS};
use crate::wal::SegmentRepairWal;
use std::collections::BTreeMap;
use std::io;

/// Evidence from one bounded query. Unknown slots cannot authorize erasing
/// the old tail or resuming a previous replica identity.
#[derive(Debug, PartialEq, Eq)]
pub struct SegmentRecoveryWindow {
    pub last_queried: SlotIndex,
    pub peer_tip: SlotIndex,
    pub trusted_quorum: bool,
    pub written: usize,
    pub missing_payloads: usize,
    pub unproven: Vec<SlotIndex>,
}

impl PxGroup {
    /// Repairs one slot window of an unpublished WAL from peer evidence.
    /// The original slot, proposal number and bytes enter a new local segment
    /// as Accepted. This never proposes, votes, or applies to the running Tree.
    /// Ordinary resolve and `JournalScan` do not call this operation.
    ///
    /// # Errors
    /// Refuses an earlier membership, inconsistent payload, or failed WAL write.
    pub async fn repair_segment_window(
        &self,
        wal: &mut SegmentRepairWal,
        start: SlotIndex,
        end: SlotIndex,
    ) -> io::Result<SegmentRecoveryWindow> {
        if wal.group_id() != self.group_id
            || start == 0
            || start > end
            || start <= self.membership_boundary_slot()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid WAL repair group, range or membership boundary",
            ));
        }
        let epoch = self.membership_epoch();
        let end = end.min(start.saturating_add(MAX_RESOLVE_QUERY_SLOTS - 1));
        let peer_tip = |round: &Asked| {
            round
                .replies
                .iter()
                .map(|(_, _, reply)| reply.highest_accepted_slot.max(reply.contiguous_applied))
                .max()
                .unwrap_or(0)
        };
        let mut asked = self.resolve_ask(start, end, 0, false, None).await;
        let first_tip = peer_tip(&asked);
        let applied = asked
            .replies
            .iter()
            .map(|(_, _, reply)| reply.contiguous_applied)
            .max()
            .unwrap_or(0);
        if applied >= start {
            // What this first round learned was chosen before *the next*
            // query; replies collected before the decision cannot select it.
            asked = self.resolve_ask(start, end, applied, false, None).await;
        }
        let tip = first_tip.max(peer_tip(&asked));
        let mut result = SegmentRecoveryWindow {
            last_queried: end,
            peer_tip: tip,
            trusted_quorum: asked.replies.iter().filter(|(_, voting, _)| *voting).count() >= asked.quorum,
            written: 0,
            missing_payloads: 0,
            unproven: Vec::new(),
        };
        let mut votes = Vec::new();
        let mut wanted = BTreeMap::new();
        for slot in start..=end.min(tip) {
            if let PxSlotVerdict::Chosen(number) = asked.verdict(slot, &mut votes) {
                if !wal.holds(slot, number) {
                    wanted.insert(slot, number);
                }
            } else {
                result.unproven.push(slot);
            }
        }
        // One holder can return only part of a large request. Drain its
        // bounded replies, rotating to other holders when it stops helping.
        for rotation in 0..asked.replies.len() {
            while !wanted.is_empty() {
                let remaining: Vec<_> = wanted.iter().map(|(slot, number)| (*slot, *number)).collect();
                let entries: Vec<_> = self
                    .resolve_fetch(&remaining, &asked, rotation)
                    .await
                    .into_iter()
                    .filter(|entry| wanted.get(&entry.slot) == Some(&entry.number()))
                    .collect();
                if entries.is_empty() {
                    break;
                }
                if self.membership_epoch() != epoch {
                    return Err(io::Error::other("WAL repair membership changed during fetch"));
                }
                wal.write_chosen(&entries).await?;
                for entry in &entries {
                    wanted.remove(&entry.slot);
                }
                result.written += entries.len();
            }
        }
        if self.membership_epoch() != epoch {
            return Err(io::Error::other("WAL repair membership changed during query"));
        }
        result.missing_payloads = wanted.len();
        result.unproven.extend(wanted.into_keys());
        result.unproven.sort_unstable();
        Ok(result)
    }
}
