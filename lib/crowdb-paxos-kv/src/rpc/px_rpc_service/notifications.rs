// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::{
    debug, spawn_group_request, Arc, FBBatchChosenNotification, FBChosenNotification, PxBallot, PxRpcService,
    RpcServer, ServerRequest,
};
use crate::paxos::roles::PxProposalNumber;

impl PxRpcService {
    // ── ChosenNotification (fire-and-forget) ─────────────────────

    #[allow(clippy::needless_pass_by_value, reason = "make_handler uniform signature")]
    pub(super) fn handle_chosen_notice(&self, req: ServerRequest, _server: &Arc<RpcServer>) {
        let Ok(fb_req) = flatbuffers::root::<FBChosenNotification>(req.control()) else {
            debug!("chosen notice: invalid flatbuffer");
            return;
        };
        let group_id = fb_req.group_id();
        let slot = fb_req.slot();
        let term = fb_req.term();
        let leader_id = fb_req.leader_id();
        let ballot_round = fb_req.ballot_round();

        let Some(group) = self.store.get_group(group_id) else {
            debug!(slot, term, "chosen notice dropped (group not found)");
            return;
        };
        // The term is part of the number: every term's steady-state proposals
        // use the same ballot round.
        let chosen = PxProposalNumber::new(term, PxBallot::new(ballot_round, leader_id));
        spawn_group_request(
            &self.rt,
            "chosen_notice",
            self.store.store_id,
            group_id,
            group.local_replica().id,
            async move {
                let proven = group.local_replica().on_chosen_notice(slot, chosen);
                debug!(slot, term, leader_id, ballot_round, proven, "chosen notification");
            },
        );
    }

    // ── BatchChosenNotification (fire-and-forget) ────────────────

    #[allow(clippy::needless_pass_by_value, reason = "make_handler uniform signature")]
    pub(super) fn handle_batch_chosen(&self, req: ServerRequest, _server: &Arc<RpcServer>) {
        let Ok(fb_req) = flatbuffers::root::<FBBatchChosenNotification>(req.control()) else {
            debug!("batch chosen: invalid flatbuffer");
            return;
        };
        let group_id = fb_req.group_id();
        let start_slot = fb_req.start_slot();
        let end_slot = fb_req.end_slot();
        let term = fb_req.term();
        let leader_id = fb_req.leader_id();
        let ballot_round = fb_req.ballot_round();

        let Some(group) = self.store.get_group(group_id) else {
            debug!("batch chosen dropped (group not found)");
            return;
        };
        // The term is part of the number: every term's steady-state proposals
        // use the same ballot round.
        let chosen = PxProposalNumber::new(term, PxBallot::new(ballot_round, leader_id));
        spawn_group_request(
            &self.rt,
            "batch_chosen",
            self.store.store_id,
            group_id,
            group.local_replica().id,
            async move {
                let replica = group.local_replica();
                let advanced_count = (start_slot..=end_slot)
                    .filter(|slot| replica.on_chosen_notice(*slot, chosen))
                    .count();
                debug!(
                    group_id,
                    start_slot,
                    end_slot,
                    term,
                    leader_id,
                    ballot_round,
                    advanced_count,
                    "batch chosen notification applied"
                );
            },
        );
    }
}
