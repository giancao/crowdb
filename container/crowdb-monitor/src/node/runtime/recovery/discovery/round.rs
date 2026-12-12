// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Aggregate addresses for one member without extending an unverified route.

use crowdb_protocol::mgmt::node::recovery::{MemberEndpoints, VerifiedMemberEndpoint};

#[derive(Default)]
pub(crate) struct Round {
    pub(crate) pending: usize,
    pub(crate) proofs: Vec<VerifiedMemberEndpoint>,
}

impl Round {
    /// Finish one address. An already established incarnation can renew at an
    /// address just verified. A replacement waits for all competing claims.
    pub(crate) fn observe(
        &mut self,
        view: &mut MemberEndpoints,
        id: u64,
        proof: Option<VerifiedMemberEndpoint>,
    ) {
        self.pending -= 1;
        if let Some(proof) = proof {
            self.proofs.push(proof);
        }
        let prior = view.member(id);
        let Some(first) = self.proofs.first() else {
            if self.pending == 0 {
                view.members.retain(|p| p.endpoint.node_id != id);
            }
            return;
        };
        if (view.observer.endpoint.node_id == id
            && self
                .proofs
                .iter()
                .any(|p| p.endpoint.boot_id != view.observer.endpoint.boot_id))
            || self.proofs.iter().any(|p| {
                p.endpoint.discovery_id != first.endpoint.discovery_id
                    || p.endpoint.boot_id != first.endpoint.boot_id
            })
        {
            view.members.retain(|p| p.endpoint.node_id != id);
            for p in &self.proofs {
                if !view.conflicts.contains(&p.endpoint.discovery_id) {
                    view.conflicts.push(p.endpoint.discovery_id.clone());
                }
            }
            return;
        }
        if self.pending != 0
            && !prior.is_some_and(|p| {
                p.endpoint.boot_id == first.endpoint.boot_id
                    && p.endpoint.discovery_id == first.endpoint.discovery_id
            })
        {
            return;
        }
        let best = prior
            .and_then(|old| {
                self.proofs
                    .iter()
                    .filter(|p| p.endpoint == old.endpoint)
                    .max_by_key(|p| p.verified_at_unix_ms)
            })
            .unwrap_or(first)
            .clone();
        view.conflicts.retain(|id| id != &best.endpoint.discovery_id);
        view.members.retain(|p| p.endpoint.node_id != id);
        view.members.push(best);
    }
}
