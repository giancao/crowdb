// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Connection routes never change durable membership or voting configuration.

use super::group::PxGroup;
use std::{collections::BTreeMap, net::SocketAddr};

impl PxGroup {
    /// Apply a complete verified route view to existing remote identities.
    /// Missing routes block outgoing calls rather than reusing an unverified IP.
    /// The remotes whose address the management API gave in this run and
    /// the monitor has not verified yet.
    #[must_use]
    pub fn supplied_remote_ids(&self) -> Vec<u64> {
        self.remote_replicas
            .iter()
            .filter_map(|remote| remote.as_real())
            .filter(|remote| remote.endpoint_supplied())
            .map(|remote| remote.node_id)
            .collect()
    }

    pub fn set_recovery_routes(&self, routes: &BTreeMap<u64, SocketAddr>) {
        for remote in &self.remote_replicas {
            if let Some(remote) = remote.as_real() {
                remote.set_recovery_endpoint(routes.get(&remote.node_id).copied());
            }
        }
    }
}
