// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The leader of Group 0 carries out the membership operations recorded in
//! Group 0 and deletes the replicas they left behind. Every kv-server runs
//! this task; it works only while the local replica of Group 0 leads.

use std::sync::Arc;
use std::time::Duration;

use crowdb_paxos_kv_client::membership_ops::executor::{self, LeaderProbe};
use crowdb_paxos_kv_client::membership_ops::{MembershipContext, NodeDirectory};
use crowdb_paxos_kv_client::{ClientConfig, PaxosKvClient};

use crate::store_registry::PaxosKvStoreRegistry;

/// The running task. Call [`Self::stop_and_wait`] to end it.
pub struct MembershipOperationsHandle {
    stop_tx: tokio::sync::watch::Sender<bool>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl MembershipOperationsHandle {
    pub async fn stop_and_wait(mut self) {
        let _ = self.stop_tx.send(true);
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for MembershipOperationsHandle {
    fn drop(&mut self) {
        let _ = self.stop_tx.send(true);
    }
}

/// How often the leader of Group 0 looks for operations to carry out: the
/// longest an operation waits for its executor. Each look reads the
/// operation records of Group 0 once, on the leader itself.
const LOOK_EVERY: Duration = Duration::from_millis(250);

/// How often the replicas that membership operations left behind are
/// looked for.
const CLEANUP_EVERY: Duration = Duration::from_secs(30);

/// Whether the local replica of Group 0 leads it.
#[must_use]
pub fn leads_group_zero(registry: &PaxosKvStoreRegistry) -> bool {
    registry
        .get_store(0)
        .and_then(|store| store.get_group(0))
        .is_some_and(|group| group.local_replica().is_leader())
}

/// Start the task. It reaches Group 0 through this server's management
/// endpoint and the management seeds of Group 0, as the keep-alive does.
#[must_use]
pub fn spawn(
    registry: Arc<PaxosKvStoreRegistry>,
    mgmt_endpoint: String,
    group0_management_seeds: Vec<String>,
) -> MembershipOperationsHandle {
    let mut seeds = group0_management_seeds;
    if !seeds.contains(&mgmt_endpoint) {
        seeds.insert(0, mgmt_endpoint);
    }
    let client = Arc::new(PaxosKvClient::new(ClientConfig::new(seeds)));
    let ctx = MembershipContext::new(client, NodeDirectory::Registered);
    let leads: LeaderProbe = Arc::new(move || leads_group_zero(&registry));
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let task = tokio::spawn(executor::run(
        ctx,
        leads,
        LOOK_EVERY,
        Some(CLEANUP_EVERY),
        stop_rx,
    ));
    MembershipOperationsHandle {
        stop_tx,
        task: Some(task),
    }
}
