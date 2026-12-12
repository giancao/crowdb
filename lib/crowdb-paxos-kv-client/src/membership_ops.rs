// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The steps of the membership operations of a group.
//!
//! They read and write Group 0 and send requests to the management API of
//! the nodes. The leader of Group 0 runs them for the operations recorded
//! in Group 0, which the consoles submit; a console runs them for the
//! members of Group 0 itself.

mod change_progress;
pub mod cleanup;
mod context;
pub mod executor;
mod group_wiring;
mod publication;
mod replica;
mod replica_join;
mod replica_rollback;
pub mod resume_system;
pub mod submission;

pub use change_progress::{no_progress, ChangeProgress, ChangeStep, ProgressLines};
pub use context::{MembershipContext, MembershipTiming, NodeDirectory};
pub use group_wiring::{create_local, resolve, rollback, wire};
pub use publication::{complete_initial, group, initial_membership, remove, replica_value, store};
pub use replica::{
    add_replica, change_of, check_add_replica, check_remove_replica, check_remove_unreachable_replica,
    check_replace_damaged_replica, detach_damaged_replica, ensure_replica_store, finish_recorded_change,
    plan_add_replica, plan_replace_damaged_replica, recorded_change, refresh_node_endpoints, remove_replica,
    remove_replica_reporting, remove_unreachable_replica, replace_damaged_replica, run_add_replica,
    run_replace_damaged_replica, DetachedDamagedReplica, PlannedAddition, PlannedReplacement, RecordedChange,
};
pub use replica_join::CLUSTER_KEY;

use crate::mgmt::{Error, Result, ServerClient};
use change_progress::Reporter;

/// Run a write to Group 0 as a write that follows an install is run: it is
/// repeated until Group 0 accepts it.
///
/// # Errors
/// Returns what `write` returns once it is no longer repeated.
pub async fn repeat_group_zero_write<T, F, Fut>(write: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    let report = Reporter::new(ChangeStep::Promoting, &no_progress);
    replica_join::group_zero_write("write", &[], 0, 0, report, write).await
}

/// Build a client from a node's live management registration.
///
/// # Errors
/// Fails when the node has no kv-server registered.
pub async fn server_client(ctx: &MembershipContext, node_id: u64) -> Result<ServerClient> {
    let url = ctx.node_mgmt_url(node_id).await?;
    ServerClient::new(&url).map_err(|e| Error::UpstreamRpc {
        node_id: url,
        status: format!("client build: {e}"),
    })
}

/// Whether a node answered that what the request names is not there.
#[must_use]
pub fn already_absent(error: &Error) -> bool {
    matches!(error, Error::UpstreamRpc { status, .. } if status.contains("HTTP 404"))
}

/// Resolve the crowdb-rpc endpoint for a store on a node by calling
/// the node's `/topology` endpoint. Returns `None` if the store is not
/// hosted on the node or has no `listen_addr`.
async fn rpc_endpoint_for_store(ctx: &MembershipContext, node_id: u64, store_id: u64) -> Option<String> {
    let client = server_client(ctx, node_id).await.ok()?;
    let stores = client.topology().await.ok()?;
    for s in &stores {
        if s.store_id == store_id {
            if let Some(addr) = &s.listen_addr {
                return client.resolve_rpc_endpoint(addr).ok();
            }
        }
    }
    None
}
