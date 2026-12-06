// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The membership change this console runs for Group 0. Group 0 records
//! no operation for its own members, so the console that receives the
//! request carries the change out; the changes of every other group are
//! submitted to Group 0, see [`super::membership_operation`].
//!
//! The request that starts a change returns once the change has passed
//! its checks; the change itself runs in a task of this process and
//! reports where it stands through the group view. The record lives in
//! memory: the next change replaces it and a restart forgets it.
//!
//! A change that Group 0 records as begun is completed, whoever began it.
//! Its installs are repeated until every member has answered, and a
//! console that sees such a record and does not run the change itself
//! takes it up after [`TAKE_UP_AFTER`].

use std::collections::HashMap;
use std::sync::Arc;

use crowdb_console_shared::cluster::{GroupChange, GroupChangeKind, GroupChangeStep, NodeId};
use crowdb_console_shared::error::{Error, Result};
use crowdb_console_shared::ops::kv_logical::{self, ChangeStep};
use crowdb_console_shared::ops::OpContext;
use crowdb_protocol::kv_membership::GroupOperationState;

use crate::state::AppState;

pub(crate) type Changes = arc_swap::ArcSwap<HashMap<(u64, u64), GroupChange>>;

/// The changes this console saw recorded as begun and does not run, by
/// group.
pub(crate) type Sightings = arc_swap::ArcSwap<HashMap<(u64, u64), Sighting>>;

/// A change this console saw recorded as begun and does not run.
#[derive(Clone, Copy)]
pub(crate) struct Sighting {
    /// The membership epoch the change installs.
    epoch: u64,
    since: std::time::Instant,
    /// How long after `since` the console takes the change up.
    wait: std::time::Duration,
}

/// How long a change stays recorded as begun before a console that does
/// not run it takes it up. A change that runs is recorded for the time its
/// members take to install an epoch and elect a leader, a few seconds;
/// this leaves its coordinator that time.
const TAKE_UP_AFTER: std::time::Duration = std::time::Duration::from_secs(15);

/// The longest a console waits before it takes up again a change that it
/// could not complete: the wait doubles with every attempt a node refused.
const TAKE_UP_AFTER_MAX: std::time::Duration = std::time::Duration::from_secs(5 * 60);

fn now_unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        })
}

/// The change this console runs or last ran for the group.
pub(crate) fn of(state: &AppState, sid: u64, gid: u64) -> Option<GroupChange> {
    state.membership_changes.load().get(&(sid, gid)).cloned()
}

fn busy(sid: u64, gid: u64) -> Error {
    Error::Conflict {
        kind: "membership change in progress for group".into(),
        id: format!("{sid}/{gid}"),
    }
}

fn running(state: &AppState, sid: u64, gid: u64) -> bool {
    of(state, sid, gid).is_some_and(|change| change.step.in_progress())
}

/// Record `change` as the group's running change, unless it has one.
fn claim(state: &AppState, sid: u64, gid: u64, change: &GroupChange) -> Result<()> {
    loop {
        let current = state.membership_changes.load_full();
        if current
            .get(&(sid, gid))
            .is_some_and(|change| change.step.in_progress())
        {
            return Err(busy(sid, gid));
        }
        let mut next = (*current).clone();
        next.insert((sid, gid), change.clone());
        let previous = state
            .membership_changes
            .compare_and_swap(&current, Arc::new(next));
        if Arc::ptr_eq(&current, &previous) {
            return Ok(());
        }
    }
}

fn update(state: &AppState, sid: u64, gid: u64, apply: impl Fn(&mut GroupChange)) {
    state.membership_changes.rcu(|current| {
        let mut next = (**current).clone();
        if let Some(change) = next.get_mut(&(sid, gid)) {
            apply(change);
        }
        Arc::new(next)
    });
}

/// Record what the running change reports. A wait reports on every poll:
/// the record is written only when the step or its sentence changed.
fn report(state: &AppState, sid: u64, gid: u64, step: ChangeStep, waiting: &str) {
    let step = GroupChangeStep::from(step);
    if of(state, sid, gid).is_some_and(|change| change.step == step && change.waiting == waiting) {
        return;
    }
    update(state, sid, gid, |change| {
        change.step = step;
        waiting.clone_into(&mut change.waiting);
    });
}

/// Record how the change ended and refresh what this console caches of the
/// nodes it touched.
async fn finish(state: &AppState, sid: u64, gid: u64, outcome: &Result<u64>, refresh: &[NodeId]) {
    match outcome {
        Ok(replica_id) => tracing::info!(s = sid, g = gid, replica = replica_id, "membership change done"),
        Err(error) => tracing::warn!(s = sid, g = gid, %error, "membership change failed"),
    }
    update(state, sid, gid, |change| {
        change.finished_unix_ms = Some(now_unix_ms());
        match outcome {
            Ok(_) => {
                change.state = GroupOperationState::Succeeded;
                change.step = GroupChangeStep::Done;
                change.waiting.clear();
            }
            Err(error) => {
                change.state = GroupOperationState::Failed;
                change.step = GroupChangeStep::Failed;
                change.error = Some(error.to_string());
            }
        }
    });
    futures::future::join_all(
        refresh
            .iter()
            .map(|node_id| crate::mgmt::refresh_node_cache(state, *node_id)),
    )
    .await;
}

fn started(kind: GroupChangeKind, replica_id: u64, node_id: NodeId, replaced: Option<u64>) -> GroupChange {
    GroupChange {
        id: None,
        state: GroupOperationState::Running,
        kind,
        replica_id: Some(replica_id),
        node_id,
        replaced_replica_id: replaced,
        step: GroupChangeStep::Preparing,
        waiting: String::new(),
        error: None,
        started_unix_ms: now_unix_ms(),
        finished_unix_ms: None,
    }
}

/// Check that a replica can be added on `node_id` and start the addition
/// in the background. Returns the change as it starts, with the id Group 0
/// gave the replica. `refresh` are nodes whose cached state is refreshed
/// when the change ends.
///
/// # Errors
/// Returns the failure of the checks, and [`Error::Conflict`] when the
/// group already has a change running in this console.
pub(crate) async fn start_add(
    state: &AppState,
    ctx: OpContext,
    (sid, gid): (u64, u64),
    node_id: NodeId,
    mut refresh: Vec<NodeId>,
) -> Result<GroupChange> {
    if running(state, sid, gid) {
        return Err(busy(sid, gid));
    }
    let plan = kv_logical::plan_add_replica(&ctx, sid, gid, node_id).await?;
    let change = started(GroupChangeKind::AddReplica, plan.replica_id, node_id, None);
    claim(state, sid, gid, &change)?;
    refresh.push(node_id);
    let state = state.clone();
    tokio::spawn(async move {
        let progress = |step: ChangeStep, waiting: &str| report(&state, sid, gid, step, waiting);
        let outcome = kv_logical::run_add_replica(&ctx, &plan, &progress).await;
        finish(&state, sid, gid, &outcome, &refresh).await;
    });
    Ok(change)
}

/// Check that the damaged replica `replica_id` can be replaced and start
/// the replacement in the background, as [`start_add`].
///
/// # Errors
/// As [`start_add`].
pub(crate) async fn start_replace(
    state: &AppState,
    ctx: OpContext,
    (sid, gid): (u64, u64),
    replica_id: u64,
    refresh: Vec<NodeId>,
) -> Result<GroupChange> {
    if running(state, sid, gid) {
        return Err(busy(sid, gid));
    }
    let plan = kv_logical::plan_replace_damaged_replica(&ctx, sid, gid, replica_id).await?;
    let change = started(
        GroupChangeKind::ReplaceReplica,
        plan.replica_id,
        plan.node_id,
        Some(replica_id),
    );
    claim(state, sid, gid, &change)?;
    let state = state.clone();
    tokio::spawn(async move {
        let progress = |step: ChangeStep, waiting: &str| report(&state, sid, gid, step, waiting);
        let outcome = kv_logical::run_replace_damaged_replica(&ctx, &plan, &progress).await;
        finish(&state, sid, gid, &outcome, &refresh).await;
    });
    Ok(change)
}

/// Start the removal of `replica_id` in the background and wait for it up
/// to `wait`. Returns whether it ended in that time; a removal that did
/// not goes on, and the group view reports where it stands.
///
/// # Errors
/// Returns the failure of a removal that ended in that time, and
/// [`Error::Conflict`] when the group has a change running in this console.
pub(crate) async fn remove(
    state: &AppState,
    ctx: OpContext,
    (sid, gid): (u64, u64),
    (replica_id, node_id): (u64, NodeId),
    refresh: Vec<NodeId>,
    wait: std::time::Duration,
) -> Result<bool> {
    let mut change = started(GroupChangeKind::RemoveReplica, replica_id, node_id, None);
    change.step = GroupChangeStep::Removing;
    claim(state, sid, gid, &change)?;
    let state_of_request = state.clone();
    let state = state.clone();
    let removal = tokio::spawn(async move {
        let progress = |step: ChangeStep, waiting: &str| report(&state, sid, gid, step, waiting);
        let outcome = kv_logical::remove_replica_reporting(&ctx, sid, gid, replica_id, &progress)
            .await
            .map(|()| replica_id);
        finish(&state, sid, gid, &outcome, &refresh).await;
        outcome
    });
    match tokio::time::timeout(wait, removal).await {
        Ok(Ok(Ok(_))) => Ok(true),
        Ok(Ok(Err(error))) => {
            // The request reports this failure itself: the group does not
            // show it as its last change.
            forget_failed(&state_of_request, sid, gid, replica_id);
            Err(error)
        }
        Ok(Err(error)) => Err(Error::Config(format!("the removal stopped: {error}"))),
        Err(_) => Ok(false),
    }
}

/// Drop the record of a removal of `replica_id` that failed.
fn forget_failed(state: &AppState, sid: u64, gid: u64, replica_id: u64) {
    state.membership_changes.rcu(|current| {
        let mut next = (**current).clone();
        let failed = next.get(&(sid, gid)).is_some_and(|change| {
            change.kind == GroupChangeKind::RemoveReplica
                && change.replica_id == Some(replica_id)
                && change.step == GroupChangeStep::Failed
        });
        if failed {
            next.remove(&(sid, gid));
        }
        Arc::new(next)
    });
}

fn sight(state: &AppState, key: (u64, u64), sighting: Option<Sighting>) {
    if sighting.is_none() && !state.membership_sightings.load().contains_key(&key) {
        return;
    }
    state.membership_sightings.rcu(|seen| {
        let mut next = (**seen).clone();
        match sighting {
            Some(sighting) => next.insert(key, sighting),
            None => next.remove(&key),
        };
        Arc::new(next)
    });
}

/// Told what the membership record of a group names as begun and not
/// completed, each time the record is read. A change this console does not
/// run and has seen recorded for [`TAKE_UP_AFTER`] is taken up: its
/// coordinator stopped. The installs of a recorded change can be repeated
/// by any number of coordinators. A change this console took up and a node
/// refused is taken up again after twice the wait, up to
/// [`TAKE_UP_AFTER_MAX`].
pub(crate) fn observe(
    state: &AppState,
    (sid, gid): (u64, u64),
    recorded: Option<kv_logical::RecordedChange>,
) {
    let key = (sid, gid);
    let Some(recorded) = recorded else {
        return sight(state, key, None);
    };
    if running(state, sid, gid) {
        return;
    }
    let now = std::time::Instant::now();
    let seen = state.membership_sightings.load().get(&key).copied();
    let wait = match seen {
        Some(seen) if seen.epoch == recorded.epoch => {
            if now.duration_since(seen.since) < seen.wait {
                return;
            }
            seen.wait
        }
        _ => {
            let first = Sighting {
                epoch: recorded.epoch,
                since: now,
                wait: TAKE_UP_AFTER,
            };
            return sight(state, key, Some(first));
        }
    };
    let (kind, step) = if recorded.adds {
        (GroupChangeKind::AddReplica, GroupChangeStep::Promoting)
    } else {
        (GroupChangeKind::RemoveReplica, GroupChangeStep::Removing)
    };
    let mut change = started(kind, recorded.replica_id, recorded.node_id, None);
    change.step = step;
    if claim(state, sid, gid, &change).is_err() {
        return;
    }
    tracing::info!(
        s = sid,
        g = gid,
        replica = recorded.replica_id,
        epoch = recorded.epoch,
        adds = recorded.adds,
        "taking up a membership change that is recorded as begun and not completed"
    );
    let state = state.clone();
    tokio::spawn(async move {
        let progress = |step: ChangeStep, waiting: &str| report(&state, sid, gid, step, waiting);
        let outcome = match state.op_context().await {
            Ok(ctx) => kv_logical::finish_recorded_change(&ctx, sid, gid, &progress)
                .await
                .map(|_| recorded.replica_id),
            Err(error) => Err(error),
        };
        // A change that could not be completed is looked at again later.
        let again = outcome.is_err().then(|| Sighting {
            epoch: recorded.epoch,
            since: std::time::Instant::now(),
            wait: (wait * 2).min(TAKE_UP_AFTER_MAX),
        });
        sight(&state, key, again);
        finish(&state, sid, gid, &outcome, &[recorded.node_id]).await;
    });
}

/// Look at the membership record of Group 0 once, when the console
/// starts, and again after [`TAKE_UP_AFTER`]: a change that is still
/// recorded as begun then was left by a coordinator that stopped, and is
/// taken up. The changes of the other groups are the leader of Group 0's.
pub(crate) async fn take_up_what_was_left(state: AppState) {
    for pass in 0..2 {
        if pass > 0 {
            tokio::time::sleep(TAKE_UP_AFTER + std::time::Duration::from_secs(1)).await;
        }
        let Ok(ctx) = state.op_context().await else {
            return;
        };
        let Ok(record) = ctx.membership().read(0, 0).await else {
            return;
        };
        if let Some(recorded) = record.and_then(|record| kv_logical::change_of(record.record())) {
            observe(&state, (0, 0), Some(recorded));
        }
    }
}
