// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Carries out the membership operations recorded in Group 0.
//!
//! The leader of Group 0 runs [`run`]. It takes every operation that is in
//! progress and has no executor in this process, and carries it out with
//! the steps of this module, writing into the record how far it is. An
//! operation is decided from what Group 0 holds, not from what an executor
//! remembers: a leader that takes over an operation its predecessor left
//! goes on from the membership record and the operation record.

use std::collections::HashMap;
use std::hash::{BuildHasher, Hasher};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crowdb_protocol::kv_membership::{
    ChangeStep, GroupMembership, GroupMembershipState, GroupOperation, GroupOperationKind,
    GroupOperationState,
};
use tokio::sync::watch;

use super::{
    finish_recorded_change, plan_add_replica, plan_replace_damaged_replica, remove_replica_reporting,
    remove_unreachable_replica, run_add_replica, run_replace_damaged_replica, ChangeProgress,
    MembershipContext,
};
use crate::mgmt::{Error, Result};
use crate::GroupOperationSnapshot;

/// Whether this process leads Group 0 now.
pub type LeaderProbe = Arc<dyn Fn() -> bool + Send + Sync>;

/// How often an executor looks whether it still leads Group 0 and whether
/// the step it is in has changed.
const WATCH_EVERY: Duration = Duration::from_millis(200);

/// The shortest time between two writes of the same step's progress, and
/// between two looks for a request to cancel.
const REPORT_EVERY: Duration = Duration::from_secs(2);

/// How often one execution decides anew what the operation needs. Each
/// pass completes a recorded change or makes one attempt.
const PASSES: usize = 6;

/// The longest an executor waits before it reads Group 0 again after a
/// read failed. The wait starts at [`WATCH_EVERY`] and doubles.
const READ_AGAIN_MAX: Duration = Duration::from_secs(5);

/// A number an executor writes into the record it takes, to tell its own
/// writes from another executor's.
fn executor_number() -> u64 {
    std::collections::hash_map::RandomState::new()
        .build_hasher()
        .finish()
        | 1
}

fn now_unix_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |elapsed| {
        u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
    })
}

/// Why an executor stopped working on an operation before its steps ended.
enum Interrupted {
    /// Another executor holds the record, or this process no longer leads.
    Lost,
    /// The submitter asked for the operation to be cancelled.
    Cancel,
}

/// The record this executor holds, with what it needs to write it.
struct Held<'a> {
    ctx: &'a MembershipContext,
    leads: &'a LeaderProbe,
    snapshot: GroupOperationSnapshot,
}

impl<'a> Held<'a> {
    fn record(&self) -> &GroupOperation {
        self.snapshot.record()
    }

    /// Write `change` into the record. A write that lost to a request to
    /// cancel is repeated over that request.
    async fn write(&mut self, change: impl Fn(&mut GroupOperation)) -> std::result::Result<(), Interrupted> {
        loop {
            let mut record = self.record().clone();
            change(&mut record);
            match self.ctx.operations().update(&self.snapshot, record).await {
                Ok(written) => {
                    if written.revision() <= self.snapshot.revision() {
                        tracing::warn!(
                            s = written.record().store_id,
                            g = written.record().group_id,
                            id = written.record().id,
                            read_revision = self.snapshot.revision(),
                            revision = written.revision(),
                            "a write of a membership operation is not after the record it replaced"
                        );
                    }
                    self.snapshot = written;
                    return Ok(());
                }
                Err(crate::Error::OperationConflict { .. }) => self.read_again().await?,
                Err(error) => {
                    tracing::warn!(%error, "the record of a membership operation was not written");
                    if !(self.leads)() {
                        return Err(Interrupted::Lost);
                    }
                    tokio::time::sleep(WATCH_EVERY).await;
                }
            }
        }
    }

    /// Read the record another party wrote. It is still this executor's
    /// when it names this executor and runs: the other write was a request
    /// to cancel.
    async fn read_again(&mut self) -> std::result::Result<(), Interrupted> {
        let (store_id, group_id) = (self.record().store_id, self.record().group_id);
        let now = match self.ctx.operations().read(store_id, group_id).await {
            Ok(Some(now)) => now,
            Ok(None) => {
                tracing::info!(
                    s = store_id,
                    g = group_id,
                    "the record of a membership operation is gone"
                );
                return Err(Interrupted::Lost);
            }
            Err(error) => {
                tracing::info!(s = store_id, g = group_id, %error, "the record of a membership operation was not read again");
                return Err(Interrupted::Lost);
            }
        };
        let mine = now.record().id == self.record().id
            && now.record().executor == self.record().executor
            && now.record().state == GroupOperationState::Running;
        if !mine {
            // Said with what was found: an executor that stops here ends
            // nothing, and the next one decides from this record.
            tracing::info!(
                s = store_id,
                g = group_id,
                id = self.record().id,
                executor = self.record().executor,
                revision = self.snapshot.revision(),
                found_id = now.record().id,
                found_executor = now.record().executor,
                found_state = ?now.record().state,
                found_revision = now.revision(),
                "the record of a membership operation is no longer this executor's"
            );
            return Err(Interrupted::Lost);
        }
        self.snapshot = now;
        Ok(())
    }

    /// Watch over `work`: write its progress into the record, and end when
    /// this executor may not go on. `work` is dropped then, which sends no
    /// further request.
    async fn watch(&mut self, progress: watch::Receiver<(Option<ChangeStep>, String)>) -> Interrupted {
        let mut written = tokio::time::Instant::now();
        let mut looked = tokio::time::Instant::now();
        loop {
            tokio::time::sleep(WATCH_EVERY).await;
            if !(self.leads)() {
                return Interrupted::Lost;
            }
            let (step, waiting) = progress.borrow().clone();
            let next_step = step != self.record().step;
            let next_text = waiting != self.record().waiting && written.elapsed() >= REPORT_EVERY;
            if next_step || next_text {
                let reported = self
                    .write(|record| {
                        record.step = step;
                        record.waiting.clone_from(&waiting);
                    })
                    .await;
                if let Err(interrupted) = reported {
                    return interrupted;
                }
                written = tokio::time::Instant::now();
                looked = written;
            } else if looked.elapsed() >= REPORT_EVERY {
                looked = tokio::time::Instant::now();
                let (store_id, group_id) = (self.record().store_id, self.record().group_id);
                if let Ok(Some(now)) = self.ctx.operations().read(store_id, group_id).await {
                    if now.revision() != self.snapshot.revision() && self.read_again().await.is_err() {
                        return Interrupted::Lost;
                    }
                }
            }
            if self.record().cancel_requested {
                return Interrupted::Cancel;
            }
        }
    }

    /// Run `work` with its progress written into the record.
    async fn run<T, F, Fut>(&mut self, work: F) -> std::result::Result<Result<T>, Interrupted>
    where
        F: FnOnce(&'a MembershipContext, ChangeProgressOwned) -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        let (sender, receiver) = watch::channel((self.record().step, self.record().waiting.clone()));
        let report: ChangeProgressOwned = Arc::new(move |step: ChangeStep, waiting: &str| {
            sender.send_if_modified(|current| {
                if current.0 == Some(step) && current.1 == waiting {
                    return false;
                }
                *current = (Some(step), waiting.to_owned());
                true
            });
        });
        let ctx = self.ctx;
        let work = work(ctx, report);
        tokio::select! {
            ended = work => Ok(ended),
            interrupted = self.watch(receiver) => Err(interrupted),
        }
    }

    /// End the operation as `state`.
    async fn end(&mut self, state: GroupOperationState, error: Option<String>) {
        let ended = self
            .write(|record| {
                record.state = state;
                record.error.clone_from(&error);
                record.waiting.clear();
                record.finished_unix_ms = (!state.in_progress()).then(now_unix_ms);
            })
            .await;
        if ended.is_ok() {
            let record = self.record();
            tracing::info!(
                s = record.store_id,
                g = record.group_id,
                id = record.id,
                state = ?record.state,
                error = record.error.as_deref().unwrap_or(""),
                "membership operation ended"
            );
        } else {
            let record = self.record();
            tracing::info!(
                s = record.store_id,
                g = record.group_id,
                id = record.id,
                state = ?state,
                "the end of a membership operation was not recorded: this executor no longer holds it"
            );
        }
    }
}

/// The progress receiver of a step, owned: the executor hands it to the
/// work it watches over.
type ChangeProgressOwned = Arc<dyn Fn(ChangeStep, &str) + Send + Sync>;

fn progress(report: &ChangeProgressOwned) -> ChangeProgress<'_> {
    report.as_ref()
}

fn not_found(error: &Error) -> bool {
    matches!(error, Error::NotFound { .. })
}

/// What the group holds of an operation: the replica ids of its members,
/// the member on a node, and whether a change is recorded as begun.
struct Standing {
    members: Vec<(u64, u64)>,
    installing: Option<GroupMembership>,
}

impl Standing {
    async fn read(ctx: &MembershipContext, store_id: u64, group_id: u64) -> Result<Self> {
        let recorded = ctx.membership().read(store_id, group_id).await?;
        let Some(recorded) = recorded else {
            let replicas = ctx.sysmd().list_replicas_in_group(store_id, group_id).await?;
            return Ok(Self {
                members: replicas
                    .iter()
                    .map(|replica| (replica.replica_id, replica.node_id))
                    .collect(),
                installing: None,
            });
        };
        let record = recorded.record();
        Ok(Self {
            members: record
                .members
                .iter()
                .map(|member| (member.replica_id, member.node_id))
                .collect(),
            installing: matches!(record.installation, GroupMembershipState::Installing { .. })
                .then(|| record.clone()),
        })
    }

    /// As [`Self::read`], repeated for as long as Group 0 does not answer
    /// and this process leads it: a read that fails says nothing about the
    /// operation. A record that cannot be decoded does not get better and
    /// is returned as the error.
    async fn read_while_leading(held: &Held<'_>) -> std::result::Result<Result<Self>, Interrupted> {
        let (store_id, group_id) = (held.record().store_id, held.record().group_id);
        let mut wait = WATCH_EVERY;
        loop {
            let error = match Self::read(held.ctx, store_id, group_id).await {
                Ok(standing) => return Ok(Ok(standing)),
                Err(error @ Error::KvClient(crate::Error::SysdataDecode { .. })) => return Ok(Err(error)),
                Err(error) => error,
            };
            if !(held.leads)() {
                return Err(Interrupted::Lost);
            }
            tracing::warn!(s = store_id, g = group_id, %error, "the membership of a group was not read");
            tokio::time::sleep(wait).await;
            wait = (wait * 2).min(READ_AGAIN_MAX);
        }
    }

    /// What the group holds once no write of a change can still arrive. A
    /// step that failed or was dropped may have sent the conditional write
    /// that records its change; the membership record is written over
    /// first, so that write loses, and what is read then stays.
    async fn settled(ctx: &MembershipContext, store_id: u64, group_id: u64) -> Result<Self> {
        ctx.membership().fence(store_id, group_id).await?;
        Self::read(ctx, store_id, group_id).await
    }

    fn member(&self, replica_id: u64) -> bool {
        self.members.iter().any(|(id, _)| *id == replica_id)
    }

    fn member_on(&self, node_id: u64) -> Option<u64> {
        self.members
            .iter()
            .find(|(_, node)| *node == node_id)
            .map(|(id, _)| *id)
    }
}

/// Carry out the operation of `store_id`/`group_id` that Group 0 records
/// as in progress. Returns when the operation has ended, has stopped, or
/// is no longer this executor's.
pub async fn execute(ctx: &MembershipContext, leads: &LeaderProbe, store_id: u64, group_id: u64) {
    if !leads() {
        return;
    }
    let Ok(Some(found)) = ctx.operations().read(store_id, group_id).await else {
        return;
    };
    let before = found.record().clone();
    if !matches!(
        before.state,
        GroupOperationState::Submitted | GroupOperationState::Running
    ) {
        return;
    }
    let mut taken = before.clone();
    taken.state = GroupOperationState::Running;
    taken.executor = executor_number();
    taken.error = None;
    // Lost to another executor: the operation is its.
    let Ok(snapshot) = ctx.operations().update(&found, taken).await else {
        return;
    };
    // A write is a slot of Group 0 after the one it replaced. One that is
    // not was answered without being written, and what is read next is the
    // record as it was before.
    if snapshot.revision() <= found.revision() {
        tracing::warn!(
            s = store_id,
            g = group_id,
            id = before.id,
            read_revision = found.revision(),
            revision = snapshot.revision(),
            "the write that took a membership operation is not after the record it replaced"
        );
    }
    let mut held = Held { ctx, leads, snapshot };
    // An executor before this one may have ended anywhere, and may still
    // be at it: what it writes of the membership on what it read loses.
    let taken_over = before.executor != 0;
    if taken_over {
        if let Err(error) = ctx.membership().fence(store_id, group_id).await {
            tracing::warn!(s = store_id, g = group_id, %error, "a membership operation was not taken over");
            return;
        }
    }
    tracing::info!(
        s = store_id,
        g = group_id,
        id = before.id,
        kind = ?before.kind,
        taken_over,
        executor = held.record().executor,
        read_revision = found.revision(),
        revision = held.snapshot.revision(),
        "membership operation taken"
    );
    let outcome = carry_out(&mut held, taken_over).await;
    match outcome {
        Ok(Ended::Done) => held.end(GroupOperationState::Succeeded, None).await,
        Ok(Ended::Failed(error)) => held.end(GroupOperationState::Failed, Some(error)).await,
        Ok(Ended::Stopped(error)) => held.end(GroupOperationState::Stopped, Some(error)).await,
        Ok(Ended::Cancelled) => held.end(GroupOperationState::Cancelled, None).await,
        Err(Interrupted::Lost | Interrupted::Cancel) => {
            tracing::info!(
                s = store_id,
                g = group_id,
                id = before.id,
                "membership operation left: this executor no longer holds it"
            );
        }
    }
}

enum Ended {
    Done,
    /// Nothing of the operation is recorded: what it began is rolled back.
    Failed(String),
    /// Its change is recorded and cannot be carried on.
    Stopped(String),
    Cancelled,
}

/// Decide from what Group 0 holds what the operation needs, do it, and
/// decide again, until it has ended.
async fn carry_out(held: &mut Held<'_>, taken_over: bool) -> std::result::Result<Ended, Interrupted> {
    let (ctx, store_id, group_id) = (held.ctx, held.record().store_id, held.record().group_id);
    // Whether something of this operation may have been done already: then
    // a goal that is reached is this operation's doing.
    let mut begun = taken_over;
    let mut last_error = String::from("the operation did not come to an end");
    for _ in 0..PASSES {
        let standing = match Standing::read_while_leading(held).await? {
            Ok(standing) => standing,
            // Nothing is rolled back on a record that cannot be read: an
            // operation that has done something waits for the operator.
            Err(error) if begun => return Ok(Ended::Stopped(error.to_string())),
            Err(error) => return Ok(Ended::Failed(error.to_string())),
        };
        // A removal without the replica's node completes a recorded change
        // itself: it neither asks nor waits for that node, as completing
        // the change the usual way would.
        let without_node = matches!(
            held.record().kind,
            GroupOperationKind::RemoveReplica {
                unreachable: true,
                ..
            }
        );
        if let Some(record) = standing.installing.as_ref().filter(|_| !without_node) {
            let operation = held.record();
            if let Err(error) = super::submission::check_recorded_install(
                record,
                operation.kind,
                operation.node_id.zip(operation.replica_id),
            ) {
                return Ok(Ended::Failed(error.to_string()));
            }
        }
        if standing.installing.is_some() && held.record().cancel_requested {
            // A recorded change only goes forward: a cancel comes too late.
            held.write(|record| record.cancel_requested = false).await?;
        }
        if standing.installing.is_some() && !without_node {
            let finished = held
                .run(|ctx, report| async move {
                    finish_recorded_change(ctx, store_id, group_id, progress(&report)).await
                })
                .await;
            match finished {
                Ok(Ok(_)) => {
                    begun = true;
                    continue;
                }
                Ok(Err(error)) => return Ok(Ended::Stopped(error.to_string())),
                Err(Interrupted::Cancel) => continue,
                Err(Interrupted::Lost) => return Err(Interrupted::Lost),
            }
        }
        let attempt = match one_attempt(held, &standing, begun).await {
            Ok(attempt) => attempt,
            Err(Interrupted::Lost) => return Err(Interrupted::Lost),
            Err(Interrupted::Cancel) => {
                begun = true;
                if let Some(now) = not_recorded(ctx, store_id, group_id).await {
                    discard_attempt(held, &now).await;
                    return Ok(Ended::Cancelled);
                }
                continue;
            }
        };
        begun = true;
        match attempt {
            Ok(true) => return Ok(Ended::Done),
            Ok(false) => {}
            Err(error) => {
                if let Some(now) = not_recorded(ctx, store_id, group_id).await {
                    discard_attempt(held, &now).await;
                    return Ok(Ended::Failed(error.to_string()));
                }
                // A change that is recorded is completed in the next pass.
                last_error = error.to_string();
            }
        }
    }
    Ok(match not_recorded(ctx, store_id, group_id).await {
        Some(now) => {
            discard_attempt(held, &now).await;
            Ended::Failed(last_error)
        }
        None => Ended::Stopped(last_error),
    })
}

/// What the group holds when it is certain that no change of it is
/// recorded as begun, now or by a write still on its way: only then an
/// attempt is rolled back. `None` when a change is recorded, and when
/// Group 0 does not tell: nothing is rolled back on that.
async fn not_recorded(ctx: &MembershipContext, store_id: u64, group_id: u64) -> Option<Standing> {
    match Standing::settled(ctx, store_id, group_id).await {
        Ok(now) if now.installing.is_none() => Some(now),
        Ok(_) => None,
        Err(error) => {
            tracing::warn!(s = store_id, g = group_id, %error, "whether a change is recorded was not read");
            None
        }
    }
}

/// Delete what an attempt of the operation left behind: the replica it
/// created, when the group did not take it as a member.
async fn discard_attempt(held: &Held<'_>, standing: &Standing) {
    let record = held.record();
    let adds = !matches!(record.kind, GroupOperationKind::RemoveReplica { .. });
    let Some(replica_id) = record.replica_id.filter(|id| adds && !standing.member(*id)) else {
        return;
    };
    let removed = remove_replica_reporting(
        held.ctx,
        record.store_id,
        record.group_id,
        replica_id,
        &super::no_progress,
    )
    .await;
    if let Err(error) = removed.as_ref().map_err(|error| (not_found(error), error)) {
        if !error.0 {
            tracing::warn!(replica_id, error = %error.1, "what an attempt left is not deleted yet");
        }
    }
}

/// Make one attempt at what the operation still needs. Returns whether the
/// operation has reached its goal; `Ok(false)` asks for another pass.
async fn one_attempt(
    held: &mut Held<'_>,
    standing: &Standing,
    begun: bool,
) -> std::result::Result<Result<bool>, Interrupted> {
    let (store_id, group_id) = (held.record().store_id, held.record().group_id);
    let add_on = match held.record().kind {
        GroupOperationKind::RemoveReplica {
            replica_id,
            unreachable,
        } => {
            let removed = held
                .run(|ctx, report| async move {
                    if unreachable {
                        remove_unreachable_replica(ctx, store_id, group_id, replica_id, progress(&report))
                            .await
                    } else {
                        remove_replica_reporting(ctx, store_id, group_id, replica_id, progress(&report)).await
                    }
                })
                .await?;
            return Ok(match removed {
                // The replica is gone: an executor before this one removed it.
                Err(error) if begun && not_found(&error) => Ok(true),
                other => other.map(|()| true),
            });
        }
        GroupOperationKind::AddReplica { node_id } => node_id,
        GroupOperationKind::ReplaceReplica { replica_id } if standing.member(replica_id) => {
            let plan = match plan_replace_damaged_replica(held.ctx, store_id, group_id, replica_id).await {
                Ok(plan) => plan,
                Err(error) => return Ok(Err(error)),
            };
            held.write(|record| {
                record.node_id = Some(plan.node_id);
                record.replica_id = Some(plan.replica_id);
            })
            .await?;
            let replaced =
                held.run(|ctx, report| async move {
                    run_replace_damaged_replica(ctx, &plan, progress(&report)).await
                })
                .await?;
            return Ok(replaced.map(|_| true));
        }
        GroupOperationKind::ReplaceReplica { replica_id } => match held.record().node_id {
            Some(node_id) => node_id,
            None => {
                return Ok(Err(Error::NotFound {
                    kind: "replica".into(),
                    id: replica_id.to_string(),
                }))
            }
        },
    };
    // The group has a member on the node: an attempt before this one, or an
    // executor before this one, added it.
    if let Some(added) = standing.member_on(add_on).filter(|_| begun) {
        discard_attempt(held, standing).await;
        held.write(|record| record.replica_id = Some(added)).await?;
        return Ok(Ok(true));
    }
    discard_attempt(held, standing).await;
    let plan = match plan_add_replica(held.ctx, store_id, group_id, add_on).await {
        Ok(plan) => plan,
        Err(error) => return Ok(Err(error)),
    };
    let replica_id = plan.replica_id;
    held.write(|record| {
        record.node_id = Some(add_on);
        record.replica_id = Some(replica_id);
    })
    .await?;
    let added = held
        .run(|ctx, report| async move { run_add_replica(ctx, &plan, progress(&report)).await })
        .await?;
    Ok(added.map(|_| true))
}

/// Carry out the membership operations of Group 0 for as long as `stop`
/// is not set: every `period`, while this process leads Group 0, take the
/// operations in progress that no task of this process is at. With
/// `cleanup`, the replicas that operations left behind are deleted at that
/// interval.
pub async fn run(
    ctx: MembershipContext,
    leads: LeaderProbe,
    period: Duration,
    cleanup: Option<Duration>,
    mut stop: watch::Receiver<bool>,
) {
    let mut running: HashMap<(u64, u64), tokio::task::JoinHandle<()>> = HashMap::new();
    let mut cleaning: Option<tokio::task::JoinHandle<()>> = None;
    let mut cleaned = tokio::time::Instant::now();
    let mut tick = tokio::time::interval(period);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            changed = stop.changed() => {
                if changed.is_err() || *stop.borrow() {
                    break;
                }
            }
        }
        running.retain(|_, task| !task.is_finished());
        if !leads() {
            continue;
        }
        let operations = match ctx.operations().list().await {
            Ok(operations) => operations,
            Err(error) => {
                tracing::debug!(%error, "the membership operations were not read");
                continue;
            }
        };
        let due = cleanup.is_some_and(|every| cleaned.elapsed() >= every);
        if due
            && cleaning
                .as_ref()
                .map_or(true, tokio::task::JoinHandle::is_finished)
        {
            cleaned = tokio::time::Instant::now();
            let ctx = ctx.clone();
            cleaning = Some(tokio::spawn(async move {
                super::cleanup::clean(&ctx).await;
            }));
        }
        for operation in operations {
            let group = (operation.store_id, operation.group_id);
            let open = matches!(
                operation.state,
                GroupOperationState::Submitted | GroupOperationState::Running
            );
            if !open || running.contains_key(&group) {
                continue;
            }
            let (ctx, leads) = (ctx.clone(), Arc::clone(&leads));
            running.insert(
                group,
                tokio::spawn(async move { execute(&ctx, &leads, group.0, group.1).await }),
            );
        }
    }
    for task in running.into_values().chain(cleaning) {
        task.abort();
    }
}
