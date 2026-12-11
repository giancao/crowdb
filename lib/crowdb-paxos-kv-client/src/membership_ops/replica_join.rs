// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Snapshot/WAL catch-up before changing the existing voting set.

use crate::mgmt::{Error, Result, ServerClient};
use crate::GroupMembershipSnapshot;
use crowdb_protocol::kv_membership::{uninstalled_majority, GroupMembership, GroupMembershipState};
use crowdb_protocol::mgmt::{GroupStatus, RemoteReplicaInfo};
use std::time::Duration;

use super::change_progress::Reporter;

/// The record of the cluster's deployment in Group 0. A replica of Group 0
/// joins under the bootstrap identity it names.
pub const CLUSTER_KEY: &[u8] = b"/deployment/cluster";

/// What a replica that joins Group 0 needs of the deployment record.
#[derive(serde::Deserialize)]
struct Deployment {
    identity: crowdb_protocol::mgmt::SystemBootstrapIdentity,
}

pub(super) async fn bootstrap(
    ctx: &super::MembershipContext,
) -> Result<Option<crowdb_protocol::mgmt::SystemBootstrapIdentity>> {
    match ctx
        .kv()
        .get(0, 0, CLUSTER_KEY, crate::ReadMode::Linearizable, None)
        .await?
    {
        crate::GetOutcome::Found { value, .. } => {
            let deployment: Deployment =
                serde_json::from_slice(&value).map_err(|error| Error::Config(error.to_string()))?;
            Ok(Some(deployment.identity))
        }
        crate::GetOutcome::NotFound => Ok(None),
    }
}

async fn group(client: &ServerClient, sid: u64, gid: u64) -> Result<GroupStatus> {
    client
        .topology()
        .await?
        .into_iter()
        .find(|store| store.store_id == sid)
        .and_then(|store| store.groups.into_iter().find(|group| group.group_id == gid))
        .ok_or_else(|| Error::Config(format!("group {sid}/{gid} absent on {}", client.base_url())))
}

/// The confirmed leader a replica joins from: its endpoint, and the
/// membership boundary of the epoch it is in. The joining replica catches
/// up in that epoch under the same boundary.
pub(super) async fn source(peers: &[(ServerClient, String)], sid: u64, gid: u64) -> Result<(String, u64)> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        for (client, endpoint) in peers {
            let observed = group(client, sid, gid).await?;
            if observed.leader_id != 0 && observed.leader_id == observed.local_replica_id {
                return Ok((endpoint.clone(), observed.membership_boundary_slot));
            }
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(Error::Config("snapshot source has no confirmed leader".into()));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Have the leader decide and apply every slot up to `boundary`, so that a
/// snapshot taken from it covers what the last membership change fixed.
pub(super) async fn decided_through(
    peers: &[(ServerClient, String)],
    sid: u64,
    gid: u64,
    boundary: u64,
    report: Reporter<'_>,
) -> Result<()> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        report.say(&format!(
            "waiting for the leader to decide the slots up to {boundary}"
        ));
        for (client, _) in peers {
            let Ok(result) = client.decide_through(sid, gid, boundary).await else {
                continue;
            };
            if result.leader && result.done {
                let applied = group(client, sid, gid)
                    .await?
                    .read_state
                    .map_or(0, |state| state.contiguous_applied);
                if applied >= boundary {
                    return Ok(());
                }
            }
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(Error::Config(format!(
                "no leader decided the slots up to the membership boundary {boundary} within 10 seconds"
            )));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// How long a replica below a membership boundary may show the same applied
/// slot before the wait for it is given up. A wait that moves has no limit.
const STALL: Duration = Duration::from_secs(10);

/// Wait until the replica behind `client` holds the slots up to `boundary`
/// durably, and return its status.
///
/// While its applied slot is below the boundary the wait lasts as long as
/// that slot moves; `deciders` are asked to have the open slots decided.
/// Once it has applied the boundary the replica is asked for a persistent
/// flush: its own maintenance may not persist for minutes.
async fn durable_through(
    client: &ServerClient,
    sid: u64,
    gid: u64,
    boundary: u64,
    who: &str,
    deciders: &[ServerClient],
    report: Reporter<'_>,
) -> Result<GroupStatus> {
    let mut best: Option<u64> = None;
    let mut moved = tokio::time::Instant::now();
    loop {
        let status = group(client, sid, gid).await?;
        if status.durable_slot >= boundary {
            return Ok(status);
        }
        let applied = status
            .read_state
            .as_ref()
            .ok_or_else(|| Error::Config(format!("{who} does not report its applied slot")))?
            .contiguous_applied;
        if applied >= boundary {
            report.say(&format!(
                "waiting for {who} to persist slot {boundary}: durable {}",
                status.durable_slot
            ));
            // `None`: the round has not ended yet, look again.
            if let Some(durable) = client.flush(sid, gid, true).await? {
                if durable < boundary {
                    return Err(Error::Config(format!(
                        "{who} applied slot {applied}, and its persistent flush covers slot {durable}, below the membership boundary {boundary}"
                    )));
                }
            }
        } else {
            report.say(&format!(
                "waiting for {who} to apply slot {boundary}: applied {applied}"
            ));
            if best.map_or(true, |best| applied > best) {
                best = Some(applied);
                moved = tokio::time::Instant::now();
            } else if moved.elapsed() >= STALL {
                return Err(Error::Config(format!(
                    "{who} has stayed at applied slot {applied} for {} seconds, below the membership boundary {boundary}",
                    STALL.as_secs()
                )));
            }
            // Slots up to the boundary may still be open: the change that
            // fixed it did not wait for a leader. The leader decides them.
            for decider in deciders {
                if decider
                    .decide_through(sid, gid, boundary)
                    .await
                    .is_ok_and(|result| result.leader)
                {
                    break;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Wait until the joining replica may be promoted: a voter holds, durably,
/// every slot an earlier configuration may have decided, and decides none
/// of them with this one. What the group chose after the boundary reaches
/// it as it reaches any member.
pub(super) async fn catch_up(
    target: &ServerClient,
    sid: u64,
    gid: u64,
    replica_id: u64,
    boundary: Option<u64>,
    report: Reporter<'_>,
) -> Result<()> {
    let who = format!("replica {replica_id}");
    durable_through(target, sid, gid, boundary.unwrap_or(0), &who, &[], report)
        .await
        .map(|_| ())
}

/// Install the next membership epoch with the joining replica as a voter:
/// on the existing members first, then on the joining replica, whose own
/// entry in the install is what makes it vote. Installed before the
/// members that answer, its term would rise to the new epoch's and end the
/// tenure of the leader they still follow.
pub(super) async fn promote(
    members: &MemberClients,
    target: &ServerClient,
    sid: u64,
    gid: u64,
    remote: &RemoteReplicaInfo,
    (epoch, boundary): (u64, Option<u64>),
    report: Reporter<'_>,
) -> Result<()> {
    let voting = RemoteReplicaInfo {
        voting: true,
        ..remote.clone()
    };
    let order: Vec<(u64, &ServerClient)> = members
        .iter()
        .map(|(replica_id, client)| (*replica_id, client))
        .chain(std::iter::once((remote.replica_id, target)))
        .collect();
    install_on_each(epoch, &order, report, |client| {
        client.add_remote_replicas_at_epoch(sid, gid, std::slice::from_ref(&voting), epoch, boundary)
    })
    .await
}

/// Whether a failed install of a recorded change is repeated: the member's
/// node did not answer, or answered that it cannot serve the request now.
/// What a node refuses is returned.
fn install_is_repeated(error: &Error) -> bool {
    match error {
        Error::NodeUnreachable { .. } => true,
        Error::UpstreamRpc { status, .. } => !status.contains(": HTTP 4"),
        _ => false,
    }
}

/// Run one step of a change that is recorded as `Installing` on one node,
/// `what` naming the node and what it is to do. A recorded change only
/// goes forward: a step whose node does not answer is repeated without
/// end, at the intervals of [`group_zero_write`], and every failure is
/// reported and logged. The members' installs go through
/// [`install_on_each`], where one of them does not hold the others.
pub(super) async fn installed<F, Fut>(what: &str, report: Reporter<'_>, mut install: F) -> Result<()>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    let mut interval = POST_INSTALL_RETRY_FIRST;
    let mut attempt = 1u64;
    loop {
        let error = match install().await {
            Ok(()) => return Ok(()),
            Err(error) if install_is_repeated(&error) => error,
            Err(error) => return Err(error),
        };
        tracing::warn!(
            what,
            attempt,
            retry_in_ms = u64::try_from(interval.as_millis()).unwrap_or(u64::MAX),
            %error,
            "an install of a recorded membership change failed; it is repeated until the node answers"
        );
        report.say(&format!("waiting for {what}: no answer, attempt {attempt}"));
        tokio::time::sleep(interval).await;
        interval = (interval * 2).min(POST_INSTALL_RETRY_MAX);
        attempt += 1;
    }
}

/// `ids` as the progress sentences name them: `replica 2`, `replicas 2, 3`.
fn replicas(ids: &[u64]) -> String {
    let names: Vec<String> = ids.iter().map(u64::to_string).collect();
    let noun = if ids.len() == 1 { "replica" } else { "replicas" };
    format!("{noun} {}", names.join(", "))
}

/// The sentence for the installs of `epoch`: who has installed and who has not.
fn installing(epoch: u64, done: &[u64], pending: &[u64]) -> String {
    match (done.is_empty(), pending.is_empty()) {
        (true, _) => format!("installing epoch {epoch}: {} pending", replicas(pending)),
        (false, true) => format!("installing epoch {epoch}: {} done", replicas(done)),
        (false, false) => format!(
            "installing epoch {epoch}: {} done, {} pending",
            replicas(done),
            replicas(pending)
        ),
    }
}

/// Install `epoch` of a change that is recorded as `Installing` on
/// `members`, in their order, `install` making the request of one member.
///
/// A recorded change only goes forward, and a member whose node does not
/// answer does not hold the others: every member is asked once, and those
/// that did not answer are asked again, round after round without end, at
/// the intervals of [`group_zero_write`]. Every failure is reported and
/// logged. With a majority of the new configuration installed the group
/// elects a leader in the new epoch while the rest is waited for; the
/// installs are done when the last member has answered. What a node
/// refuses is returned.
pub(super) async fn install_on_each<'a, F, Fut>(
    epoch: u64,
    members: &[(u64, &'a ServerClient)],
    report: Reporter<'_>,
    install: F,
) -> Result<()>
where
    F: Fn(&'a ServerClient) -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    let mut installed = vec![false; members.len()];
    let ids = |installed: &[bool], wanted: bool| -> Vec<u64> {
        members
            .iter()
            .zip(installed)
            .filter(|(_, done)| **done == wanted)
            .map(|((replica_id, _), _)| *replica_id)
            .collect()
    };
    let mut interval = POST_INSTALL_RETRY_FIRST;
    let mut attempt = 1u64;
    loop {
        for (index, (replica_id, client)) in members.iter().enumerate() {
            if installed[index] {
                continue;
            }
            if attempt == 1 {
                report.say(&installing(
                    epoch,
                    &ids(&installed, true),
                    &ids(&installed, false),
                ));
            }
            match install(client).await {
                Ok(()) => installed[index] = true,
                Err(error) if install_is_repeated(&error) => tracing::warn!(
                    replica = *replica_id,
                    epoch,
                    attempt,
                    retry_in_ms = u64::try_from(interval.as_millis()).unwrap_or(u64::MAX),
                    %error,
                    "an install of a recorded membership change failed; it is repeated until the node answers"
                ),
                Err(error) => return Err(error),
            }
        }
        let unanswered = ids(&installed, false);
        if unanswered.is_empty() {
            return Ok(());
        }
        report.say(&format!(
            "waiting for {} to install epoch {epoch}: no answer, attempt {attempt}",
            replicas(&unanswered)
        ));
        tokio::time::sleep(interval).await;
        interval = (interval * 2).min(POST_INSTALL_RETRY_MAX);
        attempt += 1;
    }
}

/// A member of a membership change with the client of its node. The clients
/// are resolved before the change is recorded: while the members install
/// the next epoch the group has no leader, and when the group that changes
/// is Group 0 nothing can be read from it then.
pub(super) type MemberClients = [(u64, ServerClient)];

/// The next change may begin: every member of the current configuration
/// that stays in the next one holds the slots up to the boundary the last
/// change fixed, and a leader lease granted before that boundary was fixed
/// has run out. A replica that is joining is not among `staying`: it was
/// held to the boundary before this change began, as a non-voting member.
pub(super) async fn ready_for_next_change(
    current: &GroupMembership,
    staying: &MemberClients,
    report: Reporter<'_>,
) -> Result<()> {
    let Some(boundary) = current.boundary_slot else {
        return Ok(());
    };
    let (sid, gid) = (current.store_id, current.group_id);
    let deciders: Vec<ServerClient> = staying.iter().map(|(_, client)| client.clone()).collect();
    let mut wait_ms = 0;
    for (replica_id, client) in staying {
        let who = format!("replica {replica_id}");
        let status = durable_through(client, sid, gid, boundary, &who, &deciders, report).await?;
        wait_ms = wait_ms.max(status.membership_change_wait_ms);
    }
    // This coordinator does not know when the boundary was fixed: it waits
    // the whole time a lease can outlive its last renewal.
    let lease_ends = tokio::time::Instant::now() + Duration::from_millis(wait_ms);
    loop {
        let left = lease_ends.saturating_duration_since(tokio::time::Instant::now());
        if left.is_zero() {
            return Ok(());
        }
        report.say(&format!(
            "waiting for the lease of the previous configuration: {:.1} s left",
            left.as_secs_f64()
        ));
        tokio::time::sleep(left.min(Duration::from_millis(100))).await;
    }
}

/// How long a write to Group 0 waits for Group 0 to elect a leader after one
/// of its members stepped down to be removed. It must exceed a leader lease
/// plus an election timeout of the production election profile (3 s and up
/// to 2 s): the members that stay only campaign once the lease has run out.
const STEP_DOWN_ELECTION: Duration = Duration::from_secs(15);

/// Whether a failed write to Group 0 says no more than that Group 0 has no
/// leader the client can reach.
fn group_zero_has_no_leader(error: &Error) -> bool {
    use crate::Error as Kv;
    matches!(
        error,
        Error::KvClient(
            Kv::RetriesExhausted { .. } | Kv::NoLeader { .. } | Kv::NotLeader { .. } | Kv::Transport { .. }
        )
    )
}

/// Run a write to Group 0 that follows the step-down of a member that is
/// being removed. When that member led Group 0, Group 0 has no leader until
/// the members that stay elect one, which takes longer than a client retries
/// a write. Nothing of the change is recorded yet, so the wait is bounded:
/// after [`STEP_DOWN_ELECTION`] the failure is returned and the membership
/// is as it was. `write` must be repeatable.
pub(super) async fn after_step_down<T, F, Fut>(report: Reporter<'_>, mut write: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    let given_up = tokio::time::Instant::now() + STEP_DOWN_ELECTION;
    loop {
        match write().await {
            Err(error) if group_zero_has_no_leader(&error) && tokio::time::Instant::now() < given_up => {
                tracing::info!(%error, "a write to Group 0 waits for Group 0 to elect a leader");
                report.say("waiting for Group 0 to elect a leader");
                tokio::time::sleep(POST_INSTALL_RETRY_FIRST).await;
            }
            result => return result,
        }
    }
}

/// The first interval between two attempts of a write to Group 0 that
/// follows an install. It doubles after every attempt that fails, up to
/// [`POST_INSTALL_RETRY_MAX`].
pub(super) const POST_INSTALL_RETRY_FIRST: Duration = Duration::from_millis(200);

/// The longest interval between two attempts. The attempts do not end: a
/// change whose members have installed only goes forward, and a write that
/// was given up would not be made when Group 0 answers again.
pub(super) const POST_INSTALL_RETRY_MAX: Duration = Duration::from_secs(5 * 60);

/// Whether a failed write to Group 0 is repeated. Everything is, except
/// what Group 0 or the client decided about the record itself: a lost
/// condition, a record that does not decode, a request that cannot be sent.
fn group_zero_write_is_repeated(error: &Error) -> bool {
    use crate::Error as Kv;
    match error {
        Error::KvClient(inner) => !matches!(
            inner,
            Kv::MembershipConflict { .. }
                | Kv::CasFailed { .. }
                | Kv::OwnerConflict { .. }
                | Kv::SysdataDecode { .. }
                | Kv::SysdataKeyParse(_)
                | Kv::InvalidEndpoint { .. }
                | Kv::NoSeeds
                | Kv::JournalScanGcGap
        ),
        _ => false,
    }
}

/// How many of `members` answer for the group and how many of those report
/// a leader, for the log of a write that waits for Group 0.
async fn members_seen(members: &MemberClients, sid: u64, gid: u64) -> String {
    let mut answering = 0;
    let mut with_leader = 0;
    for (_, client) in members {
        if let Ok(status) = group(client, sid, gid).await {
            answering += 1;
            if status.leader_id != 0 {
                with_leader += 1;
            }
        }
    }
    format!(
        "{answering} of {} members answer, {with_leader} report a leader",
        members.len()
    )
}

/// Run a write to Group 0 that follows the install of `sid`/`gid` on
/// `members`. The install ends the tenure of that group's leader. When the
/// group is Group 0, nothing can be written until it has elected a leader
/// in the new epoch; for any other group Group 0 is writable all along and
/// the write goes through at once.
///
/// A write that fails is repeated without end, at intervals that double up
/// to [`POST_INSTALL_RETRY_MAX`], and every failure is logged with what the
/// members report. The members have installed: the change can only be
/// completed. `write` must be repeatable; the writes passed here read what
/// is recorded before they write. A failure that is a decision about the
/// record is returned.
pub(super) async fn group_zero_write<T, F, Fut>(
    what: &str,
    members: &MemberClients,
    sid: u64,
    gid: u64,
    report: Reporter<'_>,
    mut write: F,
) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    let started = tokio::time::Instant::now();
    let mut interval = POST_INSTALL_RETRY_FIRST;
    let mut attempt = 1u64;
    loop {
        let error = match write().await {
            Ok(written) => {
                if attempt > 1 {
                    tracing::info!(
                        s = sid,
                        g = gid,
                        what,
                        attempt,
                        waited_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                        "write to Group 0 after the install went through"
                    );
                }
                return Ok(written);
            }
            Err(error) if group_zero_write_is_repeated(&error) => error,
            Err(error) => return Err(error),
        };
        // Read before the log record is built: its fields are not held
        // across an await.
        let seen = members_seen(members, sid, gid).await;
        tracing::warn!(
            s = sid,
            g = gid,
            what,
            attempt,
            retry_in_ms = u64::try_from(interval.as_millis()).unwrap_or(u64::MAX),
            members = %seen,
            %error,
            "write to Group 0 after the install failed; it is repeated until Group 0 accepts it"
        );
        report.say(&format!(
            "waiting for Group 0 to accept the records of the change: {seen}, attempt {attempt}"
        ));
        tokio::time::sleep(interval).await;
        interval = (interval * 2).min(POST_INSTALL_RETRY_MAX);
        attempt += 1;
    }
}

/// Whether `now` is the record `installing` completed: the same epoch over
/// the same members, ready.
fn completed_by_another(installing: &GroupMembership, now: &GroupMembership) -> bool {
    now.installation == GroupMembershipState::Ready
        && now.epoch == installing.epoch
        && now.members == installing.members
}

/// Finish an installed change: fix its boundary from what the installed
/// members report and record it with `Ready`. The slots up to the boundary
/// are decided by the leader of the new epoch; [`ready_for_next_change`]
/// sees to it before the next change, this one does not wait for it.
pub(super) async fn finish_change(
    ctx: &super::MembershipContext,
    installing: &GroupMembershipSnapshot,
    members: &MemberClients,
    report: Reporter<'_>,
) -> Result<()> {
    let record = installing.record();
    let GroupMembershipState::Installing { previous_members } = &record.installation else {
        return Ok(());
    };
    let (sid, gid) = (record.store_id, record.group_id);
    let mut boundary = record.boundary_slot.unwrap_or(0);
    let mut installed = Vec::new();
    for (replica_id, client) in members {
        if !record
            .members
            .iter()
            .any(|member| member.replica_id == *replica_id)
        {
            continue;
        }
        let Ok(status) = group(client, sid, gid).await else {
            continue;
        };
        if status.membership_epoch == record.epoch {
            boundary = boundary.max(status.membership_boundary_report);
            installed.push((*replica_id, client));
        }
    }
    // The members of the configuration before that did not install must
    // not be able to form one of its majorities.
    let installed_ids: Vec<u64> = installed.iter().map(|(replica_id, _)| *replica_id).collect();
    if uninstalled_majority(previous_members, &installed_ids) {
        return Err(Error::Config(format!(
            "membership epoch {} is installed on too few members to fix its boundary",
            record.epoch
        )));
    }
    group_zero_write(
        "complete the membership record",
        members,
        sid,
        gid,
        report,
        || async {
            let authority = ctx.membership();
            match authority.complete(installing, Some(boundary)).await {
                Ok(_) => Ok(()),
                // Another coordinator of this change may have completed it,
                // with the boundary it read: any of them is at or above
                // what the members that installed had seen.
                Err(error) => match authority.read(sid, gid).await {
                    Ok(Some(now)) if completed_by_another(record, now.record()) => Ok(()),
                    _ => Err(Error::from(error)),
                },
            }
        },
    )
    .await?;
    // Deciding the slots up to the boundary takes the leader the new epoch
    // elects. The change does not wait for that election: a leader that is
    // there is asked once, and the next change asks again before it begins.
    for (_, client) in &installed {
        if let Ok(result) = client.decide_through(sid, gid, boundary).await {
            if result.leader {
                break;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::membership_ops::{no_progress, ChangeStep};
    use std::cell::RefCell;
    use tokio::time::Instant;

    #[tokio::test(start_paused = true)]
    async fn acknowledged_members_are_skipped_as_unanswered_installs_back_off() {
        let first = ServerClient::new("http://127.0.0.1:1").unwrap();
        let pending = ServerClient::new("http://127.0.0.1:2").unwrap();
        let delays_ms = [
            200u64, 400, 800, 1600, 3_200, 6_400, 12_800, 25_600, 51_200, 102_400, 204_800, 300_000, 300_000,
        ];
        let acknowledged = RefCell::new(Vec::new());
        let retried = RefCell::new(Vec::new());
        let report = Reporter::new(ChangeStep::Promoting, &no_progress);
        install_on_each(7, &[(1, &first), (2, &pending)], report, |client| async {
            if std::ptr::eq(client, &first) {
                acknowledged.borrow_mut().push(Instant::now());
                return Ok(());
            }
            let mut attempts = retried.borrow_mut();
            attempts.push(Instant::now());
            if attempts.len() <= delays_ms.len() {
                return Err(Error::NodeUnreachable {
                    node_id: "2".into(),
                    reason: "offline".into(),
                });
            }
            Ok(())
        })
        .await
        .unwrap();
        let attempts = retried.into_inner();
        assert_eq!(acknowledged.into_inner(), [attempts[0]]);
        let intervals: Vec<_> = attempts
            .windows(2)
            .map(|pair| (pair[1] - pair[0]).as_millis())
            .collect();
        assert_eq!(intervals, delays_ms.map(u128::from));
    }
}
