// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Membership changes that follow each other while the group is written
//! to. They are submitted to Group 0 the way a console submits them and
//! carried out by its leader. The test watches what every node reports of
//! its replica and holds each change to the rules that make it safe: the
//! members of the next configuration hold the last boundary durably before
//! the next epoch is installed, a replica that joins does not vote before
//! that, and a lease granted before the last boundary was fixed has run
//! out.
//!
//! An operation is Group 0's: the console that submitted it may stop, and
//! so may the leader of Group 0 that carries it out.

mod peer_partition;
mod production_defaults;

use super::web_replicas::{assert_each_replica_holds, group_on, put};
use super::web_voters::setup;
use crate::common::management::request;
use crowdb_console_shared::clients::http::ServerClient;
use crowdb_console_shared::ops::kv_logical;
use crowdb_console_shared::ops::OpContext;
use crowdb_paxos_kv_client::membership_ops::submission::{self, Followed};
use crowdb_paxos_kv_client::{ClientConfig, GetOutcome, PaxosKvClient, ReadMode};
use crowdb_protocol::kv_membership::{
    GroupMembership, GroupMembershipState, GroupOperation, GroupOperationKind, GroupOperationState,
};
use reqwest::Method;
use serde_json::json;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const STORE: u64 = 7;
const GROUP: u64 = 70;

/// What a node answered about its replica of the group, and when the
/// answer arrived.
#[derive(Clone, Copy, Debug)]
struct Sample {
    received: Instant,
    node: u64,
    replica: u64,
    epoch: u64,
    durable: u64,
    voting: bool,
    leader: bool,
}

impl Sample {
    fn assert_durable(&self, what: &str, boundary: u64, next: u64) {
        assert!(
            self.durable >= boundary,
            "{what}: node {} held slot {} durably, below the boundary {boundary}, when epoch {next} was installed",
            self.node, self.durable
        );
    }
}

async fn observe(server: &ServerClient, node: u64) -> Option<Sample> {
    let stores = server.topology().await.ok()?;
    let group = stores
        .iter()
        .filter(|store| store.store_id == STORE)
        .flat_map(|store| &store.groups)
        .find(|group| group.group_id == GROUP)?;
    Some(Sample {
        received: Instant::now(),
        node,
        replica: group.local_replica_id,
        epoch: group.membership_epoch,
        durable: group.durable_slot,
        voting: group.local_replica.voting,
        leader: group.local_replica.role == "leader",
    })
}

/// The answers of every node, asked for about fifty times a second.
pub(super) struct Watch {
    samples: Arc<Mutex<Vec<Sample>>>,
    ended: Arc<AtomicBool>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Watch {
    pub(super) fn start(servers: &[ServerClient]) -> Self {
        let samples = Arc::new(Mutex::new(Vec::new()));
        let ended = Arc::new(AtomicBool::new(false));
        let tasks = servers
            .iter()
            .zip(1_u64..)
            .map(|(server, node)| {
                let (server, samples, ended) = (server.clone(), Arc::clone(&samples), Arc::clone(&ended));
                tokio::spawn(async move {
                    while !ended.load(Ordering::Acquire) {
                        if let Some(sample) = observe(&server, node).await {
                            samples.lock().unwrap().push(sample);
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
            })
            .collect();
        Self {
            samples,
            ended,
            tasks,
        }
    }

    fn seen(&self) -> Vec<Sample> {
        self.samples.lock().unwrap().clone()
    }

    /// The last answer of each node.
    fn latest(&self) -> Vec<Sample> {
        let seen = self.seen();
        let latest = |node: u64| seen.iter().rev().find(|sample| sample.node == node);
        (1..=5).filter_map(latest).copied().collect()
    }

    /// The first answer of a leader in `epoch`, waited for up to ten seconds.
    async fn leader_in(&self, epoch: u64) -> Sample {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let leader = self
                .seen()
                .into_iter()
                .find(|sample| sample.leader && sample.epoch == epoch);
            if let Some(leader) = leader {
                return leader;
            }
            assert!(
                Instant::now() < deadline,
                "no leader in epoch {epoch}: {:?}",
                self.latest()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// The replica that led the group in the last answers.
    fn leader_now(&self) -> u64 {
        let latest = self.latest();
        let leader = latest.iter().find(|sample| sample.leader);
        leader.map_or_else(
            || panic!("the group has no leader: {latest:?}"),
            |sample| sample.replica,
        )
    }

    /// A replacement that resumes from an older Tree must cross the same
    /// durable boundary as a fresh learner before anyone installs its epoch.
    pub(super) fn assert_replacement(
        &self,
        node: u64,
        status: &crowdb_protocol::mgmt::GroupStatus,
        initial: u64,
    ) {
        let boundary = status.membership_boundary_slot;
        let next = status.membership_epoch;
        assert!(
            initial < boundary,
            "the recovered Tree at {initial} already covered boundary {boundary}"
        );
        let seen = self.seen();
        let install = seen
            .iter()
            .filter(|s| s.epoch == next)
            .map(|s| s.received)
            .min()
            .expect("a voter reported the replacement epoch");
        let last = seen
            .iter()
            .filter(|s| s.node == node && s.replica == status.local_replica_id && s.received < install)
            .max_by_key(|s| s.received)
            .expect("the replacement answered as a learner before installation");
        assert!(!last.voting && last.epoch + 1 == next, "{last:?}");
        last.assert_durable("replacement from a local Tree", boundary, next);
        eprintln!(
            "replacement on node {node}: Tree {initial}, durable {} before epoch {next}, required {boundary}",
            last.durable
        );
    }

    pub(super) async fn end(self) {
        self.ended.store(true, Ordering::Release);
        for task in self.tasks {
            task.await.unwrap();
        }
    }
}

/// One writer for the whole test. Key `during-<n>` holds `<n>`; the writes
/// follow each other, and the time each was acknowledged is kept.
struct Writer {
    ended: Arc<AtomicBool>,
    acknowledged: Arc<Mutex<Vec<Instant>>>,
    task: tokio::task::JoinHandle<()>,
}

impl Writer {
    fn start(kv: Arc<PaxosKvClient>) -> Self {
        let ended = Arc::new(AtomicBool::new(false));
        let acknowledged = Arc::new(Mutex::new(Vec::new()));
        let task = tokio::spawn({
            let (ended, acknowledged) = (Arc::clone(&ended), Arc::clone(&acknowledged));
            async move {
                while !ended.load(Ordering::Acquire) {
                    let index = acknowledged.lock().unwrap().len();
                    put(
                        &kv,
                        format!("during-{index}").as_bytes(),
                        index.to_string().as_bytes(),
                    )
                    .await;
                    acknowledged.lock().unwrap().push(Instant::now());
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        });
        Self {
            ended,
            acknowledged,
            task,
        }
    }

    fn written(&self) -> usize {
        self.acknowledged.lock().unwrap().len()
    }

    /// Stop the writer; returns when each write was acknowledged.
    async fn end(self) -> Vec<Instant> {
        self.ended.store(true, Ordering::Release);
        self.task.await.unwrap();
        let acknowledged = self.acknowledged.lock().unwrap();
        acknowledged.clone()
    }
}

/// A membership change as the test followed it in Group 0.
struct Change {
    what: String,
    started: Instant,
    returned: Instant,
    /// What its executor wrote into the record, as often as the record
    /// was read: the steps, and the sentence of a step that lasted.
    reports: Vec<(Instant, String)>,
}

/// Submit `kind` for the group and follow it until it has succeeded.
async fn carried_out(ctx: &OpContext, kind: GroupOperationKind) -> (GroupOperation, Change) {
    let context = ctx.membership_ops();
    let started = Instant::now();
    let submitted = submission::submit(&context, STORE, GROUP, kind).await.unwrap();
    let mut reports: Vec<(Instant, String)> = Vec::new();
    let every = Duration::from_millis(20);
    let followed = submission::follow(&context, STORE, GROUP, submitted.id, every, |seen| {
        if let Followed::Record(now) = seen {
            let sentence = format!("{:?} {:?}: {}", now.state, now.step, now.waiting);
            if reports.last().map_or(true, |(_, last)| *last != sentence) {
                reports.push((Instant::now(), sentence));
            }
        }
    });
    let rested = tokio::time::timeout(Duration::from_secs(120), followed)
        .await
        .unwrap_or_else(|_| panic!("{kind:?} did not come to rest"))
        .unwrap();
    assert_eq!(
        rested.state,
        GroupOperationState::Succeeded,
        "{rested:?}: {reports:?}"
    );
    let change = Change {
        what: String::new(),
        started,
        returned: Instant::now(),
        reports,
    };
    (rested, change)
}

async fn add(ctx: &OpContext, node: u64) -> (u64, Change) {
    let (rested, mut change) = carried_out(ctx, GroupOperationKind::AddReplica { node_id: node }).await;
    let added = rested.replica_id.expect("the addition names its replica");
    change.what = format!("add replica {added} on node {node}");
    (added, change)
}

async fn remove(ctx: &OpContext, replica: u64, role: &str) -> Change {
    let kind = GroupOperationKind::RemoveReplica {
        replica_id: replica,
        unreachable: false,
    };
    let (_, mut change) = carried_out(ctx, kind).await;
    change.what = format!("remove replica {replica}, the {role}");
    change
}

/// The group's membership record, which no change is working on.
async fn ready(ctx: &OpContext) -> GroupMembership {
    ready_of(ctx, STORE, GROUP).await
}

async fn ready_of(ctx: &OpContext, store: u64, group: u64) -> GroupMembership {
    let record = ctx.membership().read(store, group).await.unwrap().unwrap();
    let record = record.record().clone();
    assert_eq!(record.installation, GroupMembershipState::Ready, "{record:?}");
    record
}

/// What a change is held to, read before it starts.
struct Before {
    record: GroupMembership,
    /// The epoch the members report. It is the record's from the first
    /// change on: the first members of a group report epoch 0 under a
    /// record that starts at 1.
    installed: u64,
    /// How long a leader lease of the group can outlive its last renewal.
    lease: Duration,
}

impl Before {
    async fn read(ctx: &OpContext, servers: &[ServerClient]) -> Self {
        let record = ready(ctx).await;
        let mut lease = 0;
        let mut epochs = Vec::new();
        for member in &record.members {
            let (_, group) = group_on(&servers[index_of(member.node_id)]).await;
            lease = lease.max(group.membership_change_wait_ms);
            epochs.push(group.membership_epoch);
        }
        assert!(lease > 0, "the members report no lease time");
        assert!(epochs.iter().all(|epoch| *epoch == epochs[0]), "{epochs:?}");
        Self {
            record,
            installed: epochs[0],
            lease: Duration::from_millis(lease),
        }
    }
}

fn index_of(node: u64) -> usize {
    usize::try_from(node - 1).unwrap()
}

/// Hold a change to the rules of a membership change. `held` are the nodes
/// of the next configuration; `joining` is the node and the id of the
/// replica the change adds. Returns when a node first reported the next
/// epoch: the leader of Group 0 carries the change out, so the test takes
/// the install from what the nodes report. The first report of the next
/// epoch arrives after the first install, by no more than the time between
/// two answers of a node.
fn assert_rules(
    change: &Change,
    before: &Before,
    seen: &[Sample],
    held: &[u64],
    joining: Option<(u64, u64)>,
) -> Instant {
    let what = &change.what;
    let next = before.record.epoch + 1;
    let install = seen
        .iter()
        .filter(|sample| sample.epoch == next)
        .map(|sample| sample.received)
        .min()
        .unwrap_or_else(|| panic!("{what}: no node reported epoch {next}: {:?}", change.reports));
    let earlier = |node: u64| {
        seen.iter()
            .filter(move |sample| sample.node == node && sample.received < install)
    };
    // A replica that joins catches up in the epoch the members are in, and
    // does not vote there.
    if let Some((node, replica)) = joining {
        for sample in earlier(node) {
            assert!(
                sample.replica == replica && !sample.voting && sample.epoch == before.installed,
                "{what}: before epoch {next} was installed the joining replica reported {sample:?}"
            );
        }
    }
    let Some(boundary) = before.record.boundary_slot else {
        return install;
    };
    // Every member of the next configuration holds the slots up to the
    // boundary durably before the next epoch is installed anywhere. A
    // durable slot does not go back: the last answer before the install
    // is a lower bound.
    for node in held {
        let last = earlier(*node)
            .max_by_key(|sample| sample.received)
            .unwrap_or_else(|| panic!("{what}: node {node} did not answer before the install"));
        last.assert_durable(what, boundary, next);
    }
    // The executor waits out the leases before it records the change and
    // installs. It does not know when the boundary was fixed, so it waits
    // the whole time a lease can last itself. That is no shorter than the
    // rule asks, which counts from when the boundary was fixed. It begins
    // after the change was submitted.
    let waited = install.duration_since(change.started);
    assert!(
        waited >= before.lease,
        "{what}: epoch {next} was reported {waited:?} after the change was submitted, a lease lasts {:?}",
        before.lease
    );
    install
}

/// A change that ended, with when its epoch was first installed and when a
/// leader of that epoch first answered.
struct Done {
    change: Change,
    install: Instant,
    elected: Instant,
}

/// Check a change that returned against the rules, its record and the
/// election that follows it.
async fn ended(
    ctx: &OpContext,
    watch: &Watch,
    change: Change,
    before: &Before,
    joining: Option<(u64, u64)>,
) -> Done {
    let after = ready(ctx).await;
    assert_eq!(after.epoch, before.record.epoch + 1, "{}", change.what);
    let held: Vec<u64> = after.members.iter().map(|member| member.node_id).collect();
    // The nodes are asked on their own clock: a change can have returned
    // before the first answer in its epoch arrived. The rules are checked
    // on what was seen once a leader of that epoch has answered.
    let elected = watch.leader_in(after.epoch).await.received;
    let install = assert_rules(&change, before, &watch.seen(), &held, joining);
    Done {
        change,
        install,
        elected,
    }
}

/// Print what each change cost. Every change is held to having let writes
/// through: the group serves them until the next epoch is installed.
fn summarize(done: &[Done], acknowledged: &[Instant]) {
    for Done {
        change,
        install,
        elected,
    } in done
    {
        let end = change.returned.max(*elected);
        let within = |at: &&Instant| **at >= change.started && **at <= end;
        let writes = acknowledged.iter().filter(within).count();
        assert!(writes > 0, "{}: no write was acknowledged meanwhile", change.what);
        let gap = acknowledged
            .windows(2)
            .filter(|pair| pair[1] >= change.started && pair[0] <= end)
            .map(|pair| pair[1].duration_since(pair[0]))
            .max()
            .unwrap_or_default();
        eprintln!(
            "reconfiguration: {}: returned after {:.1} s, installed from {:.1} s, a leader of the \
             new epoch answered {:.1} s after it returned, {writes} writes acknowledged, longest \
             time between two {:.1} s",
            change.what,
            change.returned.duration_since(change.started).as_secs_f64(),
            install.duration_since(change.started).as_secs_f64(),
            elected.saturating_duration_since(change.returned).as_secs_f64(),
            gap.as_secs_f64(),
        );
    }
}

/// Every write that was acknowledged is in the Tree of each replica that
/// is left, the nodes that lost their replica hold nothing of the group,
/// and the group goes on taking writes.
async fn assert_group_after(ctx: &OpContext, ips: &[String], servers: &[ServerClient], written: u64) {
    let last = ready(ctx).await;
    let nodes: Vec<u64> = last.members.iter().map(|member| member.node_id).collect();
    assert_eq!(nodes.len(), 3, "{last:?}");
    let left: Vec<String> = nodes.iter().map(|node| ips[index_of(*node)].clone()).collect();
    assert_each_replica_holds(&left, written).await;
    for (server, node) in servers.iter().zip(1_u64..) {
        if nodes.contains(&node) {
            continue;
        }
        let stores = server.topology().await.unwrap();
        let holds = stores
            .iter()
            .filter(|store| store.store_id == STORE)
            .flat_map(|store| &store.groups)
            .any(|group| group.group_id == GROUP);
        assert!(!holds, "node {node} still holds the group");
    }
    let origins = left.iter().map(|ip| format!("http://{ip}:7000")).collect();
    let kv = PaxosKvClient::new(ClientConfig::new(origins));
    kv.delete(STORE, GROUP, b"during-0", None).await.unwrap();
    let deleted = kv
        .get(STORE, GROUP, b"during-0", ReadMode::Linearizable, None)
        .await
        .unwrap();
    assert!(matches!(deleted, GetOutcome::NotFound));
    put(&kv, b"after", b"value").await;
    let read = kv
        .get(STORE, GROUP, b"after", ReadMode::Linearizable, None)
        .await
        .unwrap();
    assert!(matches!(read, GetOutcome::Found { value, .. } if value.as_ref() == b"value"));
}

/// A group of three members grows to five and shrinks back to three, one
/// change after the other, while it is written to: two replicas are added,
/// then the leader and a follower are removed. Each change is held to the
/// rules above; afterwards every acknowledged write is in the Tree of each
/// of the three replicas that are left.
#[tokio::test]
#[ignore = "requires five owned release KV nodes"]
async fn quorum_grows_and_shrinks_while_the_group_is_written() {
    let (http, base, ips) = setup(5);
    let store = json!({"store_id":STORE,"nodes":[1,2,3]});
    request(&http, &base, Method::POST, "/api/stores", store, 201).await;
    let group = json!({"group_id":GROUP,"replica_id":1,"nodes":[1,2,3]});
    let path = format!("/api/stores/{STORE}/groups");
    request(&http, &base, Method::POST, &path, group, 201).await;

    let origins: Vec<String> = ips.iter().map(|ip| format!("http://{ip}:7000")).collect();
    let servers: Vec<ServerClient> = origins
        .iter()
        .map(|origin| ServerClient::new(origin.clone()).unwrap())
        .collect();
    let ctx = OpContext::new(
        format!("{}:7001", ips[0]),
        origins.clone(),
        crowdb_console_shared::ConsoleConfig::default(),
    );
    let first = ready(&ctx).await;
    let watch = Watch::start(&servers);
    let writer = Writer::start(Arc::new(PaxosKvClient::new(ClientConfig::new(origins))));
    let deadline = Instant::now() + Duration::from_secs(30);
    while writer.written() < 20 {
        assert!(Instant::now() < deadline, "the group takes no writes");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let mut done = Vec::new();
    for node in [4, 5] {
        let before = Before::read(&ctx, &servers).await;
        let (added, change) = add(&ctx, node).await;
        done.push(ended(&ctx, &watch, change, &before, Some((node, added))).await);
    }
    for role in ["leader", "follower"] {
        let before = Before::read(&ctx, &servers).await;
        let leader = watch.leader_now();
        let replica = if role == "leader" {
            leader
        } else {
            let ids = before.record.members.iter().map(|member| member.replica_id);
            ids.filter(|id| *id != leader).min().unwrap()
        };
        let change = remove(&ctx, replica, role).await;
        done.push(ended(&ctx, &watch, change, &before, None).await);
    }

    let acknowledged = writer.end().await;
    watch.end().await;
    assert_eq!(ready(&ctx).await.epoch, first.epoch + 4);
    summarize(&done, &acknowledged);
    let written = u64::try_from(acknowledged.len()).unwrap();
    assert_group_after(&ctx, &ips, &servers, written).await;
    eprintln!("reconfiguration: {written} acknowledged writes read from each of the three replicas left");
}

/// The replica of Group 0 on a node: the epoch it is in and whether it votes.
async fn group_zero_on(server: &ServerClient) -> Option<(u64, bool)> {
    let stores = server.topology().await.unwrap();
    let group = stores
        .iter()
        .filter(|store| store.store_id == 0)
        .flat_map(|store| &store.groups)
        .find(|group| group.group_id == 0)?;
    Some((group.membership_epoch, group.local_replica.voting))
}

/// Every member of Group 0 votes in `epoch`.
async fn assert_group_zero_votes(servers: &[ServerClient], record: &GroupMembership) {
    assert_eq!(record.installation, GroupMembershipState::Ready, "{record:?}");
    for member in &record.members {
        let own = group_zero_on(&servers[index_of(member.node_id)]).await;
        assert_eq!(own, Some((record.epoch, true)), "node {}", member.node_id);
    }
}

/// Group 0 elects between installs. Wait on its authoritative record for
/// the exact next epoch the bound Web accepted.
async fn system_epoch(ctx: &OpContext, epoch: u64) -> GroupMembership {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Ok(Some(current)) = ctx.membership().read(0, 0).await {
                let record = current.record();
                assert!(record.epoch <= epoch, "{record:?}");
                if record.epoch == epoch && record.installation == GroupMembershipState::Ready {
                    return record.clone();
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("Group 0 finishes the requested install")
}

async fn change_system_member_through_web(
    http: &reqwest::Client,
    base: &str,
    ctx: &OpContext,
    servers: &[ServerClient],
    before: &GroupMembership,
) {
    let member = before.members.iter().find(|m| m.node_id == 4).unwrap();
    let path = "/api/stores/0/groups/0/replicas";
    let url = format!("{base}{path}/{}", member.replica_id);
    let refused = http
        .delete(&url)
        .query(&[("unreachable", "true")])
        .send()
        .await
        .unwrap();
    assert_eq!(refused.status(), 409);
    assert!(refused
        .text()
        .await
        .unwrap()
        .contains("Group 0 changes its own members"));
    assert_eq!(&ready_of(ctx, 0, 0).await, before);
    let removed = http.delete(&url).send().await.unwrap();
    assert!(
        matches!(removed.status().as_u16(), 202 | 204),
        "{}",
        removed.text().await.unwrap()
    );
    let smaller = system_epoch(ctx, before.epoch + 1).await;
    assert_eq!(smaller.members.len(), before.members.len() - 1);
    assert!(smaller.members.iter().all(|m| m.node_id != 4));
    assert_group_zero_votes(servers, &smaller).await;

    let addition = request(http, base, Method::POST, path, json!({"node_id":4}), 202).await;
    let replacement = addition["replica_id"].as_u64().unwrap();
    let final_record = system_epoch(ctx, smaller.epoch + 1).await;
    assert!(replacement > member.replica_id);
    assert_eq!(final_record.members.len(), before.members.len());
    assert!(final_record
        .members
        .iter()
        .any(|m| m.replica_id == replacement && m.node_id == 4));
    assert_group_zero_votes(servers, &final_record).await;
    assert!(ctx
        .membership_ops()
        .operations()
        .read(0, 0)
        .await
        .unwrap()
        .is_none());
}

/// The healthy Group 0 majority accepts another write while the fourth
/// voter is quarantined. Replace it through the bound Web, then read that
/// exact revision directly from the new voting identity.
async fn replace_damaged_system_voter(
    http: &reqwest::Client,
    base: &str,
    ctx: &OpContext,
    servers: &[ServerClient],
) {
    let before = ready_of(ctx, 0, 0).await;
    let previous = before.members.iter().find(|member| member.node_id == 4).unwrap();
    let key = b"test/group-zero/damaged-witness";
    ctx.kv().put(0, 0, key, &[0x41; 1024], None).await.unwrap();
    crate::common::control::request(json!({"action":"damage-journal", "node":3, "store":0, "group":0})).await;
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if servers[3].topology().await.is_ok_and(|stores| {
                stores.iter().any(|store| {
                    store.store_id == 0
                        && store
                            .damaged_groups
                            .iter()
                            .any(|group| group.group_id == 0 && group.replica_id == previous.replica_id)
                })
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("node reports the quarantined system voter");
    let ack = ctx
        .kv()
        .put(0, 0, key, b"chosen by the surviving majority", None)
        .await
        .unwrap();
    let response = http
        .post(format!(
            "{base}/api/stores/0/groups/0/replicas/{}/replace",
            previous.replica_id
        ))
        .send()
        .await
        .unwrap();
    let status = response.status();
    let body = response.text().await.unwrap();
    assert!(status.is_success(), "{status}: {body}");
    let after = system_epoch(ctx, before.epoch + 2).await;
    assert_group_zero_votes(servers, &after).await;
    let new = after.members.iter().find(|member| member.node_id == 4).unwrap();
    assert!(before
        .members
        .iter()
        .all(|member| member.replica_id < new.replica_id));
    let direct = crowdb_paxos_kv_client::PaxosKvRpcTransport::new();
    let read = direct
        .send_get(&new.endpoint, key, 1, 0, 0, ReadMode::MinSlot, ack.revision)
        .await
        .unwrap();
    assert!(
        read.ok
            && read.revision == ack.revision
            && read.value.as_ref() == b"chosen by the surviving majority",
        "{read:?}"
    );
}

/// Group 0 changes its own members. It spans every node of the cluster:
/// the replica on the last node is removed, and the node gets a replica of
/// Group 0 again, under another id. While its members install an epoch
/// Group 0 has no leader, and the writes that end the change wait for the
/// one it elects. Each change ends with its record ready and every member
/// voting in the record's epoch, and Group 0 serves the console
/// afterwards: a store and a group are created.
#[tokio::test]
#[ignore = "requires four owned release KV nodes"]
async fn group_zero_loses_and_gains_a_member() {
    let (http, base, ips) = setup(4);
    let origins: Vec<String> = ips.iter().map(|ip| format!("http://{ip}:7000")).collect();
    let servers: Vec<ServerClient> = origins
        .iter()
        .map(|origin| ServerClient::new(origin.clone()).unwrap())
        .collect();
    let ctx = OpContext::new(
        format!("{}:7001", ips[0]),
        origins,
        crowdb_console_shared::ConsoleConfig::default(),
    );
    let first = ctx.sysmd().list_replicas_in_group(0, 0).await.unwrap();
    let removed = first
        .iter()
        .find(|member| member.node_id == 4)
        .unwrap_or_else(|| panic!("node 4 holds no replica of Group 0: {first:?}"))
        .replica_id;

    let started = Instant::now();
    kv_logical::remove_replica(&ctx, 0, 0, removed).await.unwrap();
    let shrunk = ready_of(&ctx, 0, 0).await;
    eprintln!(
        "reconfiguration: Group 0 lost replica {removed} on node 4 after {:.1} s, epoch {}",
        started.elapsed().as_secs_f64(),
        shrunk.epoch
    );
    assert_eq!(shrunk.members.len(), first.len() - 1, "{shrunk:?}");
    assert!(shrunk.members.iter().all(|member| member.node_id != 4));
    assert_group_zero_votes(&servers, &shrunk).await;
    assert_eq!(group_zero_on(&servers[3]).await, None);

    let started = Instant::now();
    let added = kv_logical::add_replica(&ctx, 0, 0, 4).await.unwrap();
    let grown = ready_of(&ctx, 0, 0).await;
    eprintln!(
        "reconfiguration: Group 0 gained replica {added} on node 4 after {:.1} s, epoch {}",
        started.elapsed().as_secs_f64(),
        grown.epoch
    );
    assert!(first.iter().all(|member| member.replica_id < added), "{first:?}");
    assert_eq!(grown.epoch, shrunk.epoch + 1);
    assert_eq!(grown.members.len(), first.len(), "{grown:?}");
    assert_group_zero_votes(&servers, &grown).await;
    change_system_member_through_web(&http, &base, &ctx, &servers, &grown).await;
    replace_damaged_system_voter(&http, &base, &ctx, &servers).await;

    let store = json!({"store_id":STORE,"nodes":[1]});
    request(&http, &base, Method::POST, "/api/stores", store, 201).await;
    let group = json!({"group_id":GROUP,"replica_id":1,"nodes":[1]});
    let path = format!("/api/stores/{STORE}/groups");
    request(&http, &base, Method::POST, &path, group, 201).await;
}

/// The member of Group 0 that leads it is removed. It steps down first, and
/// the members that stay elect the next leader only after its lease has run
/// out: the removal waits for that election instead of failing on the first
/// record it writes to Group 0.
#[tokio::test]
#[ignore = "requires four owned release KV nodes"]
async fn the_leader_of_group_zero_is_removed() {
    let (_http, _base, ips) = setup(4);
    let servers: Vec<ServerClient> = ips
        .iter()
        .map(|ip| ServerClient::new(format!("http://{ip}:7000")).unwrap())
        .collect();
    let leader = group_zero_leader(&servers[..4]).await;
    let staying: Vec<u64> = (1..=4).filter(|node| *node != leader).collect();
    let ctx = context_through(&ips, &staying);
    let first = ctx.sysmd().list_replicas_in_group(0, 0).await.unwrap();
    let removed = first
        .iter()
        .find(|member| member.node_id == leader)
        .unwrap_or_else(|| panic!("node {leader} holds no replica of Group 0: {first:?}"))
        .replica_id;

    let started = Instant::now();
    kv_logical::remove_replica(&ctx, 0, 0, removed).await.unwrap();
    let shrunk = ready_of(&ctx, 0, 0).await;
    eprintln!(
        "reconfiguration: Group 0 lost its leader, replica {removed} on node {leader}, after {:.1} s, epoch {}",
        started.elapsed().as_secs_f64(),
        shrunk.epoch
    );
    assert_eq!(shrunk.members.len(), first.len() - 1, "{shrunk:?}");
    assert!(shrunk.members.iter().all(|member| member.node_id != leader));
    assert_group_zero_votes(&servers, &shrunk).await;
    assert_eq!(group_zero_on(&servers[index_of(leader)]).await, None);
    let next: Vec<ServerClient> = staying
        .iter()
        .map(|node| servers[index_of(*node)].clone())
        .collect();
    let elected = staying[index_of(group_zero_leader(&next).await)];
    assert_ne!(elected, leader);
}

/// The node whose replica of Group 0 leads it, counted from 1.
async fn group_zero_leader(servers: &[ServerClient]) -> u64 {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        for (server, node) in servers.iter().zip(1_u64..) {
            let Ok(stores) = server.topology().await else {
                continue;
            };
            let leads = stores
                .iter()
                .filter(|store| store.store_id == 0)
                .flat_map(|store| &store.groups)
                .any(|group| group.group_id == 0 && group.local_replica.role == "leader");
            if leads {
                return node;
            }
        }
        assert!(Instant::now() < deadline, "Group 0 has no leader");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A console context that reaches Group 0 through `nodes`, counted from 1.
fn context_through(ips: &[String], nodes: &[u64]) -> OpContext {
    OpContext::new(
        format!("{}:7001", ips[index_of(nodes[0])]),
        nodes
            .iter()
            .map(|node| format!("http://{}:7000", ips[index_of(*node)]))
            .collect(),
        crowdb_console_shared::ConsoleConfig::default(),
    )
}

/// The operation of the group as Group 0 records it, read until Group 0
/// answers: it has no leader for a moment after its leader stopped.
async fn operation(ctx: &OpContext) -> GroupOperation {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        match ctx.membership_ops().operations().read(STORE, GROUP).await {
            Ok(Some(recorded)) => return recorded.record().clone(),
            Ok(None) => panic!("Group 0 records no operation for the group"),
            Err(error) => assert!(Instant::now() < deadline, "Group 0 is not read: {error}"),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Wait until the operation of the group meets `met`.
async fn operation_until(
    ctx: &OpContext,
    what: &str,
    seconds: u64,
    met: impl Fn(&GroupOperation) -> bool,
) -> GroupOperation {
    let deadline = Instant::now() + Duration::from_secs(seconds);
    loop {
        let now = operation(ctx).await;
        if met(&now) {
            return now;
        }
        assert!(Instant::now() < deadline, "{what}: {now:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Stop or freeze a node of the fixture and wait until it is so.
async fn control_until(action: &str, node: u64, state: &str) {
    let index = index_of(node);
    crate::common::control::node(action, index).await;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let status = crate::common::control::node("status", index).await;
        let met = match state {
            "dead" => status["Running"] == false,
            "paused" => status["Paused"] == true,
            _ => status["Running"] == true && status["Paused"] == false,
        };
        if met {
            return;
        }
        assert!(Instant::now() < deadline, "node {node} is not {state}: {status}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The group after an addition that was carried out across a change of
/// executors: the record is ready with the members on `nodes` and no
/// others, each of those nodes runs the member the record names, voting in
/// the record's epoch, no other node of `alive` holds the group, and no
/// member is left with a registration of a replica that is no member.
async fn assert_one_member_more(
    ctx: &OpContext,
    servers: &[ServerClient],
    alive: &[u64],
    nodes: &[u64],
    epoch: u64,
) {
    let record = ready(ctx).await;
    assert_eq!(record.epoch, epoch, "{record:?}");
    let mut on: Vec<u64> = record.members.iter().map(|member| member.node_id).collect();
    on.sort_unstable();
    assert_eq!(on, nodes, "{record:?}");
    let ids: Vec<u64> = record.members.iter().map(|member| member.replica_id).collect();
    for node in alive {
        let server = &servers[index_of(*node)];
        let stores = server.topology().await.unwrap();
        let local = stores
            .iter()
            .filter(|store| store.store_id == STORE)
            .flat_map(|store| &store.groups)
            .find(|group| group.group_id == GROUP);
        let member = record.members.iter().find(|member| member.node_id == *node);
        match (member, local) {
            (None, None) => {}
            (Some(member), Some(local)) => {
                assert_eq!(local.local_replica_id, member.replica_id, "node {node}");
                assert!(local.local_replica.voting, "node {node}");
                assert_eq!(local.membership_epoch, epoch, "node {node}");
                let remotes = server.list_remote_replicas(STORE, GROUP).await.unwrap();
                assert!(
                    remotes
                        .iter()
                        .all(|remote| remote.voting && ids.contains(&remote.replica_id)),
                    "node {node} holds {remotes:?}, the members are {ids:?}"
                );
            }
            (member, local) => panic!("node {node}: the record names {member:?}, the node holds {local:?}"),
        }
    }
}

/// An operation is Group 0's, not the console's that submitted it. The
/// console stops right after it submitted an addition: the addition is
/// completed. With no console running, a removal that a command submits is
/// carried out as well. The console that starts again shows the operation
/// Group 0 holds, which it never saw submitted.
#[tokio::test]
#[ignore = "requires three owned release KV nodes"]
async fn an_operation_goes_on_without_the_console_that_submitted_it() {
    let (http, base, ips) = setup(3);
    let store = json!({"store_id":STORE,"nodes":[1,2]});
    request(&http, &base, Method::POST, "/api/stores", store, 201).await;
    let group = json!({"group_id":GROUP,"replica_id":1,"nodes":[1,2]});
    let path = format!("/api/stores/{STORE}/groups");
    request(&http, &base, Method::POST, &path, group, 201).await;
    let ctx = context_through(&ips, &[1, 2, 3]);
    let first = ready(&ctx).await;

    let replicas = format!("/api/stores/{STORE}/groups/{GROUP}/replicas");
    let started = request(&http, &base, Method::POST, &replicas, json!({"node_id":3}), 202).await;
    // The console is the node after the KV nodes of the fixture.
    control_until("kill", 4, "dead").await;
    let stopped = Instant::now();

    let added = operation_until(&ctx, "the addition comes to rest", 60, |now| {
        submission::at_rest(now.state)
    })
    .await;
    assert_eq!(added.state, GroupOperationState::Succeeded, "{added:?}");
    assert_eq!(Some(added.id), started["operation_id"].as_u64());
    let replica = added.replica_id.expect("the addition names its replica");
    let grown = ready(&ctx).await;
    assert_eq!(grown.epoch, first.epoch + 1);
    assert!(grown
        .members
        .iter()
        .any(|member| member.replica_id == replica && member.node_id == 3));
    eprintln!(
        "operation: the addition was read as ended {:.1} s after its console had stopped",
        stopped.elapsed().as_secs_f64()
    );

    // No console runs. A command submits the next operation and follows it.
    let (removed, _) = carried_out(
        &ctx,
        GroupOperationKind::RemoveReplica {
            replica_id: replica,
            unreachable: false,
        },
    )
    .await;
    assert_eq!(removed.id, added.id + 1);
    let shrunk = ready(&ctx).await;
    assert_eq!(shrunk.epoch, grown.epoch + 1);
    assert_eq!(shrunk.members.len(), 2, "{shrunk:?}");

    crate::common::control::node("start", 3).await;
    let view = format!("/api/stores/{STORE}/groups/{GROUP}");
    let deadline = Instant::now() + Duration::from_secs(30);
    let shown = loop {
        let answer = http.get(format!("{base}{view}")).send().await;
        if let Ok(answer) = answer {
            if answer.status().is_success() {
                break answer.json::<serde_json::Value>().await.unwrap();
            }
        }
        assert!(Instant::now() < deadline, "the console does not answer again");
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_eq!(shown["change"]["id"], removed.id, "{shown}");
    assert_eq!(shown["change"]["kind"], "remove_replica", "{shown}");
    assert_eq!(shown["change"]["state"], "succeeded", "{shown}");
    assert_eq!(shown["change"]["replica_id"], replica, "{shown}");
    assert_eq!(shown["replicas"].as_array().unwrap().len(), 2, "{shown}");
    assert_eq!(shown["membership_state"], "ready", "{shown}");
}

async fn membership_revision(ctx: &OpContext) -> u64 {
    use crowdb_protocol::key::{KvGroupMembersKey, TextKey};
    let key = KvGroupMembersKey {
        store_id: STORE,
        group_id: GROUP,
    }
    .to_path();
    let GetOutcome::Found { revision, .. } = ctx
        .kv()
        .get(0, 0, key.as_bytes(), ReadMode::Linearizable, None)
        .await
        .unwrap()
    else {
        panic!("Group 0 lost the installing membership");
    };
    revision
}

/// Interrupt the original executor after Group 0 records the install and before
/// the joining member can acknowledge it. Return the successor's claim.
async fn take_over_installing_add(
    ctx: &OpContext,
    servers: &[ServerClient],
    leader: u64,
    target: u64,
    epoch: u64,
) -> GroupOperation {
    // The lease wait follows catch-up and the last readiness check. Freezing the
    // joining node here lets the executor record Installing and blocks promotion.
    let taken = operation_until(ctx, "the joining replica is ready to install", 30, |now| {
        now.waiting.contains("lease of the previous configuration")
    })
    .await;
    assert_eq!(taken.state, GroupOperationState::Running, "{taken:?}");
    let allocated = taken.replica_id.expect("Group 0 allocated the joining replica");
    control_until("pause", target, "paused").await;
    let installing = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let snapshot = ctx.membership().read(STORE, GROUP).await.unwrap().unwrap();
            if matches!(
                snapshot.record().installation,
                GroupMembershipState::Installing { .. }
            ) {
                break snapshot;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the original executor records Installing");
    assert_eq!(installing.record().epoch, epoch);
    assert!(installing
        .record()
        .members
        .iter()
        .any(|m| m.node_id == target && m.replica_id == allocated));
    let old_membership_revision = membership_revision(ctx).await;
    let operations = ctx.membership_ops().operations();
    let old = operations.read(STORE, GROUP).await.unwrap().unwrap();
    assert_eq!(
        (old.record().id, old.record().executor),
        (taken.id, taken.executor)
    );
    let current = servers[index_of(leader)].topology().await.unwrap();
    assert!(current
        .iter()
        .filter(|store| store.store_id == 0)
        .flat_map(|store| &store.groups)
        .any(|group| group.group_id == 0 && group.local_replica.role == "leader"));
    control_until("kill", leader, "dead").await;
    let successor = operation_until(ctx, "another executor takes the recorded addition", 60, |now| {
        now.executor != 0 && now.executor != taken.executor
    })
    .await;
    assert_eq!((successor.id, successor.replica_id), (taken.id, Some(allocated)));
    assert_eq!(successor.state, GroupOperationState::Running, "{successor:?}");
    let latest = operations.read(STORE, GROUP).await.unwrap().unwrap();
    assert!(latest.revision() > old.revision());
    assert!(matches!(
        operations.update(&old, old.record().clone()).await,
        Err(crowdb_paxos_kv_client::Error::OperationConflict { .. })
    ));
    tokio::time::timeout(Duration::from_secs(15), async {
        while membership_revision(ctx).await == old_membership_revision {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the successor fences the old membership revision");
    assert!(matches!(
        ctx.membership()
            .complete(&installing, installing.record().boundary_slot)
            .await,
        Err(crowdb_paxos_kv_client::Error::MembershipConflict { .. })
    ));
    assert_eq!(
        ctx.membership()
            .read(STORE, GROUP)
            .await
            .unwrap()
            .unwrap()
            .record(),
        installing.record()
    );
    control_until("unpause", target, "running").await;
    successor
}

/// The leader of Group 0 stops while it carries out an addition. The
/// leader Group 0 elects next takes the operation over and completes it:
/// the group has one member more, on the node the addition names, and
/// nothing is left of an attempt its predecessor began.
#[tokio::test]
#[ignore = "requires five owned release KV nodes"]
async fn an_addition_is_completed_when_the_leader_of_group_zero_stops() {
    let (http, base, ips) = setup(5);
    let servers: Vec<ServerClient> = ips
        .iter()
        .map(|ip| ServerClient::new(format!("http://{ip}:7000")).unwrap())
        .collect();
    // The group and the replica it gets are on nodes that stay.
    let leader = group_zero_leader(&servers).await;
    let alive: Vec<u64> = (1..=5).filter(|node| *node != leader).collect();
    let (members, target) = (&alive[..2], alive[2]);
    let store = json!({"store_id":STORE,"nodes":[members[0]]});
    request(&http, &base, Method::POST, "/api/stores", store, 201).await;
    let group = json!({"group_id":GROUP,"replica_id":1,"nodes":[members[0]]});
    let path = format!("/api/stores/{STORE}/groups");
    request(&http, &base, Method::POST, &path, group, 201).await;
    let ctx = context_through(&ips, members);
    // The first change of a group has no boundary before it and no lease
    // to wait out: it is over in a fraction of a second. The addition
    // that is taken over is the group's second change, which waits out a
    // lease before it is recorded.
    add(&ctx, members[1]).await;
    let first = ready(&ctx).await;
    let origins: Vec<String> = alive
        .iter()
        .map(|node| format!("http://{}:7000", ips[index_of(*node)]))
        .collect();
    let kv = PaxosKvClient::new(ClientConfig::new(origins));
    for index in 0..8 {
        put(&kv, format!("before-{index}").as_bytes(), b"value").await;
    }
    let witness_revision = kv
        .put(STORE, GROUP, b"witness", b"value", None)
        .await
        .unwrap()
        .revision;
    assert_eq!(
        group_zero_leader(&servers).await,
        leader,
        "Group 0 changed its leader meanwhile"
    );

    let replicas = format!("/api/stores/{STORE}/groups/{GROUP}/replicas");
    request(
        &http,
        &base,
        Method::POST,
        &replicas,
        json!({"node_id":target}),
        202,
    )
    .await;
    let successor = take_over_installing_add(&ctx, &servers, leader, target, first.epoch + 1).await;
    let ended = operation_until(&ctx, "the addition comes to rest", 90, |now| {
        submission::at_rest(now.state)
    })
    .await;
    assert_eq!(ended.state, GroupOperationState::Succeeded, "{ended:?}");
    assert_eq!(
        (ended.id, ended.replica_id, ended.executor),
        (successor.id, successor.replica_id, successor.executor)
    );
    let mut nodes = members.to_vec();
    nodes.push(target);
    nodes.sort_unstable();
    assert_one_member_more(&ctx, &servers, &alive, &nodes, first.epoch + 1).await;
    let record = ready(&ctx).await;
    let added = record.members.iter().find(|member| member.node_id == target);
    assert_eq!(added.map(|member| member.replica_id), ended.replica_id);
    put(&kv, b"after", b"value").await;
    let direct = crowdb_paxos_kv_client::PaxosKvRpcTransport::new();
    for member in record.members {
        let read = direct
            .send_get(
                &member.endpoint,
                b"witness",
                1,
                0,
                GROUP,
                ReadMode::MinSlot,
                witness_revision,
            )
            .await
            .unwrap();
        assert!(
            read.ok && read.revision == witness_revision && read.value.as_ref() == b"value",
            "{member:?}: {read:?}"
        );
    }
}

/// Group 0 loses its quorum while its leader carries out an addition. The
/// operation rests where it is: nobody carries it on. The group it changes
/// does not wait for Group 0 and goes on taking writes. When Group 0 has
/// its quorum back, the leader it has then completes the addition.
#[tokio::test]
#[ignore = "requires five owned release KV nodes"]
async fn an_addition_waits_for_group_zero_and_its_group_does_not() {
    let (http, base, ips) = setup(5);
    let servers: Vec<ServerClient> = ips
        .iter()
        .map(|ip| ServerClient::new(format!("http://{ip}:7000")).unwrap())
        .collect();
    // The group and the replica it gets are on two nodes that go on; the
    // leader of Group 0 and two more of its members are frozen.
    let leader = group_zero_leader(&servers).await;
    let others: Vec<u64> = (1..=5).filter(|node| *node != leader).collect();
    let (member, target) = (others[0], others[1]);
    let frozen = [leader, others[2], others[3]];
    let store = json!({"store_id":STORE,"nodes":[member]});
    request(&http, &base, Method::POST, "/api/stores", store, 201).await;
    let group = json!({"group_id":GROUP,"replica_id":1,"nodes":[member]});
    let path = format!("/api/stores/{STORE}/groups");
    request(&http, &base, Method::POST, &path, group, 201).await;
    let ctx = context_through(&ips, &[member, target]);
    // The first change of a group has no lease to wait out and is over in
    // a fraction of a second. The addition that waits for Group 0 follows
    // two changes: it waits out a lease before it is recorded.
    let (earlier, _) = add(&ctx, target).await;
    remove(&ctx, earlier, "replica added before").await;
    let first = ready(&ctx).await;
    let origins: Vec<String> = [member, target]
        .iter()
        .map(|node| format!("http://{}:7000", ips[index_of(*node)]))
        .collect();
    let kv = PaxosKvClient::new(ClientConfig::new(origins));
    put(&kv, b"before", b"value").await;
    assert_eq!(
        group_zero_leader(&servers).await,
        leader,
        "Group 0 changed its leader meanwhile"
    );

    let replicas = format!("/api/stores/{STORE}/groups/{GROUP}/replicas");
    request(
        &http,
        &base,
        Method::POST,
        &replicas,
        json!({"node_id":target}),
        202,
    )
    .await;
    operation_until(&ctx, "the leader of Group 0 takes the addition", 10, |now| {
        now.state != GroupOperationState::Submitted
    })
    .await;
    // The leader first: its executor does nothing more from here.
    for node in frozen {
        control_until("pause", node, "paused").await;
    }

    // Two of the five members of Group 0 answer. The group is written to
    // and read meanwhile.
    let without = Instant::now();
    for index in 0..20 {
        put(&kv, format!("without-group-zero-{index}").as_bytes(), b"value").await;
    }
    let read = kv
        .get(
            STORE,
            GROUP,
            b"without-group-zero-19",
            ReadMode::Linearizable,
            None,
        )
        .await
        .unwrap();
    assert!(matches!(read, GetOutcome::Found { value, .. } if value.as_ref() == b"value"));
    eprintln!(
        "operation: 20 writes acknowledged in {:.1} s while Group 0 had no quorum",
        without.elapsed().as_secs_f64()
    );

    let resumed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    for node in frozen {
        control_until("unpause", node, "running").await;
    }
    let ended = operation_until(&ctx, "the addition comes to rest", 90, |now| {
        submission::at_rest(now.state)
    })
    .await;
    assert_eq!(ended.state, GroupOperationState::Succeeded, "{ended:?}");
    // It was not complete while Group 0 had no quorum.
    let finished = u128::from(ended.finished_unix_ms.expect("an ended operation says when"));
    assert!(
        finished >= resumed,
        "the addition ended {} ms before Group 0 had its quorum back",
        resumed - finished
    );
    let mut nodes = vec![member, target];
    nodes.sort_unstable();
    let alive: Vec<u64> = (1..=5).collect();
    assert_one_member_more(&ctx, &servers, &alive, &nodes, first.epoch + 1).await;
    put(&kv, b"after", b"value").await;
}

/// The view of the group, read from the console.
async fn group_view(http: &reqwest::Client, base: &str) -> serde_json::Value {
    let view = format!("/api/stores/{STORE}/groups/{GROUP}");
    request(http, base, Method::GET, &view, serde_json::Value::Null, 200).await
}

fn state_of(group: &serde_json::Value, replica: u64) -> Option<String> {
    group["replicas"]
        .as_array()?
        .iter()
        .find(|shown| shown["replica_id"] == replica)
        .and_then(|shown| shown["state"].as_str().map(str::to_owned))
}

/// Wait until `node` holds nothing of the group: the leader of Group 0
/// deletes what a removed member left, every thirty seconds.
async fn until_node_holds_nothing(server: &ServerClient, node: u64) {
    let began = Instant::now();
    let deadline = began + Duration::from_secs(90);
    loop {
        if let Ok(stores) = server.topology().await {
            let holds = stores
                .iter()
                .filter(|store| store.store_id == STORE)
                .flat_map(|store| &store.groups)
                .any(|group| group.group_id == GROUP);
            if !holds {
                eprintln!(
                    "unreachable: what node {node} held of the group was deleted after {:.1} s",
                    began.elapsed().as_secs_f64()
                );
                return;
            }
        }
        assert!(Instant::now() < deadline, "node {node} still holds the group");
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// Delete `replica` without its node and expect the removal to have ended
/// when the request returns.
async fn delete_without_node(http: &reqwest::Client, base: &str, replica: u64) {
    let began = Instant::now();
    let path = format!("{base}/api/stores/{STORE}/groups/{GROUP}/replicas/{replica}?unreachable=true");
    let without = http.delete(path).send().await.unwrap();
    let status = without.status();
    let answer = without.text().await.unwrap();
    assert_eq!(status, 204, "{answer}");
    eprintln!(
        "unreachable: replica {replica} was removed without its node in {:.1} s",
        began.elapsed().as_secs_f64()
    );
}

/// Twenty writes to the group and a linearizable read of the last.
async fn written_and_read(kv: &PaxosKvClient, prefix: &str) -> Duration {
    let began = Instant::now();
    for index in 0..20 {
        put(kv, format!("{prefix}-{index}").as_bytes(), b"value").await;
    }
    let read = kv
        .get(
            STORE,
            GROUP,
            format!("{prefix}-19").as_bytes(),
            ReadMode::Linearizable,
            None,
        )
        .await
        .unwrap();
    assert!(matches!(read, GetOutcome::Found { value, .. } if value.as_ref() == b"value"));
    began.elapsed()
}

/// A group of three loses the node of one member, which stops and stays
/// stopped. Delete Replica as it is refuses: the node does not answer.
/// Asked to take the member out without its node, the group goes on with
/// two members and takes writes; a replica added on another node brings it
/// back to three voters that hold every acknowledged write. When the node
/// that stopped starts again with what it held, its replica is not let
/// back in: the group it still holds is deleted.
#[tokio::test]
#[ignore = "requires four owned release KV nodes"]
async fn a_member_whose_node_stopped_is_removed_and_the_group_gets_another() {
    let (http, base, ips) = setup(4);
    let store = json!({"store_id":STORE,"nodes":[1,2,3]});
    request(&http, &base, Method::POST, "/api/stores", store, 201).await;
    let group = json!({"group_id":GROUP,"replica_id":1,"nodes":[1,2,3]});
    let path = format!("/api/stores/{STORE}/groups");
    request(&http, &base, Method::POST, &path, group, 201).await;
    let servers: Vec<ServerClient> = ips
        .iter()
        .map(|ip| ServerClient::new(format!("http://{ip}:7000")).unwrap())
        .collect();
    let ctx = context_through(&ips, &[1, 2, 4]);
    let first = ready(&ctx).await;
    let origins: Vec<String> = [1, 2, 4]
        .iter()
        .map(|node| format!("http://{}:7000", ips[index_of(*node)]))
        .collect();
    let kv = PaxosKvClient::new(ClientConfig::new(origins));
    for index in 0..20 {
        put(
            &kv,
            format!("during-{index}").as_bytes(),
            index.to_string().as_bytes(),
        )
        .await;
    }

    control_until("kill", 3, "dead").await;
    let shown = group_view(&http, &base).await;
    assert_eq!(state_of(&shown, 3).as_deref(), Some("unknown"), "{shown}");

    // The removal that asks the node fails and changes nothing.
    let replica = format!("{base}/api/stores/{STORE}/groups/{GROUP}/replicas/3");
    let asked = http.delete(&replica).send().await.unwrap();
    let status = asked.status();
    let answer = asked.text().await.unwrap();
    assert_eq!(status, 409, "{answer}");
    assert_eq!(ready(&ctx).await, first);

    delete_without_node(&http, &base, 3).await;
    let shrunk = ready(&ctx).await;
    assert_eq!(shrunk.epoch, first.epoch + 1);
    let ids: Vec<u64> = shrunk.members.iter().map(|member| member.replica_id).collect();
    assert_eq!(ids, [1, 2]);
    for index in 20..40 {
        put(
            &kv,
            format!("during-{index}").as_bytes(),
            index.to_string().as_bytes(),
        )
        .await;
    }

    // Another node takes the place of the one that is gone.
    let (added, _) = add(&ctx, 4).await;
    assert_eq!(added, 4);
    for index in 40..60 {
        put(
            &kv,
            format!("during-{index}").as_bytes(),
            index.to_string().as_bytes(),
        )
        .await;
    }
    let left: Vec<String> = [1, 2, 4]
        .iter()
        .map(|node| ips[index_of(*node)].clone())
        .collect();
    assert_each_replica_holds(&left, 60).await;
    let grown = ready(&ctx).await;
    assert_eq!(grown.epoch, first.epoch + 2);

    // The node comes back with the replica it held. The members do not
    // answer it, and what it holds is deleted.
    crate::common::control::node("start", index_of(3)).await;
    until_node_holds_nothing(&servers[index_of(3)], 3).await;
    assert_eq!(ready(&ctx).await, grown);
    put(&kv, b"after", b"value").await;
    let read = kv
        .get(STORE, GROUP, b"during-59", ReadMode::Linearizable, None)
        .await
        .unwrap();
    assert!(matches!(read, GetOutcome::Found { value, .. } if value.as_ref() == b"59"));
    let shown = group_view(&http, &base).await;
    assert_eq!(shown["replicas"].as_array().unwrap().len(), 3, "{shown}");
    assert_eq!(shown["state"], "healthy", "{shown}");
}

/// The node of a replica that is being added freezes after the change was
/// recorded and before the replica installed it: the node answers nothing.
/// The addition waits for it. The group has its leader among the members
/// that installed and takes writes meanwhile, and takes no other change.
/// Delete Replica on the replica that does not answer is the way out: the
/// recorded addition is completed without the node, the replica is removed
/// as the next change, and the group is back at its two members. When the
/// node answers again, what it holds of the group is deleted.
#[tokio::test]
#[ignore = "requires four owned release KV nodes"]
async fn a_change_that_waits_for_a_frozen_node_is_completed_without_it() {
    let (http, base, ips) = setup(4);
    let servers: Vec<ServerClient> = ips
        .iter()
        .map(|ip| ServerClient::new(format!("http://{ip}:7000")).unwrap())
        .collect();
    // The node that freezes does not lead Group 0: its leader carries the
    // addition out.
    let leader = group_zero_leader(&servers).await;
    let others: Vec<u64> = (1..=4).filter(|node| *node != leader).collect();
    let (members, target) = ([others[0], others[1]], others[2]);
    let store = json!({"store_id":STORE,"nodes":[members[0]]});
    request(&http, &base, Method::POST, "/api/stores", store, 201).await;
    let group = json!({"group_id":GROUP,"replica_id":1,"nodes":[members[0]]});
    let path = format!("/api/stores/{STORE}/groups");
    request(&http, &base, Method::POST, &path, group, 201).await;
    let ctx = context_through(&ips, &[members[0], members[1], leader]);
    // The addition that is frozen is not the group's first change: it
    // waits out a lease before it is recorded.
    add(&ctx, members[1]).await;
    let first = ready(&ctx).await;
    let origins: Vec<String> = members
        .iter()
        .map(|node| format!("http://{}:7000", ips[index_of(*node)]))
        .collect();
    let kv = PaxosKvClient::new(ClientConfig::new(origins));
    put(&kv, b"before", b"value").await;
    assert_eq!(
        group_zero_leader(&servers).await,
        leader,
        "Group 0 changed its leader meanwhile"
    );

    let replicas = format!("/api/stores/{STORE}/groups/{GROUP}/replicas");
    request(
        &http,
        &base,
        Method::POST,
        &replicas,
        json!({"node_id":target}),
        202,
    )
    .await;
    // Catch-up has finished but the previous configuration's lease still
    // prevents installation. Pause here so the target cannot acknowledge it.
    let promoting = operation_until(&ctx, "the joining replica is ready to install", 30, |now| {
        now.waiting.contains("lease of the previous configuration")
    })
    .await;
    assert_eq!(promoting.state, GroupOperationState::Running, "{promoting:?}");
    control_until("pause", target, "paused").await;
    let waiting = operation_until(&ctx, "the addition waits for the frozen node", 60, |now| {
        now.waiting.contains("no answer") || submission::at_rest(now.state)
    })
    .await;
    assert_eq!(
        waiting.state,
        GroupOperationState::Running,
        "the addition came to rest before its node was frozen: {waiting:?}"
    );
    let added = waiting.replica_id.expect("the addition names its replica");
    let recorded = ctx.membership().read(STORE, GROUP).await.unwrap().unwrap();
    assert!(
        matches!(
            recorded.record().installation,
            GroupMembershipState::Installing { .. }
        ),
        "{:?}",
        recorded.record()
    );

    // The members that installed are a majority of the three: the group
    // is written to and read while the change waits.
    let meanwhile = written_and_read(&kv, "while-waiting").await;
    eprintln!(
        "unreachable: 20 writes acknowledged in {:.1} s while the addition waited for node {target}",
        meanwhile.as_secs_f64()
    );
    let shown = group_view(&http, &base).await;
    assert_eq!(shown["membership_state"], "installing", "{shown}");
    assert_eq!(state_of(&shown, added).as_deref(), Some("unknown"), "{shown}");
    // The group takes no other change.
    let other = json!({"node_id":leader});
    request(&http, &base, Method::POST, &replicas, other, 409).await;

    // The recorded addition is completed without node `target`, then the
    // replica is removed.
    delete_without_node(&http, &base, added).await;
    let after = ready(&ctx).await;
    assert_eq!(after.epoch, first.epoch + 2);
    assert_eq!(after.members, first.members);
    put(&kv, b"after", b"value").await;

    control_until("unpause", target, "running").await;
    until_node_holds_nothing(&servers[index_of(target)], target).await;
    assert_eq!(ready(&ctx).await, after);
    let shown = group_view(&http, &base).await;
    assert_eq!(shown["membership_state"], "ready", "{shown}");
    assert_eq!(shown["replicas"].as_array().unwrap().len(), 2, "{shown}");
    assert_eq!(shown["state"], "healthy", "{shown}");
}

async fn wait_for_installed_members(servers: &[ServerClient], group: u64, ready: &GroupMembership) {
    tokio::time::timeout(Duration::from_secs(45), async {
        loop {
            let mut settled = true;
            for (server, node) in servers.iter().zip(1u64..) {
                let stores = server.topology().await.unwrap();
                let local = stores
                    .iter()
                    .filter(|s| s.store_id == STORE)
                    .flat_map(|s| &s.groups)
                    .find(|g| g.group_id == group);
                let actual = local.map(|g| (g.local_replica_id, g.membership_epoch, g.local_replica.voting));
                let desired = ready
                    .members
                    .iter()
                    .find(|m| m.node_id == node)
                    .map(|m| (m.replica_id, ready.epoch, true));
                settled &= actual == desired;
            }
            if settled {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the returned node is reconciled by the cleanup worker");
}

async fn wait_for_registrations(
    context: &crowdb_paxos_kv_client::membership_ops::MembershipContext,
    nodes: &[u64],
    present: bool,
) {
    let deadline = Instant::now() + super::web_voters::RECOVERY;
    loop {
        let registered = context.kv_server_nodes().await.unwrap();
        if nodes.iter().all(|node| registered.contains(node) == present) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "expected registration of {nodes:?} to be {present}, found {registered:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn wait_for_frozen_member(
    context: &crowdb_paxos_kv_client::membership_ops::MembershipContext,
    group: u64,
    operation_id: u64,
) -> GroupOperation {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let now = context.operations().read(STORE, group).await.unwrap().unwrap();
            assert_eq!(now.record().id, operation_id);
            assert!(!submission::at_rest(now.record().state), "{:?}", now.record());
            if now.record().waiting.contains("no answer") {
                break now.record().clone();
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the original executor reports the frozen node")
}

async fn write_witness(kv: &PaxosKvClient, group: u64) {
    let written = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if kv.put(STORE, group, b"witness", b"chosen", None).await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    written.expect("the original configuration acknowledges a witness");
}

/// Start at the durable Installing cut before an executor has claimed a
/// removal. This avoids racing docker pause against individual install RPCs.
async fn frozen_removal(
    ctx: &OpContext,
    servers: &[ServerClient],
    kv: &PaxosKvClient,
    group: u64,
    frozen: u64,
    removed_node: u64,
    supersede: bool,
) {
    let before = ready_of(ctx, STORE, group).await;
    assert!(before.boundary_slot.is_none());
    let replica = |node| {
        before
            .members
            .iter()
            .find(|m| m.node_id == node)
            .unwrap()
            .replica_id
    };
    let remove_kind = |id, unreachable| GroupOperationKind::RemoveReplica {
        replica_id: id,
        unreachable,
    };
    let requested: Vec<_> = before
        .members
        .iter()
        .filter(|m| m.node_id != removed_node)
        .cloned()
        .collect();
    write_witness(kv, group).await;
    servers[index_of(removed_node)]
        .step_down(
            STORE,
            group,
            &crowdb_protocol::mgmt::StepDownRequest {
                reason: "removal at the Installing cut".into(),
            },
        )
        .await
        .unwrap();
    let installing = ctx
        .membership()
        .begin_change(STORE, group, before.epoch, requested)
        .await
        .unwrap();
    control_until("pause", frozen, "paused").await;
    let context = ctx.membership_ops();
    if frozen == removed_node && supersede {
        // Exercise resumption after discovery has forgotten the frozen member.
        wait_for_registrations(&context, &[frozen], false).await;
    }
    let original = submission::submit(&context, STORE, group, remove_kind(replica(removed_node), false))
        .await
        .unwrap();
    let waiting = wait_for_frozen_member(&context, group, original.id).await;
    assert_eq!(
        ctx.membership()
            .read(STORE, group)
            .await
            .unwrap()
            .unwrap()
            .record(),
        installing.record()
    );
    let id = if supersede {
        submission::submit(&context, STORE, group, remove_kind(replica(frozen), true))
            .await
            .unwrap()
            .id
    } else {
        control_until("unpause", frozen, "running").await;
        original.id
    };
    let ended = tokio::time::timeout(
        Duration::from_secs(35),
        submission::follow(&context, STORE, group, id, Duration::from_millis(50), |_| {}),
    )
    .await
    .expect("the removal finishes")
    .unwrap();
    assert_eq!(ended.state, GroupOperationState::Succeeded, "{ended:?}");
    if supersede {
        assert!(ended.id > original.id);
        control_until("unpause", frozen, "running").await;
    } else {
        assert_eq!(ended.executor, waiting.executor);
    }
    let ready = ready_of(ctx, STORE, group).await;
    assert_eq!(
        ready.epoch,
        installing.record().epoch + u64::from(supersede && frozen != removed_node)
    );
    let expected: Vec<_> = before
        .members
        .iter()
        .filter(|m| m.node_id != removed_node && !(supersede && m.node_id == frozen))
        .cloned()
        .collect();
    assert_eq!(ready.members, expected);
    wait_for_installed_members(servers, group, &ready).await;
    let read = kv
        .get(STORE, group, b"witness", ReadMode::Linearizable, None)
        .await
        .unwrap();
    assert!(matches!(read, GetOutcome::Found { value, .. } if value.as_ref() == b"chosen"));
}

#[tokio::test]
#[ignore = "requires four owned release KV nodes"]
async fn a_frozen_staying_or_removed_member_returns_or_is_removed_without_its_node() {
    let (http, base, ips) = setup(4);
    let servers: Vec<_> = ips
        .iter()
        .map(|ip| ServerClient::new(format!("http://{ip}:7000")).unwrap())
        .collect();
    let leader = group_zero_leader(&servers).await;
    let others: Vec<_> = (1..=4).filter(|n| *n != leader).collect();
    let frozen = others[0];
    let survivors = [leader, others[1], others[2]];
    let ctx = context_through(&ips, &survivors);
    let kv = PaxosKvClient::new(ClientConfig::new(
        survivors
            .iter()
            .map(|n| format!("http://{}:7000", ips[index_of(*n)]))
            .collect(),
    ));
    request(
        &http,
        &base,
        Method::POST,
        "/api/stores",
        json!({"store_id":STORE,"nodes":[1,2,3,4]}),
        201,
    )
    .await;
    let registry = ctx.membership_ops();
    for (group, removed, supersede) in [
        (71, others[1], false),
        (72, frozen, false),
        (73, others[1], true),
        (74, frozen, true),
    ] {
        // A paused process can outlive its KV registration. Creating a group
        // needs all four live endpoints, including the node just unpaused.
        wait_for_registrations(&registry, &[1, 2, 3, 4], true).await;
        request(
            &http,
            &base,
            Method::POST,
            "/api/stores/7/groups",
            json!({"group_id":group,"replica_id":1,"nodes":[1,2,3,4]}),
            201,
        )
        .await;
        frozen_removal(&ctx, &servers, &kv, group, frozen, removed, supersede).await;
    }
}
