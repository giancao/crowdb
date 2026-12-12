// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! A member whose node does not answer is taken out of its group without
//! that node: the node is sent no request, the members that stay install
//! the epoch without the replica and stop answering it, and what the node
//! holds of the group is deleted when it answers again. The same removal
//! is the way out of a change that is recorded and waits for a node.

#[path = "unreachable_member/wal_retention.rs"]
mod wal_retention;

#[path = "common/default_metadata.rs"]
mod default_metadata;
#[path = "common/default_preparation.rs"]
mod default_preparation;
#[path = "common/membership_nodes.rs"]
mod membership_nodes;

use std::sync::atomic::{AtomicBool, AtomicU16, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::Router;
use crowdb_console_shared::ops::OpContext;
use crowdb_paxos_kv::cluster::group_operations::{KvGroupMutation, KvGroupOperations, KvReadConsistency};
use crowdb_paxos_kv::cluster::PxKvStore;
use crowdb_paxos_kv_client::membership_ops::cleanup::clean;
use crowdb_paxos_kv_client::membership_ops::executor::{self, LeaderProbe};
use crowdb_paxos_kv_client::membership_ops::submission;
use crowdb_protocol::kv_membership::{
    GroupMembershipState, GroupOperation, GroupOperationKind, GroupOperationState,
};
use membership_nodes::{record, replica_ids, single_member_group_layered, TestNode};

/// The reads of a replica: when each began and the value it returned.
type Reads = Vec<(Instant, Option<Vec<u8>>)>;

fn always() -> LeaderProbe {
    Arc::new(|| true)
}

/// The management API of a node, as the tests switch it off: while `silent`
/// is set every request is answered with `503` and counted in `asked`.
#[derive(Clone, Default)]
struct Console {
    silent: Arc<AtomicBool>,
    asked: Arc<AtomicUsize>,
}

impl Console {
    fn layer(&self) -> impl Fn(Router) -> Router {
        let console = self.clone();
        move |router| {
            router.layer(axum::middleware::from_fn_with_state(
                console.clone(),
                |State(console): State<Console>,
                 request: axum::extract::Request,
                 next: axum::middleware::Next| async move {
                    if console.silent.load(Ordering::SeqCst) {
                        console.asked.fetch_add(1, Ordering::SeqCst);
                        return StatusCode::SERVICE_UNAVAILABLE.into_response();
                    }
                    next.run(request).await
                },
            ))
        }
    }
}

async fn operation(ctx: &OpContext) -> GroupOperation {
    let operations = ctx.membership_ops().operations();
    operations.read(0, 1).await.unwrap().unwrap().record().clone()
}

/// Submit `kind` for group 1 and carry it out as the leader of Group 0.
async fn carry_out(ctx: &OpContext, kind: GroupOperationKind) -> GroupOperation {
    submission::submit(&ctx.membership_ops(), 0, 1, kind)
        .await
        .unwrap();
    executor::execute(&ctx.membership_ops(), &always(), 0, 1).await;
    operation(ctx).await
}

async fn add_on(ctx: &OpContext, node_id: u64) {
    let added = carry_out(ctx, GroupOperationKind::AddReplica { node_id }).await;
    assert_eq!(added.state, GroupOperationState::Succeeded, "{added:?}");
}

const fn without_node(replica_id: u64) -> GroupOperationKind {
    GroupOperationKind::RemoveReplica {
        replica_id,
        unreachable: true,
    }
}

fn replica_on(store: &PxKvStore) -> Option<(u64, bool)> {
    let group = store.get_group(1)?;
    let replica = group.local_replica();
    Some((replica.id, replica.voting))
}

fn operations(store: &PxKvStore) -> KvGroupOperations {
    KvGroupOperations::new(store.get_group(1).expect("the node holds group 1"), 1 << 20)
}

async fn put(store: &PxKvStore, value: &'static [u8]) -> bool {
    let put = KvGroupMutation::Put {
        key: b"key".to_vec().into(),
        value: value.to_vec().into(),
    };
    operations(store).write(&[put], None).await.is_ok()
}

/// The store among `stores` whose replica of group 1 leads, waited for.
async fn leader_among<'a>(stores: &[&'a Arc<PxKvStore>]) -> &'a Arc<PxKvStore> {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let leads = |store: &&Arc<PxKvStore>| {
            store
                .get_group(1)
                .is_some_and(|group| group.local_replica().is_leader())
        };
        if let Some(leader) = stores.iter().copied().find(leads) {
            return leader;
        }
        assert!(Instant::now() < deadline, "group 1 has no leader");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// The leader of a group of three does not answer the console. It is taken
/// out without its node: the node is sent nothing, the two members that
/// stay go on as the group, and the replica that was the leader, which
/// still runs, gets no write through and serves no read once the group has
/// a value it does not hold. When its node answers again, the group it
/// still holds is deleted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_whose_node_does_not_answer_is_removed_and_leads_no_more() {
    let consoles = [Console::default(), Console::default(), Console::default()];
    let fixture = single_member_group_layered(consoles[0].layer()).await;
    let ctx = &fixture.authority.ctx;
    let seven = TestNode::start_layered(ctx, 7, consoles[1].layer()).await;
    let nine = TestNode::start_layered(ctx, 9, consoles[2].layer()).await;
    add_on(ctx, 7).await;
    add_on(ctx, 9).await;
    let stores = [&fixture.stores[0], &seven.store, &nine.store];
    let before = record(ctx).await;
    assert_eq!(replica_ids(&before), vec![1, 2, 3]);

    let leader = leader_among(&stores).await;
    assert!(put(leader, b"before").await);
    let (leader_id, _) = replica_on(leader).unwrap();
    let index = stores
        .iter()
        .position(|store| Arc::ptr_eq(store, leader))
        .unwrap();
    let node_id = [2, 7, 9][index];
    let staying: Vec<&Arc<PxKvStore>> = stores
        .iter()
        .copied()
        .filter(|store| !Arc::ptr_eq(store, leader))
        .collect();
    consoles[index].silent.store(true, Ordering::SeqCst);

    // The replica that leads is read all the while: when each read began
    // and what it returned.
    let reads: Arc<Mutex<Reads>> = Arc::default();
    let reading = Arc::new(AtomicBool::new(true));
    let reader = tokio::spawn({
        let (leader, reads, reading) = (Arc::clone(leader), Arc::clone(&reads), Arc::clone(&reading));
        async move {
            while reading.load(Ordering::SeqCst) {
                let began = Instant::now();
                let read = operations(&leader)
                    .get(b"key", KvReadConsistency::Linearizable)
                    .await;
                let value = read.ok().and_then(|read| read.value).map(|value| value.to_vec());
                reads.lock().unwrap().push((began, value));
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        }
    });

    let removed = carry_out(ctx, without_node(leader_id)).await;
    assert_eq!(removed.state, GroupOperationState::Succeeded, "{removed:?}");
    let after = record(ctx).await;
    assert_eq!(after.installation, GroupMembershipState::Ready);
    assert_eq!(after.epoch, before.epoch + 1);
    assert!(after.members.iter().all(|member| member.replica_id != leader_id));
    assert_eq!(after.members.len(), 2);
    // Its node was sent nothing, and holds the replica as it did.
    assert_eq!(consoles[index].asked.load(Ordering::SeqCst), 0);
    assert_eq!(replica_on(leader), Some((leader_id, true)));

    // The two that stay elect a leader and take a write.
    let next = leader_among(&staying).await;
    let deadline = Instant::now() + Duration::from_secs(20);
    while !put(next, b"after").await {
        assert!(Instant::now() < deadline, "the group takes no write");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let written = Instant::now();
    // The replica that was removed gets no write through, and stops leading.
    assert!(!put(leader, b"from the removed leader").await);
    let deadline = Instant::now() + Duration::from_secs(10);
    while leader.get_group(1).unwrap().local_replica().is_leader() {
        assert!(Instant::now() < deadline, "the removed replica still leads");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    reading.store(false, Ordering::SeqCst);
    reader.await.unwrap();
    let reads: Reads = std::mem::take(&mut *reads.lock().unwrap());
    let stale: Vec<_> = reads
        .iter()
        .filter(|(began, value)| *began > written && value.is_some())
        .collect();
    assert!(
        stale.is_empty(),
        "the removed replica served a read after the group had moved on: {stale:?}"
    );
    assert!(reads.iter().any(|(began, _)| *began > written));
    // It did serve reads while it led.
    assert!(reads
        .iter()
        .any(|(_, value)| value.as_deref() == Some(b"before".as_slice())));
    let read = operations(next)
        .get(b"key", KvReadConsistency::Linearizable)
        .await
        .unwrap();
    assert_eq!(read.value.as_deref(), Some(b"after".as_slice()));

    // The node answers again: what it holds of the group is deleted.
    consoles[index].silent.store(false, Ordering::SeqCst);
    let cleaned = clean(&ctx.membership_ops()).await;
    assert_eq!(cleaned.len(), 1, "{cleaned:?}");
    assert_eq!(
        (
            cleaned[0].replica_id,
            cleaned[0].node_id,
            cleaned[0].removed_member
        ),
        (leader_id, node_id, true)
    );
    assert_eq!(replica_on(leader), None);
    assert!(staying.iter().all(|store| replica_on(store).is_some()));
}

/// The members that stay must be a majority of the configuration the
/// replica leaves, and each of them must answer. Otherwise the removal
/// does not begin: no change is recorded.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removal_without_the_node_needs_a_majority_that_answers() {
    let consoles = [Console::default(), Console::default(), Console::default()];
    let fixture = single_member_group_layered(consoles[0].layer()).await;
    let ctx = &fixture.authority.ctx;
    let _seven = TestNode::start_layered(ctx, 7, consoles[1].layer()).await;
    let _nine = TestNode::start_layered(ctx, 9, consoles[2].layer()).await;
    add_on(ctx, 7).await;

    // One of two stays: no majority of the two.
    let two = record(ctx).await;
    let refused = carry_out(ctx, without_node(2)).await;
    assert_eq!(refused.state, GroupOperationState::Failed, "{refused:?}");
    assert!(
        refused
            .error
            .as_ref()
            .is_some_and(|error| error.contains("no majority")),
        "{refused:?}"
    );
    assert_eq!(record(ctx).await, two);

    // Two of three stay, and one of the two does not answer.
    add_on(ctx, 9).await;
    let three = record(ctx).await;
    consoles[1].silent.store(true, Ordering::SeqCst);
    consoles[2].silent.store(true, Ordering::SeqCst);
    let refused = carry_out(ctx, without_node(3)).await;
    assert_eq!(refused.state, GroupOperationState::Failed, "{refused:?}");
    assert!(consoles[1].asked.load(Ordering::SeqCst) > 0);
    assert_eq!(consoles[2].asked.load(Ordering::SeqCst), 0);
    assert_eq!(record(ctx).await, three);
    consoles[1].silent.store(false, Ordering::SeqCst);
    consoles[2].silent.store(false, Ordering::SeqCst);

    // A replica Group 0 does not name is refused before anything is recorded.
    let unknown = submission::submit(&ctx.membership_ops(), 0, 1, without_node(8)).await;
    assert!(unknown.is_err(), "{unknown:?}");
    // Group 0 takes no such operation for itself.
    let system = submission::submit(&ctx.membership_ops(), 0, 0, without_node(1)).await;
    assert!(system.is_err(), "{system:?}");
}

/// The management router of a node that answers the installs of a
/// membership epoch with `status` while it is not zero.
fn installs_answered_with(status: &Arc<AtomicU16>) -> impl Fn(Router) -> Router {
    let status = Arc::clone(status);
    move |router| {
        router.layer(axum::middleware::from_fn_with_state(
            Arc::clone(&status),
            |State(status): State<Arc<AtomicU16>>,
             request: axum::extract::Request,
             next: axum::middleware::Next| async move {
                let answer = status.load(Ordering::SeqCst);
                if answer != 0 && request.headers().contains_key("x-crowdb-membership-epoch") {
                    return StatusCode::from_u16(answer).unwrap().into_response();
                }
                next.run(request).await
            },
        ))
    }
}

/// An addition is recorded and waits for the node of the replica it adds,
/// which does not answer the install. A group takes no other operation
/// meanwhile, except the removal of that replica without its node: it
/// takes the place of the addition, completes the recorded change without
/// the node and removes the replica as the next change. The executor of
/// the addition stops. What the node holds is deleted when it answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_that_waits_for_a_node_is_completed_without_it() {
    let fixture = single_member_group_layered(|router| router).await;
    let ctx = &fixture.authority.ctx;
    let seven = TestNode::start(ctx, 7).await;
    add_on(ctx, 7).await;
    let unanswered = Arc::new(AtomicU16::new(0));
    let nine = TestNode::start_layered(ctx, 9, installs_answered_with(&unanswered)).await;
    let before = record(ctx).await;

    unanswered.store(StatusCode::SERVICE_UNAVAILABLE.as_u16(), Ordering::SeqCst);
    let context = ctx.membership_ops();
    let addition = submission::submit(&context, 0, 1, GroupOperationKind::AddReplica { node_id: 9 })
        .await
        .unwrap();
    let waiting = tokio::spawn({
        let context = ctx.membership_ops();
        async move { executor::execute(&context, &always(), 0, 1).await }
    });
    let deadline = Instant::now() + Duration::from_secs(30);
    while !operation(ctx).await.waiting.contains("no answer") {
        assert!(Instant::now() < deadline, "the addition does not wait for node 9");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(matches!(
        record(ctx).await.installation,
        GroupMembershipState::Installing { .. }
    ));

    // The group takes no other operation, and no removal that asks the node.
    let other = submission::submit(&context, 0, 1, GroupOperationKind::AddReplica { node_id: 8 }).await;
    assert!(other.is_err(), "{other:?}");
    let asking = GroupOperationKind::RemoveReplica {
        replica_id: 3,
        unreachable: false,
    };
    assert!(submission::submit(&context, 0, 1, asking).await.is_err());

    let removal = submission::submit(&context, 0, 1, without_node(3)).await.unwrap();
    assert_eq!(removal.id, addition.id + 1);
    tokio::time::timeout(Duration::from_secs(10), waiting)
        .await
        .expect("the executor of the addition finds the record no longer its own")
        .unwrap();
    executor::execute(&ctx.membership_ops(), &always(), 0, 1).await;
    let removed = operation(ctx).await;
    assert_eq!(
        (removed.id, removed.state),
        (removal.id, GroupOperationState::Succeeded),
        "{removed:?}"
    );
    // The recorded change was completed, and the replica removed by the next.
    let after = record(ctx).await;
    assert_eq!(after.installation, GroupMembershipState::Ready);
    assert_eq!((after.epoch, replica_ids(&after)), (before.epoch + 2, vec![1, 2]));
    for store in [&fixture.stores[0], &seven.store] {
        let group = store.get_group(1).unwrap();
        assert_eq!(group.membership_epoch(), after.epoch);
        let remotes: Vec<u64> = group
            .remote_replica_info()
            .into_iter()
            .map(|(id, _, _)| id)
            .collect();
        assert!(!remotes.contains(&3), "{remotes:?}");
    }
    let next = leader_among(&[&fixture.stores[0], &seven.store]).await;
    let deadline = Instant::now() + Duration::from_secs(20);
    while !put(next, b"after").await {
        assert!(Instant::now() < deadline, "the group takes no write");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Node 9 never installed: it holds the replica as it joined.
    assert_eq!(replica_on(&nine.store).map(|(id, _)| id), Some(3));
    unanswered.store(0, Ordering::SeqCst);
    let cleaned = clean(&ctx.membership_ops()).await;
    assert_eq!(cleaned.len(), 1, "{cleaned:?}");
    assert_eq!((cleaned[0].replica_id, cleaned[0].node_id), (3, 9));
    assert_eq!(replica_on(&nine.store), None);
}

/// Carry the operation of group 1 out in the background and wait until it
/// reports that a node does not answer: its change is recorded by then.
async fn waiting_for_a_node(ctx: &OpContext) -> tokio::task::JoinHandle<()> {
    let waiting = tokio::spawn({
        let context = ctx.membership_ops();
        async move { executor::execute(&context, &always(), 0, 1).await }
    });
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let current = operation(ctx).await;
        if current.waiting.contains("no answer") {
            break;
        }
        assert!(
            matches!(
                current.state,
                GroupOperationState::Submitted | GroupOperationState::Running
            ) && Instant::now() < deadline,
            "the operation does not wait for a node: {current:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(matches!(
        record(ctx).await.installation,
        GroupMembershipState::Installing { .. }
    ));
    waiting
}

/// Take `replica_id` out without its node, in place of the operation that
/// waits, whose executor stops.
async fn removed_in_its_place(ctx: &OpContext, waiting: tokio::task::JoinHandle<()>, replica_id: u64) {
    submission::submit(&ctx.membership_ops(), 0, 1, without_node(replica_id))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), waiting)
        .await
        .expect("the executor that waited finds the record no longer its own")
        .unwrap();
    executor::execute(&ctx.membership_ops(), &always(), 0, 1).await;
    let removed = operation(ctx).await;
    assert_eq!(removed.state, GroupOperationState::Succeeded, "{removed:?}");
}

/// An addition is recorded and one of the members that stay does not
/// install it. The others and the new replica have: the group goes on. The
/// member that does not answer is taken out without its node: the addition
/// is completed with the members that installed, and the member is removed
/// as the next change. The group keeps the replica that was added.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_that_stays_and_does_not_install_is_removed_without_its_node() {
    let fixture = single_member_group_layered(|router| router).await;
    let ctx = &fixture.authority.ctx;
    let unanswered = Arc::new(AtomicU16::new(0));
    let seven = TestNode::start_layered(ctx, 7, installs_answered_with(&unanswered)).await;
    let nine = TestNode::start(ctx, 9).await;
    let eleven = TestNode::start(ctx, 11).await;
    add_on(ctx, 7).await;
    add_on(ctx, 9).await;
    let before = record(ctx).await;
    assert_eq!(replica_ids(&before), vec![1, 2, 3]);

    unanswered.store(StatusCode::SERVICE_UNAVAILABLE.as_u16(), Ordering::SeqCst);
    submission::submit(
        &ctx.membership_ops(),
        0,
        1,
        GroupOperationKind::AddReplica { node_id: 11 },
    )
    .await
    .unwrap();
    let waiting = waiting_for_a_node(ctx).await;
    // Three of the four members have installed: the group has a leader.
    let installed = [&fixture.stores[0], &nine.store, &eleven.store];
    let leader = leader_among(&installed).await;
    let deadline = Instant::now() + Duration::from_secs(20);
    while !put(leader, b"while waiting").await {
        assert!(
            Instant::now() < deadline,
            "the group takes no write while it waits"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    removed_in_its_place(ctx, waiting, 2).await;
    let after = record(ctx).await;
    assert_eq!(after.installation, GroupMembershipState::Ready);
    assert_eq!(
        (after.epoch, replica_ids(&after)),
        (before.epoch + 2, vec![1, 3, 4])
    );
    for store in installed {
        assert_eq!(store.get_group(1).unwrap().membership_epoch(), after.epoch);
    }
    assert_eq!(replica_on(&eleven.store), Some((4, true)));
    let leader = leader_among(&installed).await;
    let deadline = Instant::now() + Duration::from_secs(20);
    while !put(leader, b"after").await {
        assert!(Instant::now() < deadline, "the group takes no write");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Node 7 holds the member in the epoch it was left in, until it answers.
    assert_eq!(replica_on(&seven.store), Some((2, true)));
    unanswered.store(0, Ordering::SeqCst);
    let cleaned = clean(&ctx.membership_ops()).await;
    assert_eq!(cleaned.len(), 1, "{cleaned:?}");
    assert_eq!((cleaned[0].replica_id, cleaned[0].node_id), (2, 7));
    assert_eq!(replica_on(&seven.store), None);
}

/// A removal is recorded, the members that stay have installed it, and the
/// node of the replica it removes does not delete its group. The group
/// runs with the members that stay; only the operation does not end.
/// Removing the same replica without its node ends it: nothing more is
/// installed, and the node's group is deleted when the node answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removal_that_waits_for_the_removed_node_is_ended_without_it() {
    let fixture = single_member_group_layered(|router| router).await;
    let ctx = &fixture.authority.ctx;
    let seven = TestNode::start(ctx, 7).await;
    let unanswered = Arc::new(AtomicU16::new(0));
    let nine = TestNode::start_layered(ctx, 9, installs_answered_with(&unanswered)).await;
    add_on(ctx, 7).await;
    add_on(ctx, 9).await;
    let before = record(ctx).await;

    // The node of replica 3 lets it step down and does not delete its group.
    unanswered.store(StatusCode::SERVICE_UNAVAILABLE.as_u16(), Ordering::SeqCst);
    let asking = GroupOperationKind::RemoveReplica {
        replica_id: 3,
        unreachable: false,
    };
    submission::submit(&ctx.membership_ops(), 0, 1, asking)
        .await
        .unwrap();
    let waiting = waiting_for_a_node(ctx).await;
    let staying = [&fixture.stores[0], &seven.store];
    let leader = leader_among(&staying).await;
    let deadline = Instant::now() + Duration::from_secs(20);
    while !put(leader, b"while waiting").await {
        assert!(
            Instant::now() < deadline,
            "the group takes no write while it waits"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    removed_in_its_place(ctx, waiting, 3).await;
    let after = record(ctx).await;
    assert_eq!(after.installation, GroupMembershipState::Ready);
    // The recorded removal was the change: no other epoch was installed.
    assert_eq!((after.epoch, replica_ids(&after)), (before.epoch + 1, vec![1, 2]));
    for store in staying {
        assert_eq!(store.get_group(1).unwrap().membership_epoch(), after.epoch);
    }

    assert_eq!(replica_on(&nine.store), Some((3, true)));
    unanswered.store(0, Ordering::SeqCst);
    let cleaned = clean(&ctx.membership_ops()).await;
    assert_eq!(cleaned.len(), 1, "{cleaned:?}");
    assert_eq!((cleaned[0].replica_id, cleaned[0].node_id), (3, 9));
    assert_eq!(replica_on(&nine.store), None);
}

/// The same executor finishes the recorded change when a member that stays,
/// or the member being removed, answers its outstanding install again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_returning_member_completes_the_original_install() {
    let fixture = single_member_group_layered(|router| router).await;
    let ctx = &fixture.authority.ctx;
    let response = Arc::new(AtomicU16::new(0));
    let seven = TestNode::start_layered(ctx, 7, installs_answered_with(&response)).await;
    let nine = TestNode::start(ctx, 9).await;
    add_on(ctx, 7).await;
    let initial = record(ctx).await;
    for kind in [
        GroupOperationKind::AddReplica { node_id: 9 },
        GroupOperationKind::RemoveReplica {
            replica_id: 2,
            unreachable: false,
        },
    ] {
        response.store(StatusCode::SERVICE_UNAVAILABLE.as_u16(), Ordering::SeqCst);
        let submitted = submission::submit(&ctx.membership_ops(), 0, 1, kind)
            .await
            .unwrap();
        let waiting = waiting_for_a_node(ctx).await;
        let installing = record(ctx).await;
        let holder = operation(ctx).await;
        assert_eq!(holder.id, submitted.id);
        assert!(holder.waiting.contains("replica 2"), "{holder:?}");
        response.store(0, Ordering::SeqCst);
        tokio::time::timeout(Duration::from_secs(30), waiting)
            .await
            .unwrap()
            .unwrap();
        let ended = operation(ctx).await;
        assert_eq!(ended.state, GroupOperationState::Succeeded, "{ended:?}");
        assert_eq!((ended.id, ended.executor), (submitted.id, holder.executor));
        let ready = record(ctx).await;
        assert_eq!(ready.installation, GroupMembershipState::Ready);
        assert_eq!(
            (ready.epoch, ready.members),
            (installing.epoch, installing.members)
        );
    }
    let after = record(ctx).await;
    assert_eq!(
        (after.epoch, replica_ids(&after)),
        (initial.epoch + 2, vec![1, 3])
    );
    assert_eq!(replica_on(&seven.store), None);
    assert_eq!(replica_on(&nine.store), Some((3, true)));
}

/// Roll one live voter back to a retained root below the installed boundary.
/// The operator removes that old identity and adds the node after the two
/// healthy voters have kept the chosen suffix.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_voter_below_its_boundary_is_removed_and_rejoins_from_its_peers() {
    async fn write_root(stores: &[&Arc<PxKvStore>], target: &TestNode, value: &'static [u8]) -> u64 {
        tokio::time::timeout(Duration::from_secs(20), async {
            while !put(leader_among(stores).await, value).await {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            loop {
                let group = target.store.get_group(1).unwrap();
                if group
                    .local_replica()
                    .learner
                    .engine_get(b"key")
                    .await
                    .is_some_and(|(_, held)| held == value)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("both voters hold the chosen value");
        target.client.flush(0, 1, true).await.unwrap().unwrap()
    }
    let fixture = single_member_group_layered(|router| router).await;
    let ctx = &fixture.authority.ctx;
    let target = TestNode::start_with_tree(ctx, 7, "block", |router| router).await;
    let peer = TestNode::start(ctx, 9).await;
    add_on(ctx, 7).await;
    let first_pair = [&fixture.stores[0], &target.store];
    let coverage = write_root(&first_pair, &target, b"old").await;
    let root = target
        .client
        .list_local_roots(0, 1, 2)
        .await
        .unwrap()
        .into_iter()
        .rfind(|root| root.last_applied_slot == coverage)
        .unwrap();
    let latest = write_root(&first_pair, &target, b"chosen suffix").await;
    assert!(latest > coverage);
    // Install a subsequent epoch on replica 2 that carries the new boundary.
    add_on(ctx, 9).await;
    let remove = |replica_id| GroupOperationKind::RemoveReplica {
        replica_id,
        unreachable: false,
    };
    let removed = carry_out(ctx, remove(3)).await;
    assert_eq!(removed.state, GroupOperationState::Succeeded, "{removed:?}");
    add_on(ctx, 9).await;
    let boundary = target.store.get_group(1).unwrap().membership_boundary_slot();
    assert!(boundary >= latest);
    target
        .client
        .check_local_root(0, 1, 2, root.snapshot_seq)
        .await
        .unwrap();
    target
        .client
        .set_latest_local_root(0, 1, 2, root.snapshot_seq)
        .await
        .unwrap();
    {
        let behind = target.store.get_group(1).unwrap();
        assert_eq!(behind.local_replica().contiguous_applied(), coverage);
        assert_eq!(behind.membership_boundary_slot(), boundary);
        assert!(behind
            .status()
            .messages
            .iter()
            .any(|msg| msg.contains("needs a snapshot")));
        assert!(!behind.leader_read_ready());
    }
    let removed = carry_out(ctx, remove(2)).await;
    assert_eq!(removed.state, GroupOperationState::Succeeded, "{removed:?}");
    assert!(target.store.get_group(1).is_none());
    let added = carry_out(ctx, GroupOperationKind::AddReplica { node_id: 7 }).await;
    assert_eq!(added.state, GroupOperationState::Succeeded, "{added:?}");
    let new_id = added.replica_id.unwrap();
    assert!(new_id > 4);
    let group = target.store.get_group(1).unwrap();
    assert_eq!(
        (group.local_replica().id, group.local_replica().voting),
        (new_id, true)
    );
    assert!(group.local_replica().contiguous_applied() >= boundary);
    assert_eq!(
        group.local_replica().learner.engine_get(b"key").await.unwrap().1,
        b"chosen suffix"
    );
    assert_eq!(replica_ids(&record(ctx).await), [1, 4, new_id]);
    assert_eq!(replica_on(&peer.store), Some((4, true)));
}

/// The first two voters accept X and the other three choose Y. Removing two
/// of Y's original acceptors leaves a majority that originally accepted X.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_removals_preserve_a_value_chosen_by_the_original_five() {
    use crowdb_paxos_kv::cluster::group_operations::encode_mutations;
    use crowdb_paxos_kv::paxos::roles::{PxAcceptReply, PxBallot, PxLogEntry};

    let fixture = single_member_group_layered(|router| router).await;
    let ctx = &fixture.authority.ctx;
    let mut nodes = Vec::new();
    for id in [7, 9, 11, 13] {
        nodes.push(TestNode::start(ctx, id).await);
        add_on(ctx, id).await;
    }
    let mut stores = vec![&fixture.stores[0]];
    stores.extend(nodes.iter().map(|node| &node.store));
    let initial = record(ctx).await;
    assert_eq!(replica_ids(&initial), [1, 2, 3, 4, 5]);
    let leader = leader_among(&stores).await;
    let group = leader.get_group(1).unwrap();
    let term = group.local_replica().current_term_snapshot();
    let slot = group.local_replica().accepted_log_tip().1 + 1;
    let accepted = |term, proposer, value: &'static [u8]| PxLogEntry {
        slot,
        term,
        ballot: PxBallot::new(0, proposer),
        payload: encode_mutations(&[KvGroupMutation::Put {
            key: b"overlap".as_slice().into(),
            value: value.into(),
        }])
        .into(),
    };
    let old = accepted(term, group.local_replica().id, b"X");
    // This leader may be one of the replicas whose Tree must close during removal.
    drop(group);
    let chosen = accepted(term + 1, 3, b"Y");
    for (index, store) in stores.iter().enumerate() {
        let group = store.get_group(1).unwrap();
        let entry = if index < 2 { &old } else { &chosen };
        let reply = group
            .local_replica()
            .handle_accept(entry)
            .await
            .expect("persist accepted entry");
        assert!(matches!(reply, PxAcceptReply::Accepted { .. }));
    }
    for store in &stores {
        let group = store.get_group(1).unwrap();
        group.local_replica().on_chosen_notice(slot, chosen.number());
    }
    for id in [5, 4] {
        let ended = carry_out(
            ctx,
            GroupOperationKind::RemoveReplica {
                replica_id: id,
                unreachable: false,
            },
        )
        .await;
        assert_eq!(ended.state, GroupOperationState::Succeeded, "{ended:?}");
        let removed = stores.pop().unwrap();
        assert!(removed.get_group(1).is_none());
        let ready = record(ctx).await;
        assert_eq!(ready.epoch, initial.epoch + 6 - id);
        assert_eq!(ready.installation, GroupMembershipState::Ready);
        assert_eq!(replica_ids(&ready), (1..id).collect::<Vec<_>>());
        assert!(ready.boundary_slot.is_some_and(|boundary| boundary >= slot));
        tokio::time::timeout(Duration::from_secs(15), async {
            for store in &stores {
                let group = store.get_group(1).unwrap();
                while group.local_replica().contiguous_applied() < slot {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                assert_eq!(
                    group.local_replica().learner.engine_get(b"overlap").await,
                    Some((slot, b"Y".to_vec()))
                );
            }
        })
        .await
        .expect("each surviving Tree contains the original chosen value");
    }
}
