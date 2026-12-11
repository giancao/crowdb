// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Adding a replica records the change in Group 0 only when the replica has
//! caught up and its promotion begins. Whatever fails before that leaves no
//! record: the group's membership can still be changed.

#[path = "common/default_metadata.rs"]
mod default_metadata;
#[path = "common/default_preparation.rs"]
mod default_preparation;
#[path = "common/membership_nodes.rs"]
mod membership_nodes;

#[path = "replica_join/install_backoff.rs"]
mod install_backoff;
#[path = "replica_join/offline_learner.rs"]
mod offline_learner;

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use crowdb_console_shared::clients::http::ServerClient;
use crowdb_console_shared::ops::{kv_logical, OpContext};
use crowdb_paxos_kv::cluster::group_operations::{KvGroupMutation, KvGroupOperations};
use crowdb_paxos_kv::cluster::{PaxosKvServer, PxKvStore};
use crowdb_protocol::kv_membership::GroupMembershipState;
use crowdb_protocol::mgmt::{JoinGroupRequest, RemoteReplicaInfo};
use default_metadata::TestDefaultMetadata;
use membership_nodes::{
    record, register, replica_ids, single_member_group, single_member_group_layered, TestNode,
};
use serde_json::json;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// The remotes the member on `store` holds for group 1.
fn remotes(store: &PxKvStore) -> Vec<(u64, bool)> {
    store
        .get_group(1)
        .unwrap()
        .remote_replica_info()
        .into_iter()
        .map(|(id, _, voting)| (id, voting))
        .collect()
}

/// A node whose replica accepts everything and never applies a slot.
struct StalledNode {
    deleted: Arc<AtomicUsize>,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for StalledNode {
    fn drop(&mut self) {
        self.server.abort();
    }
}

async fn stalled_node(ctx: &OpContext, node: u64, replica_id: u64) -> StalledNode {
    let deleted = Arc::new(AtomicUsize::new(0));
    let app = Router::new()
        .route("/stores", post(|| async { StatusCode::CONFLICT }))
        .route(
            "/stores/:sid/groups/:gid/join",
            post(|| async {
                let started = json!({"start": "snapshot", "start_slot": 0});
                (StatusCode::CREATED, Json(started))
            }),
        )
        .route("/stores/:sid/groups/:gid/remotes", post(|| async { StatusCode::OK }))
        .route(
            "/stores/:sid/groups/:gid",
            delete(|State(deleted): State<Arc<AtomicUsize>>| async move {
                deleted.fetch_add(1, Ordering::SeqCst);
                StatusCode::OK
            }),
        )
        .route(
            "/topology",
            get(move || async move {
                Json(json!({"stores": [{"store_id": 0, "listen_addr": "127.0.0.1:1", "groups": [{
                    "group_id": 1, "leader_id": 0, "local_replica_id": replica_id, "force_classic": false,
                    "local_replica": {"id": replica_id, "role": "follower", "voting": false, "kv_store": {}},
                    "read_state": {"lease_valid": 0, "contiguous_applied": 0, "safe_slot": 0},
                    "durable_slot": 0
                }]}]}))
            }),
        )
        .with_state(Arc::clone(&deleted));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    register(ctx, node, &origin).await;
    StalledNode { deleted, server }
}

/// An addition whose replica makes no progress below the boundary is rolled
/// back after the stall time. Nothing of it was recorded, so a replica can
/// be added on another node right away.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_addition_that_stalls_leaves_no_record_and_another_can_begin() {
    let fixture = single_member_group().await;
    let ctx = &fixture.authority.ctx;
    // A write, then a first addition: its record carries a boundary above
    // slot 0 that the members of the next change are held to.
    ctx.kv().put(0, 1, b"key", b"value", None).await.unwrap();
    let first = TestNode::start(ctx, 7).await;
    let added = kv_logical::add_replica(ctx, 0, 1, 7).await.unwrap();
    let before = record(ctx).await;
    assert_eq!(before.installation, GroupMembershipState::Ready);
    assert!(
        before.boundary_slot.is_some_and(|boundary| boundary > 0),
        "{before:?}"
    );
    assert!(first.store.get_group(1).unwrap().local_replica().voting);

    let stalled = stalled_node(ctx, 9, added + 1).await;
    let started = std::time::Instant::now();
    let error = kv_logical::add_replica(ctx, 0, 1, 9).await.unwrap_err();
    assert!(
        error.to_string().contains("has stayed at applied slot 0"),
        "{error}"
    );
    assert!(!error.to_string().contains("rollback incomplete"), "{error}");
    assert!(started.elapsed() >= Duration::from_secs(10));
    assert_eq!(
        stalled.deleted.load(Ordering::SeqCst),
        1,
        "the replica's group is deleted"
    );
    assert_eq!(record(ctx).await, before, "the change was never recorded");
    for store in [&fixture.stores[0], &first.store] {
        assert!(
            remotes(store).iter().all(|(id, _)| *id != added + 1),
            "a member still holds the replica that was rolled back"
        );
    }

    let second = TestNode::start(ctx, 11).await;
    let next = kv_logical::add_replica(ctx, 0, 1, 11).await.unwrap();
    let after = record(ctx).await;
    assert_eq!(after.installation, GroupMembershipState::Ready);
    assert_eq!(after.epoch, before.epoch + 1);
    assert!(replica_ids(&after).contains(&next));
    assert!(second.store.get_group(1).unwrap().local_replica().voting);
}

/// Two coordinators add a replica to one group at once. Group 0 gives each
/// its own replica id, so the registration and the rollback of one do not
/// touch the other's replica. Each lets its replica catch up; the
/// conditional write of `Installing` admits one, and the other rolls its
/// own replica back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn of_two_additions_at_once_one_is_recorded_and_the_other_rolled_back() {
    let fixture = single_member_group().await;
    let ctx = &fixture.authority.ctx;
    let before = record(ctx).await;
    let nodes = [TestNode::start(ctx, 7).await, TestNode::start(ctx, 9).await];

    let (first, second) = tokio::join!(
        kv_logical::add_replica(ctx, 0, 1, 7),
        kv_logical::add_replica(ctx, 0, 1, 9),
    );
    let outcomes = [first, second];
    let won: Vec<usize> = (0..2).filter(|index| outcomes[*index].is_ok()).collect();
    assert_eq!(won.len(), 1, "{outcomes:?}");
    let (won, lost) = (won[0], 1 - won[0]);
    let added = *outcomes[won].as_ref().unwrap();
    let error = outcomes[lost].as_ref().unwrap_err().to_string();
    assert!(!error.contains("rollback incomplete"), "{error}");

    let after = record(ctx).await;
    assert_eq!(after.installation, GroupMembershipState::Ready);
    assert_eq!(after.epoch, before.epoch + 1);
    assert_eq!(after.members.len(), before.members.len() + 1);
    assert!(replica_ids(&after).contains(&added));
    assert!(nodes[won].store.get_group(1).unwrap().local_replica().voting);
    assert!(
        nodes[lost].store.get_group(1).is_none(),
        "the losing replica is deleted"
    );
    // The member holds the replica that was added, voting, and nothing of
    // the one that was rolled back.
    assert_eq!(remotes(&fixture.stores[0]), vec![(added, true)]);
    let member_id = before.members[0].replica_id;
    assert_eq!(remotes(&nodes[won].store), vec![(member_id, true)]);
}

/// A coordinator that exits while its replica catches up leaves a
/// non-voting replica that no record names. Removing it drops it from the
/// members and deletes its group without a membership change, and the
/// group's membership can be changed before and after.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_left_non_voting_is_removed_without_a_membership_change() {
    let fixture = single_member_group().await;
    let ctx = &fixture.authority.ctx;
    let before = record(ctx).await;
    let member = &fixture.stores[0];
    let member_client = ServerClient::new(fixture.endpoints[0].clone()).unwrap();
    let member_endpoint = member.listen_addr().unwrap().to_string();
    let member_id = before.members[0].replica_id;

    // What the coordinator did before it exited: the join and both
    // registrations.
    let left = TestNode::start(ctx, 7).await;
    let join = JoinGroupRequest {
        replica_id: 41,
        peer_endpoint: member_endpoint.clone(),
        bootstrap: None,
        membership_boundary_slot: 0,
    };
    left.client.join_group(0, 1, &join).await.unwrap();
    let remote = |replica_id: u64, endpoint: String, voting: bool| RemoteReplicaInfo {
        replica_id,
        endpoint,
        voting,
    };
    member_client
        .add_remote_replicas(
            0,
            1,
            &[remote(41, left.store.listen_addr().unwrap().to_string(), false)],
        )
        .await
        .unwrap();
    left.client
        .add_remote_replicas(0, 1, &[remote(member_id, member_endpoint, true)])
        .await
        .unwrap();
    assert_eq!(remotes(member), vec![(41, false)]);
    assert!(!left.store.get_group(1).unwrap().local_replica().voting);
    assert_eq!(record(ctx).await, before);

    // Another change is not held up by the replica that was left.
    let other = TestNode::start(ctx, 9).await;
    let added = kv_logical::add_replica(ctx, 0, 1, 9).await.unwrap();
    let grown = record(ctx).await;
    assert_eq!(grown.epoch, before.epoch + 1);

    kv_logical::remove_replica(ctx, 0, 1, 41).await.unwrap();
    assert!(left.store.get_group(1).is_none(), "its group is deleted");
    for store in [member, &other.store] {
        assert!(remotes(store).iter().all(|(id, _)| *id != 41));
        assert_eq!(store.get_group(1).unwrap().membership_epoch(), grown.epoch);
    }
    assert_eq!(record(ctx).await, grown, "no membership change was made");
    // A replica that is not there is not found.
    assert!(kv_logical::remove_replica(ctx, 0, 1, 41).await.is_err());

    // And a change after it goes through.
    kv_logical::remove_replica(ctx, 0, 1, added).await.unwrap();
    let shrunk = record(ctx).await;
    assert_eq!(shrunk.installation, GroupMembershipState::Ready);
    assert_eq!(shrunk.epoch, grown.epoch + 1);
    assert_eq!(replica_ids(&shrunk), replica_ids(&before));
}

/// Group 0 gives each replica id of a group out once: above the ids the
/// group already uses, and never twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn group_zero_gives_each_replica_id_out_once() {
    let fixture = single_member_group().await;
    let authority = fixture.authority.ctx.membership();
    let take = |floor: u64| {
        let authority = authority.clone();
        async move { authority.allocate_replica_id(0, 1, floor).await.unwrap() }
    };

    assert_eq!(take(2).await, 2);
    assert_eq!(take(2).await, 3);
    // The group uses a higher id than Group 0 has given out.
    assert_eq!(take(20).await, 20);
    assert_eq!(take(2).await, 21);

    let (first, second) = tokio::join!(take(2), take(2));
    assert_ne!(first, second);
}

/// The id of a member that was removed is not given to a replica that
/// joins later, also when the member is one of the group's first: those
/// did not take their ids from Group 0.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_id_of_a_removed_member_is_not_given_out_again() {
    let fixture = TestDefaultMetadata::start(&[2, 7, 9]).await;
    tokio::time::timeout(Duration::from_secs(15), async {
        while !fixture.ensure().await.unwrap() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the group becomes readable");
    let ctx = &fixture.authority.ctx;
    ctx.sysmd().add_store(0, &[2, 7, 9]).await.unwrap();
    let removed = *replica_ids(&record(ctx).await).iter().max().unwrap();

    kv_logical::remove_replica(ctx, 0, 1, removed).await.unwrap();
    assert!(!replica_ids(&record(ctx).await).contains(&removed));
    let _node = TestNode::start(ctx, 11).await;
    let added = kv_logical::add_replica(ctx, 0, 1, 11).await.unwrap();
    assert_eq!(added, removed + 1);
}

/// What the Group 0 client had sent before and after each request that
/// installs a membership epoch on a node: the requests that carry the epoch.
#[derive(Default)]
struct InstallObserver {
    group_zero: std::sync::OnceLock<Arc<crowdb_paxos_kv_client::PaxosKvClient>>,
    installs: std::sync::Mutex<Vec<(u64, u64)>>,
}

impl InstallObserver {
    fn sent(&self) -> u64 {
        self.group_zero.get().map_or(0, |kv| kv.requests_sent())
    }

    /// The node's router, watched by this observer.
    fn watching(self: &Arc<Self>, router: Router) -> Router {
        router.layer(axum::middleware::from_fn_with_state(
            Arc::clone(self),
            |State(observer): State<Arc<Self>>,
             request: axum::extract::Request,
             next: axum::middleware::Next| async move {
                let install = request.headers().contains_key("x-crowdb-membership-epoch");
                let before = observer.sent();
                let response = next.run(request).await;
                if install {
                    observer.installs.lock().unwrap().push((before, observer.sent()));
                }
                response
            },
        ))
    }

    /// How many installs were seen since the last call, and how many
    /// requests the Group 0 client sent between the start of the first and
    /// the end of the last.
    fn take(&self) -> (usize, u64) {
        let installs = std::mem::take(&mut *self.installs.lock().unwrap());
        let first = installs.iter().map(|(before, _)| *before).min().unwrap_or(0);
        let last = installs.iter().map(|(_, after)| *after).max().unwrap_or(0);
        (installs.len(), last - first)
    }
}

/// From the first member's install of the next epoch to the last one's the
/// coordinator asks nothing of Group 0: the changed group has no leader in
/// that time, and when it is Group 0 itself nothing could be read from it.
/// What the installs need is resolved before the change is recorded, and
/// the records are written after the last install.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nothing_is_asked_of_group_zero_while_the_members_install() {
    let observer = Arc::new(InstallObserver::default());
    let fixture = single_member_group_layered(|router| observer.watching(router)).await;
    let ctx = &fixture.authority.ctx;
    assert!(observer.group_zero.set(Arc::clone(ctx.kv_arc())).is_ok());
    let _nodes = [
        TestNode::start_layered(ctx, 7, |router| observer.watching(router)).await,
        TestNode::start_layered(ctx, 9, |router| observer.watching(router)).await,
    ];
    let sent = observer.sent();

    kv_logical::add_replica(ctx, 0, 1, 7).await.unwrap();
    assert!(observer.sent() > sent, "the addition reads and writes Group 0");
    // The member installs, then the replica that joins.
    assert_eq!(observer.take(), (2, 0));
    let last = kv_logical::add_replica(ctx, 0, 1, 9).await.unwrap();
    assert_eq!(observer.take(), (3, 0));
    assert_eq!(record(ctx).await.installation, GroupMembershipState::Ready);

    // The two members that stay drop the remote, one after the other, then
    // the target deletes its group.
    kv_logical::remove_replica(ctx, 0, 1, last).await.unwrap();
    assert_eq!(observer.take(), (3, 0));
    assert_eq!(record(ctx).await.installation, GroupMembershipState::Ready);
}

/// A membership change tells its caller the step it is in and what it
/// waits for: the steps come in order, and the installs name the replicas
/// that have installed and those that have not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_reports_its_steps_and_what_it_waits_for() {
    use kv_logical::ChangeStep;
    let fixture = single_member_group().await;
    let ctx = &fixture.authority.ctx;
    ctx.kv().put(0, 1, b"key", b"value", None).await.unwrap();
    let _nodes = [TestNode::start(ctx, 7).await, TestNode::start(ctx, 9).await];
    kv_logical::add_replica(ctx, 0, 1, 7).await.unwrap();
    let boundary = record(ctx).await.boundary_slot.unwrap();

    let seen = std::sync::Mutex::new(Vec::<(ChangeStep, String)>::new());
    let collect = |step: ChangeStep, waiting: &str| {
        let mut seen = seen.lock().unwrap();
        if seen
            .last()
            .map_or(true, |(last, text)| *last != step || text != waiting)
        {
            seen.push((step, waiting.to_owned()));
        }
    };
    let said = |step: ChangeStep, text: &str| {
        let seen = seen.lock().unwrap();
        seen.iter().any(|(at, waiting)| *at == step && waiting == text)
    };

    let plan = kv_logical::plan_add_replica(ctx, 0, 1, 9).await.unwrap();
    assert_eq!((plan.node_id, plan.replica_id), (9, 3));
    assert!(
        seen.lock().unwrap().is_empty(),
        "the plan changes and reports nothing"
    );
    let added = kv_logical::run_add_replica(ctx, &plan, &collect).await.unwrap();
    assert_eq!(added, 3);

    let order = [
        ChangeStep::Preparing,
        ChangeStep::Joining,
        ChangeStep::CatchingUp,
        ChangeStep::Promoting,
    ];
    let steps: Vec<usize> = seen
        .lock()
        .unwrap()
        .iter()
        .map(|(step, _)| order.iter().position(|known| known == step).unwrap())
        .collect();
    assert!(
        steps.windows(2).all(|pair| pair[0] <= pair[1]),
        "{:?}",
        seen.lock().unwrap()
    );
    let decide = format!("waiting for the leader to decide the slots up to {boundary}");
    assert!(said(ChangeStep::Preparing, &decide), "{:?}", seen.lock().unwrap());
    assert!(said(ChangeStep::Joining, "creating replica 3 on node 9"));
    assert!(seen.lock().unwrap().iter().any(|(step, waiting)| {
        *step == ChangeStep::Joining
            && waiting.starts_with("replica 3 on node 9 starts from a snapshot at slot ")
    }));
    for sentence in [
        "recording the change in Group 0",
        "installing epoch 3: replicas 1, 2, 3 pending",
        "installing epoch 3: replica 1 done, replicas 2, 3 pending",
        "installing epoch 3: replicas 1, 2 done, replica 3 pending",
    ] {
        assert!(
            said(ChangeStep::Promoting, sentence),
            "{sentence}: {:?}",
            seen.lock().unwrap()
        );
    }

    seen.lock().unwrap().clear();
    kv_logical::remove_replica_reporting(ctx, 0, 1, 3, &collect)
        .await
        .unwrap();
    assert!(seen
        .lock()
        .unwrap()
        .iter()
        .all(|(step, _)| *step == ChangeStep::Removing));
    for sentence in [
        "waiting for replica 3 to step down",
        "recording the change in Group 0",
        "installing epoch 4: replicas 1, 2 pending",
        "installing epoch 4: replica 1 done, replica 2 pending",
        "deleting group 1 of replica 3 on its node",
    ] {
        assert!(
            said(ChangeStep::Removing, sentence),
            "{sentence}: {:?}",
            seen.lock().unwrap()
        );
    }
}

/// Group 1 gets a member on node 7, and then an addition on node 9 whose
/// coordinator stops after the first member has installed the next epoch:
/// the change is left recorded as `Installing`. Returns the two nodes and
/// the id Group 0 gave the replica on node 9.
async fn addition_stopped_during_its_installs(ctx: &OpContext) -> ([TestNode; 2], u64) {
    let nodes = [TestNode::start(ctx, 7).await, TestNode::start(ctx, 9).await];
    kv_logical::add_replica(ctx, 0, 1, 7).await.unwrap();
    let plan = kv_logical::plan_add_replica(ctx, 0, 1, 9).await.unwrap();

    // The coordinator stops where it is about to install on the second
    // member: the run is unwound from its progress report.
    let stop = |_: kv_logical::ChangeStep, waiting: &str| {
        assert_ne!(
            waiting, "installing epoch 3: replica 1 done, replicas 2, 3 pending",
            "the coordinator stops here"
        );
    };
    let stopped = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(
        kv_logical::run_add_replica(ctx, &plan, &stop),
    ))
    .await;
    assert!(stopped.is_err(), "the run went past the install it stops at");
    let left = record(ctx).await;
    assert!(matches!(
        left.installation,
        GroupMembershipState::Installing { .. }
    ));
    assert_eq!(left.epoch, 3);
    (nodes, plan.replica_id)
}

/// A coordinator that stops after the first member has installed the next
/// epoch leaves the change recorded as `Installing`. Adding a replica to
/// the same node again takes the change up under the replica's id and
/// completes it: no member is left in another epoch than the record's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_addition_that_stopped_during_its_installs_is_completed_by_adding_again() {
    let fixture = single_member_group().await;
    let ctx = &fixture.authority.ctx;
    let (_nodes, given) = addition_stopped_during_its_installs(ctx).await;
    let member = &fixture.stores[0];
    assert_eq!(member.get_group(1).unwrap().membership_epoch(), 3);

    let added = kv_logical::add_replica(ctx, 0, 1, 9).await.unwrap();
    assert_eq!(added, given);
    let done = record(ctx).await;
    assert_eq!(done.installation, GroupMembershipState::Ready);
    assert_eq!(done.epoch, 3);
    assert_eq!(replica_ids(&done), [1, 2, given]);
    assert_eq!(member.get_group(1).unwrap().membership_epoch(), 3);
    assert!(
        remotes(member).iter().all(|(_, voting)| *voting),
        "{:?}",
        remotes(member)
    );
}

/// What a store's replica of group 1 reports: the slot its Tree is durable
/// to, the membership epoch it is in and whether it votes.
fn reported(store: &PxKvStore) -> (u64, u64, bool) {
    let status = store.get_group(1).expect("group 1").status();
    (
        status.durable_slot,
        status.membership_epoch,
        status.local_replica.voting,
    )
}

/// A change begins only when every member of the next configuration holds,
/// durably, the slots up to the boundary the change before fixed. Nothing
/// persists them unasked here: the coordinator has the members persist.
/// When it says that it installs the next epoch on the first member, the
/// members that stay and the replica that joins report a durable slot at
/// or above the boundary, and the replica that joins is a non-voting
/// member of the epoch the others are in.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_installs_the_next_epoch_only_over_a_durable_boundary() {
    let fixture = single_member_group().await;
    let ctx = &fixture.authority.ctx;
    ctx.kv().put(0, 1, b"key", b"value", None).await.unwrap();
    let nodes = [TestNode::start(ctx, 7).await, TestNode::start(ctx, 9).await];
    kv_logical::add_replica(ctx, 0, 1, 7).await.unwrap();
    let fixed = record(ctx)
        .await
        .boundary_slot
        .expect("the first change fixes a boundary");
    let member = &fixture.stores[0];
    assert!(
        reported(member).0 < fixed,
        "the member holds the boundary {fixed} durably before it is asked to: {:?}",
        reported(member)
    );

    let plan = kv_logical::plan_add_replica(ctx, 0, 1, 9).await.unwrap();
    let stores = [member, &nodes[0].store, &nodes[1].store];
    let at_install = std::sync::Mutex::new(None);
    let watch = |_: kv_logical::ChangeStep, waiting: &str| {
        let mut at_install = at_install.lock().unwrap();
        if at_install.is_none() && waiting.starts_with("installing epoch 3") {
            *at_install = Some(stores.map(|store| reported(store)));
        }
    };
    kv_logical::run_add_replica(ctx, &plan, &watch).await.unwrap();
    let [first, second, joining] = at_install
        .into_inner()
        .unwrap()
        .expect("the coordinator reports its installs");
    for (durable, epoch, voting) in [first, second] {
        assert!(durable >= fixed, "a member holds {durable} of {fixed} durably");
        assert_eq!((epoch, voting), (2, true));
    }
    let (durable, epoch, voting) = joining;
    assert!(
        durable >= fixed,
        "the joining replica holds {durable} of {fixed} durably"
    );
    assert_eq!((epoch, voting), (2, false));
}

/// Group 1 with members on nodes 2, 7 and 9, the last under the returned
/// id: the member a removal takes out.
async fn three_members(ctx: &OpContext, last: TestNode) -> ([TestNode; 2], u64) {
    let nodes = [TestNode::start(ctx, 7).await, last];
    kv_logical::add_replica(ctx, 0, 1, 7).await.unwrap();
    let removed = kv_logical::add_replica(ctx, 0, 1, 9).await.unwrap();
    let before = record(ctx).await;
    assert_eq!(before.installation, GroupMembershipState::Ready);
    assert_eq!((before.epoch, replica_ids(&before)), (3, vec![1, 2, removed]));
    (nodes, removed)
}

/// The removal of `removed` is complete: the record is `Ready` in epoch 4
/// without it, the two members that stay are in that epoch and hold no
/// remote for it, its node holds no group and Group 0 no replica record.
async fn assert_removed(ctx: &OpContext, staying: [&PxKvStore; 2], target: &PxKvStore, removed: u64) {
    let done = record(ctx).await;
    assert_eq!(done.installation, GroupMembershipState::Ready);
    assert_eq!((done.epoch, replica_ids(&done)), (4, vec![1, 2]));
    for store in staying {
        assert_eq!(store.get_group(1).unwrap().membership_epoch(), 4);
        assert!(
            remotes(store)
                .iter()
                .all(|(id, voting)| *id != removed && *voting),
            "{:?}",
            remotes(store)
        );
    }
    assert!(
        target.get_group(1).is_none(),
        "the removed replica's group is left"
    );
    assert!(!replica_recorded(ctx, removed).await);
}

/// Whether Group 0 holds the record of replica `id` of group 1.
async fn replica_recorded(ctx: &OpContext, id: u64) -> bool {
    let recorded = ctx.sysmd().list_replicas_in_store(0).await.unwrap();
    recorded
        .iter()
        .any(|replica| replica.group_id == 1 && replica.replica_id == id)
}

/// A coordinator that stops after the first member that stays has
/// installed the epoch without the removed replica leaves the change
/// recorded as `Installing`, with the members in two epochs. Removing the
/// same replica again takes the change up and completes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removal_that_stopped_during_its_installs_is_completed_by_removing_again() {
    let fixture = single_member_group().await;
    let ctx = &fixture.authority.ctx;
    let (nodes, removed) = three_members(ctx, TestNode::start(ctx, 9).await).await;

    // The coordinator stops where it is about to install on the second
    // member that stays: the run is unwound from its progress report.
    let stop = |_: kv_logical::ChangeStep, waiting: &str| {
        assert_ne!(
            waiting, "installing epoch 4: replica 1 done, replica 2 pending",
            "the coordinator stops here"
        );
    };
    let stopped = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(
        kv_logical::remove_replica_reporting(ctx, 0, 1, removed, &stop),
    ))
    .await;
    assert!(stopped.is_err(), "the run went past the install it stops at");
    let left = record(ctx).await;
    assert!(matches!(
        left.installation,
        GroupMembershipState::Installing { .. }
    ));
    assert_eq!((left.epoch, replica_ids(&left)), (4, vec![1, 2]));
    let member = &fixture.stores[0];
    assert_eq!(member.get_group(1).unwrap().membership_epoch(), 4);
    assert_eq!(nodes[0].store.get_group(1).unwrap().membership_epoch(), 3);
    assert_eq!(nodes[1].store.get_group(1).unwrap().membership_epoch(), 3);

    kv_logical::remove_replica(ctx, 0, 1, removed).await.unwrap();
    assert_removed(ctx, [member, &nodes[0].store], &nodes[1].store, removed).await;
}

/// A coordinator that stops after the removed replica's node has deleted
/// its group, before anything of the change's end is written to Group 0,
/// leaves the change recorded as `Installing` and the record of a replica
/// that no longer exists. Removing the same replica again completes the
/// change: a replica that is gone is not asked to step down.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removal_that_stopped_after_the_group_was_deleted_is_completed_by_removing_again() {
    let fixture = single_member_group().await;
    let ctx = &fixture.authority.ctx;
    // Told when node 9 has answered the request that deletes its group.
    let deleted = Arc::new(tokio::sync::Notify::new());
    let watched = TestNode::start_layered(ctx, 9, |router| {
        router.layer(axum::middleware::from_fn_with_state(
            Arc::clone(&deleted),
            |State(deleted): State<Arc<tokio::sync::Notify>>,
             request: axum::extract::Request,
             next: axum::middleware::Next| async move {
                let removal = request.method() == axum::http::Method::DELETE
                    && request.uri().path() == "/stores/0/groups/1";
                let response = next.run(request).await;
                if removal {
                    deleted.notify_one();
                }
                response
            },
        ))
    })
    .await;
    let (nodes, removed) = three_members(ctx, watched).await;

    // The coordinator stops when the group is deleted: its run is dropped
    // before it sees the answer.
    let stopped = tokio::select! {
        biased;
        () = deleted.notified() => None,
        result = kv_logical::remove_replica(ctx, 0, 1, removed) => Some(result),
    };
    assert!(
        stopped.is_none(),
        "the removal ended before it stopped: {stopped:?}"
    );
    let left = record(ctx).await;
    assert!(matches!(
        left.installation,
        GroupMembershipState::Installing { .. }
    ));
    let member = &fixture.stores[0];
    assert_eq!(member.get_group(1).unwrap().membership_epoch(), 4);
    assert_eq!(nodes[0].store.get_group(1).unwrap().membership_epoch(), 4);
    assert!(nodes[1].store.get_group(1).is_none());
    assert!(replica_recorded(ctx, removed).await);

    kv_logical::remove_replica(ctx, 0, 1, removed).await.unwrap();
    assert_removed(ctx, [member, &nodes[0].store], &nodes[1].store, removed).await;
}

/// A change that is recorded as begun is completed from its record alone,
/// by whoever finds it: an addition and a removal that stopped during
/// their installs. A record that is ready names no change.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_left_recorded_is_completed_from_its_record() {
    let fixture = single_member_group().await;
    let ctx = &fixture.authority.ctx;
    let quiet = |_: kv_logical::ChangeStep, _: &str| {};
    assert_eq!(kv_logical::recorded_change(ctx, 0, 1).await.unwrap(), None);
    assert_eq!(
        kv_logical::finish_recorded_change(ctx, 0, 1, &quiet)
            .await
            .unwrap(),
        None
    );

    let (nodes, added) = addition_stopped_during_its_installs(ctx).await;
    let left = kv_logical::RecordedChange {
        adds: true,
        replica_id: added,
        node_id: 9,
        epoch: 3,
    };
    assert_eq!(kv_logical::recorded_change(ctx, 0, 1).await.unwrap(), Some(left));
    let finished = kv_logical::finish_recorded_change(ctx, 0, 1, &quiet).await;
    assert_eq!(finished.unwrap(), Some(left));
    let grown = record(ctx).await;
    assert_eq!(grown.installation, GroupMembershipState::Ready);
    assert_eq!((grown.epoch, replica_ids(&grown)), (3, vec![1, 2, added]));

    let stop = |_: kv_logical::ChangeStep, waiting: &str| {
        assert_ne!(
            waiting, "installing epoch 4: replica 1 done, replica 2 pending",
            "the coordinator stops here"
        );
    };
    let stopped = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(
        kv_logical::remove_replica_reporting(ctx, 0, 1, added, &stop),
    ))
    .await;
    assert!(stopped.is_err(), "the run went past the install it stops at");
    let left = kv_logical::RecordedChange {
        adds: false,
        epoch: 4,
        ..left
    };
    assert_eq!(kv_logical::recorded_change(ctx, 0, 1).await.unwrap(), Some(left));
    let finished = kv_logical::finish_recorded_change(ctx, 0, 1, &quiet).await;
    assert_eq!(finished.unwrap(), Some(left));
    assert_removed(ctx, [&fixture.stores[0], &nodes[0].store], &nodes[1].store, added).await;
}

/// Two coordinators that find one change recorded as begun both complete
/// it: the installs can be repeated, and the one that finds the records
/// written by the other lost nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_coordinators_complete_one_recorded_change() {
    let fixture = single_member_group().await;
    let ctx = &fixture.authority.ctx;
    let (_nodes, added) = addition_stopped_during_its_installs(ctx).await;
    let quiet = |_: kv_logical::ChangeStep, _: &str| {};

    let (first, second) = tokio::join!(
        kv_logical::finish_recorded_change(ctx, 0, 1, &quiet),
        kv_logical::finish_recorded_change(ctx, 0, 1, &quiet),
    );
    for finished in [first, second] {
        let change = finished.unwrap().expect("the change was recorded as begun");
        assert_eq!((change.adds, change.replica_id, change.epoch), (true, added, 3));
    }
    let done = record(ctx).await;
    assert_eq!(done.installation, GroupMembershipState::Ready);
    assert_eq!((done.epoch, replica_ids(&done)), (3, vec![1, 2, added]));
    let member = &fixture.stores[0];
    assert_eq!(member.get_group(1).unwrap().membership_epoch(), 3);
    assert!(
        remotes(member).iter().all(|(_, voting)| *voting),
        "{:?}",
        remotes(member)
    );
}

/// An install of a recorded change whose node does not answer does not end
/// the change: it is repeated, the coordinator says which member it waits
/// for, and the change completes when the node answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_install_that_gets_no_answer_is_repeated_until_the_node_answers() {
    use axum::response::IntoResponse;

    let fixture = single_member_group().await;
    let ctx = &fixture.authority.ctx;
    // Node 7 is unavailable for the first two installs it is sent.
    let asked = Arc::new(AtomicUsize::new(0));
    let node = TestNode::start_layered(ctx, 7, |router| {
        router.layer(axum::middleware::from_fn_with_state(
            Arc::clone(&asked),
            |State(asked): State<Arc<AtomicUsize>>,
             request: axum::extract::Request,
             next: axum::middleware::Next| async move {
                let install = request.headers().contains_key("x-crowdb-membership-epoch");
                if install && asked.fetch_add(1, Ordering::SeqCst) < 2 {
                    return StatusCode::SERVICE_UNAVAILABLE.into_response();
                }
                next.run(request).await
            },
        ))
    })
    .await;

    let said = std::sync::Mutex::new(Vec::new());
    let listen = |_: kv_logical::ChangeStep, waiting: &str| said.lock().unwrap().push(waiting.to_owned());
    let plan = kv_logical::plan_add_replica(ctx, 0, 1, 7).await.unwrap();
    let added = kv_logical::run_add_replica(ctx, &plan, &listen).await.unwrap();

    assert_eq!(asked.load(Ordering::SeqCst), 3);
    let said = said.into_inner().unwrap();
    for attempt in 1..=2 {
        let waiting = format!("waiting for replica {added} to install epoch 2: no answer, attempt {attempt}");
        assert!(said.contains(&waiting), "{said:?}");
    }
    let done = record(ctx).await;
    assert_eq!(done.installation, GroupMembershipState::Ready);
    assert_eq!((done.epoch, replica_ids(&done)), (2, vec![1, added]));
    assert!(node.store.get_group(1).unwrap().local_replica().voting);
}

/// Groups do not hold each other. While group 1 is recorded as
/// `Installing`, with the replica it adds on node 9, group 2 gets a replica
/// on node 9: the node is taken for group 1 only. Group 1's change is left
/// as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_that_stopped_in_one_group_does_not_hold_another_group() {
    let fixture = single_member_group().await;
    let ctx = &fixture.authority.ctx;
    kv_logical::add_group(ctx, 0, 2, 1, &[2]).await.unwrap();
    let (nodes, _) = addition_stopped_during_its_installs(ctx).await;
    let left = record(ctx).await;

    let added = kv_logical::add_replica(ctx, 0, 2, 9).await.unwrap();
    let other = ctx.membership().read(0, 2).await.unwrap().unwrap();
    assert_eq!(other.record().installation, GroupMembershipState::Ready);
    assert_eq!(replica_ids(other.record()), [1, added]);
    assert!(nodes[1].store.get_group(2).unwrap().local_replica().voting);
    assert_eq!(record(ctx).await, left, "the change of group 1 is as it was left");
}

/// The management router of a node that answers no install of a membership
/// epoch while `away` is set, as a node whose kv-server is down answers
/// none. Everything else it is asked, it answers.
fn no_install_answered_while(away: &Arc<AtomicBool>) -> impl Fn(Router) -> Router {
    use axum::response::IntoResponse;

    let away = Arc::clone(away);
    move |router| {
        router.layer(axum::middleware::from_fn_with_state(
            Arc::clone(&away),
            |State(away): State<Arc<AtomicBool>>,
             request: axum::extract::Request,
             next: axum::middleware::Next| async move {
                let install = request.headers().contains_key("x-crowdb-membership-epoch");
                if install && away.load(Ordering::SeqCst) {
                    return StatusCode::SERVICE_UNAVAILABLE.into_response();
                }
                next.run(request).await
            },
        ))
    }
}

/// The membership epoch the store's replica of group 1 is in, `None` when
/// the store holds no group 1.
fn epoch_of(store: &PxKvStore) -> Option<u64> {
    Some(store.get_group(1)?.status().membership_epoch)
}

/// Wait until one of `stores` leads group 1 in membership epoch `epoch`
/// and has written a key through it: the group is available in that epoch.
async fn written_in(stores: &[&PxKvStore], epoch: u64) {
    let written = async {
        loop {
            let leading = stores.iter().find_map(|store| {
                let group = store.get_group(1)?;
                let status = group.status();
                let leads = status.membership_epoch == epoch
                    && status.leader_id != 0
                    && status.leader_id == status.local_replica_id;
                leads.then_some(group)
            });
            if let Some(group) = leading {
                let put = KvGroupMutation::Put {
                    key: "written-while-a-member-is-away".into(),
                    value: "value".into(),
                };
                if KvGroupOperations::new(group, 1 << 20)
                    .write(&[put], None)
                    .await
                    .is_ok()
                {
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    let epochs: Vec<_> = stores.iter().map(|store| epoch_of(store)).collect();
    tokio::time::timeout(Duration::from_secs(20), written)
        .await
        .unwrap_or_else(|_| {
            let now: Vec<_> = stores.iter().map(|store| epoch_of(store)).collect();
            panic!("no member that answers led group 1 in epoch {epoch} and wrote: their epochs were {epochs:?} and are {now:?}")
        });
}

/// A member whose node does not answer its install does not hold the
/// others. Group 1 has replicas 1 and 2 and gets a third while the node of
/// replica 2 answers no install: replica 1 and the joining replica install
/// the next epoch all the same, one of the two leads the group in it and a
/// write goes through, with the change still recorded as `Installing`. The
/// change completes when the node of replica 2 answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_addition_installs_on_the_members_that_answer_while_one_does_not() {
    let fixture = single_member_group().await;
    let ctx = &fixture.authority.ctx;
    let away = Arc::new(AtomicBool::new(false));
    let second = TestNode::start_layered(ctx, 7, no_install_answered_while(&away)).await;
    kv_logical::add_replica(ctx, 0, 1, 7).await.unwrap();
    let joining = TestNode::start(ctx, 9).await;
    let plan = kv_logical::plan_add_replica(ctx, 0, 1, 9).await.unwrap();
    away.store(true, Ordering::SeqCst);

    let quiet = |_: kv_logical::ChangeStep, _: &str| {};
    let change = kv_logical::run_add_replica(ctx, &plan, &quiet);
    tokio::pin!(change);
    let first = &fixture.stores[0];
    let answering: [&PxKvStore; 2] = [first, &joining.store];
    tokio::select! {
        ended = &mut change => panic!("the change ended while replica 2 did not answer: {ended:?}"),
        () = written_in(&answering, 3) => {}
    }
    assert_eq!(epoch_of(&second.store), Some(2));
    assert!(joining.store.get_group(1).unwrap().local_replica().voting);
    assert!(matches!(
        record(ctx).await.installation,
        GroupMembershipState::Installing { .. }
    ));

    away.store(false, Ordering::SeqCst);
    let added = tokio::time::timeout(Duration::from_secs(30), change)
        .await
        .expect("the change completes when replica 2 answers")
        .unwrap();
    let done = record(ctx).await;
    assert_eq!(done.installation, GroupMembershipState::Ready);
    assert_eq!((done.epoch, replica_ids(&done)), (3, vec![1, 2, added]));
    assert_eq!(epoch_of(&second.store), Some(3));
}

/// The same for a removal. Group 1 has four members and loses the fourth
/// while the node of replica 2 answers no install: replicas 1 and 3
/// install the epoch without the fourth, one of the two leads the group in
/// it and a write goes through. The removed replica's group is deleted
/// only after every member that stays has installed, so it is still
/// there. The change completes when the node of replica 2 answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removal_installs_on_the_members_that_answer_while_one_does_not() {
    let fixture = single_member_group().await;
    let ctx = &fixture.authority.ctx;
    let away = Arc::new(AtomicBool::new(false));
    let second = TestNode::start_layered(ctx, 7, no_install_answered_while(&away)).await;
    kv_logical::add_replica(ctx, 0, 1, 7).await.unwrap();
    let third = TestNode::start(ctx, 9).await;
    kv_logical::add_replica(ctx, 0, 1, 9).await.unwrap();
    let last = TestNode::start(ctx, 11).await;
    let removed = kv_logical::add_replica(ctx, 0, 1, 11).await.unwrap();
    let before = record(ctx).await;
    assert_eq!((before.epoch, replica_ids(&before)), (4, vec![1, 2, 3, removed]));
    away.store(true, Ordering::SeqCst);

    let quiet = |_: kv_logical::ChangeStep, _: &str| {};
    let change = kv_logical::remove_replica_reporting(ctx, 0, 1, removed, &quiet);
    tokio::pin!(change);
    let first = &fixture.stores[0];
    let answering: [&PxKvStore; 2] = [first, &third.store];
    tokio::select! {
        ended = &mut change => panic!("the change ended while replica 2 did not answer: {ended:?}"),
        () = written_in(&answering, 5) => {}
    }
    assert_eq!(epoch_of(&second.store), Some(4));
    assert_eq!(epoch_of(&last.store), Some(4), "the removed replica's group");
    assert!(matches!(
        record(ctx).await.installation,
        GroupMembershipState::Installing { .. }
    ));

    away.store(false, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(30), change)
        .await
        .expect("the change completes when replica 2 answers")
        .unwrap();
    let done = record(ctx).await;
    assert_eq!(done.installation, GroupMembershipState::Ready);
    assert_eq!((done.epoch, replica_ids(&done)), (5, vec![1, 2, 3]));
    assert_eq!(epoch_of(&second.store), Some(5));
    assert_eq!(epoch_of(&last.store), None, "the removed replica's group is left");
    assert!(!replica_recorded(ctx, removed).await);
}
