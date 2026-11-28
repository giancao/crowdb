// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! A membership operation is a record in Group 0 that the leader of
//! Group 0 carries out. What it does next it decides from Group 0, so an
//! executor that takes an operation over goes on where the last one left.

#[path = "common/default_metadata.rs"]
mod default_metadata;
#[path = "common/default_preparation.rs"]
mod default_preparation;
#[path = "common/membership_nodes.rs"]
mod membership_nodes;

use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::extract::State;
use axum::http::StatusCode;
use axum::Router;
use crowdb_console_shared::ops::OpContext;
use crowdb_paxos_kv_client::membership_ops::executor::{self, LeaderProbe};
use crowdb_protocol::kv_membership::{
    GroupMembershipState, GroupOperation, GroupOperationKind, GroupOperationState,
};
use membership_nodes::{record, replica_ids, single_member_group, single_member_group_layered, TestNode};

const ADD_ON_7: GroupOperationKind = GroupOperationKind::AddReplica { node_id: 7 };
const ADD_ON_9: GroupOperationKind = GroupOperationKind::AddReplica { node_id: 9 };

fn always() -> LeaderProbe {
    Arc::new(|| true)
}

/// A probe that says this process leads Group 0 while `leads` is set.
fn while_set(leads: &Arc<AtomicBool>) -> LeaderProbe {
    let leads = Arc::clone(leads);
    Arc::new(move || leads.load(Ordering::SeqCst))
}

async fn submit(ctx: &OpContext, kind: GroupOperationKind) {
    ctx.membership_ops()
        .operations()
        .submit(0, 1, kind)
        .await
        .unwrap();
}

async fn operation(ctx: &OpContext) -> GroupOperation {
    let operations = ctx.membership_ops().operations();
    operations.read(0, 1).await.unwrap().unwrap().record().clone()
}

/// Carry the operation of group 1 out as the leader of Group 0.
async fn execute(ctx: &OpContext) {
    executor::execute(&ctx.membership_ops(), &always(), 0, 1).await;
}

/// Wait until `met` holds for the operation of group 1.
async fn until(ctx: &OpContext, what: &str, met: impl Fn(&GroupOperation) -> bool) -> GroupOperation {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let now = operation(ctx).await;
            if met(&now) {
                return now;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}"))
}

/// The replica id and whether it votes, of the store's replica of group 1.
fn replica_on(node: &TestNode) -> Option<(u64, bool)> {
    let group = node.store.get_group(1)?;
    let replica = group.local_replica();
    Some((replica.id, replica.voting))
}

/// The management router of a node that answers the installs of a
/// membership epoch with `status` while it is not zero.
fn installs_answered_with(status: &Arc<AtomicU16>) -> impl Fn(Router) -> Router {
    use axum::response::IntoResponse;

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

/// The task that carries the operations out finds a submitted operation,
/// carries it out and records how it ended; the group then takes the next.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_leader_of_group_zero_carries_out_what_is_submitted() {
    let fixture = single_member_group().await;
    let ctx = &fixture.authority.ctx;
    let node = TestNode::start(ctx, 7).await;
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let task = tokio::spawn(executor::run(
        ctx.membership_ops(),
        always(),
        Duration::from_millis(50),
        None,
        stopped,
    ));

    submit(ctx, ADD_ON_7).await;
    let added = until(ctx, "the addition ends", |now| !now.state.in_progress()).await;
    assert_eq!(added.state, GroupOperationState::Succeeded, "{added:?}");
    assert_eq!((added.replica_id, added.node_id), (Some(2), Some(7)));
    assert!(added.finished_unix_ms.is_some());
    let members = record(ctx).await;
    assert_eq!(members.installation, GroupMembershipState::Ready);
    assert_eq!((members.epoch, replica_ids(&members)), (2, vec![1, 2]));
    assert_eq!(replica_on(&node), Some((2, true)));

    submit(
        ctx,
        GroupOperationKind::RemoveReplica {
            replica_id: 2,
            unreachable: false,
        },
    )
    .await;
    let removed = until(ctx, "the removal ends", |now| {
        now.id == 2 && !now.state.in_progress()
    })
    .await;
    assert_eq!(removed.state, GroupOperationState::Succeeded, "{removed:?}");
    let members = record(ctx).await;
    assert_eq!((members.epoch, replica_ids(&members)), (3, vec![1]));
    assert_eq!(replica_on(&node), None);

    stop.send(true).unwrap();
    task.await.unwrap();
}

/// An operation that cannot begin fails and leaves nothing: the node has
/// no kv-server.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_operation_that_cannot_begin_fails_and_leaves_no_record_of_a_change() {
    let fixture = single_member_group().await;
    let ctx = &fixture.authority.ctx;
    submit(ctx, ADD_ON_7).await;
    execute(ctx).await;
    let failed = operation(ctx).await;
    assert_eq!(failed.state, GroupOperationState::Failed, "{failed:?}");
    assert!(failed.error.is_some_and(|error| error.contains('7')));
    let members = record(ctx).await;
    assert_eq!(members.installation, GroupMembershipState::Ready);
    assert_eq!((members.epoch, replica_ids(&members)), (1, vec![1]));
}

/// Of two executors that go at one operation, one ends it, and the group
/// changes once. The second either loses the record to the first, or reads
/// it after the first took it and takes it over: it then discards the
/// replica the first began with and adds its own, so the member is the
/// replica the operation names, whichever executor created it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn of_two_executors_one_holds_the_operation() {
    let fixture = single_member_group().await;
    let ctx = &fixture.authority.ctx;
    let node = TestNode::start(ctx, 7).await;
    submit(ctx, ADD_ON_7).await;
    tokio::join!(execute(ctx), execute(ctx));
    let ended = operation(ctx).await;
    assert_eq!(ended.state, GroupOperationState::Succeeded, "{ended:?}");
    let added = ended.replica_id.expect("the operation names its replica");
    let members = record(ctx).await;
    assert_eq!((members.epoch, replica_ids(&members)), (2, vec![1, added]));
    assert_eq!(replica_on(&node), Some((added, true)));
}

/// The answer is to be held back; it is held back; it is let go.
const ARMED: u8 = 1;
const HELD: u8 = 2;
const RELEASED: u8 = 0;

/// The management router of a node that holds back one answer while `hold`
/// is armed: its first `/topology` answer that shows group 1. The replica
/// is created on the node then, and the executor that asked waits for it
/// to catch up; it gets no answer until `hold` is released.
fn first_sight_of_the_replica_held(hold: &Arc<AtomicU8>) -> impl Fn(Router) -> Router {
    let hold = Arc::clone(hold);
    move |router| {
        router.layer(axum::middleware::from_fn_with_state(
            Arc::clone(&hold),
            |State(hold): State<Arc<AtomicU8>>,
             request: axum::extract::Request,
             next: axum::middleware::Next| async move {
                let topology = request.uri().path() == "/topology";
                let response = next.run(request).await;
                if !topology || hold.load(Ordering::SeqCst) != ARMED {
                    return response;
                }
                let (parts, body) = response.into_parts();
                let bytes = axum::body::to_bytes(body, usize::MAX).await.unwrap();
                let shows = serde_json::from_slice::<serde_json::Value>(&bytes)
                    .ok()
                    .and_then(|answer| answer["stores"].as_array().cloned())
                    .into_iter()
                    .flatten()
                    .filter_map(|store| store["groups"].as_array().cloned())
                    .flatten()
                    .any(|group| group["group_id"] == 1);
                let caught = shows
                    && hold
                        .compare_exchange(ARMED, HELD, Ordering::SeqCst, Ordering::SeqCst)
                        .is_ok();
                while caught && hold.load(Ordering::SeqCst) == HELD {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                axum::response::Response::from_parts(parts, axum::body::Body::from(bytes))
            },
        ))
    }
}

/// An addition on node 9 whose executor is held where it waits for the
/// replica it created to catch up: the change is not recorded yet.
struct AdditionUnderWay {
    nodes: [TestNode; 2],
    executor: tokio::task::JoinHandle<()>,
    /// The executor leads Group 0 while this is set.
    leads: Arc<AtomicBool>,
    hold: Arc<AtomicU8>,
}

/// Group 1 with members on nodes 2 and 7, an addition on node 9 submitted,
/// and its executor held at the catch-up of the replica it created.
async fn addition_under_way(ctx: &OpContext) -> AdditionUnderWay {
    let hold = Arc::new(AtomicU8::new(RELEASED));
    let nodes = [
        TestNode::start(ctx, 7).await,
        TestNode::start_layered(ctx, 9, first_sight_of_the_replica_held(&hold)).await,
    ];
    submit(ctx, ADD_ON_7).await;
    execute(ctx).await;
    assert_eq!(operation(ctx).await.state, GroupOperationState::Succeeded);

    hold.store(ARMED, Ordering::SeqCst);
    submit(ctx, ADD_ON_9).await;
    let leads = Arc::new(AtomicBool::new(true));
    let (context, probe) = (ctx.membership_ops(), while_set(&leads));
    let executor = tokio::spawn(async move { executor::execute(&context, &probe, 0, 1).await });
    tokio::time::timeout(Duration::from_secs(20), async {
        while hold.load(Ordering::SeqCst) != HELD {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the executor creates the replica on node 9 and asks for its state");
    assert_eq!(replica_on(&nodes[1]), Some((3, false)));
    AdditionUnderWay {
        nodes,
        executor,
        leads,
        hold,
    }
}

/// An executor that loses the lead of Group 0 before the change is recorded
/// leaves a non-voting replica and a running operation. The next leader
/// deletes that replica and adds one under a new id.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_operation_left_before_its_change_was_recorded_is_begun_again() {
    let fixture = single_member_group().await;
    let ctx = &fixture.authority.ctx;
    let AdditionUnderWay {
        nodes,
        executor,
        leads,
        hold,
    } = addition_under_way(ctx).await;
    leads.store(false, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(5), executor)
        .await
        .expect("an executor that no longer leads stops")
        .unwrap();
    hold.store(RELEASED, Ordering::SeqCst);
    let left = operation(ctx).await;
    assert_eq!(left.state, GroupOperationState::Running, "{left:?}");
    assert_eq!(left.replica_id, Some(3));
    let members = record(ctx).await;
    assert_eq!(members.installation, GroupMembershipState::Ready);
    assert_eq!((members.epoch, replica_ids(&members)), (2, vec![1, 2]));
    assert_eq!(replica_on(&nodes[1]), Some((3, false)));

    execute(ctx).await;
    let ended = operation(ctx).await;
    assert_eq!(ended.state, GroupOperationState::Succeeded, "{ended:?}");
    assert_eq!(ended.replica_id, Some(4));
    assert_ne!(ended.executor, left.executor);
    let members = record(ctx).await;
    assert_eq!(members.installation, GroupMembershipState::Ready);
    assert_eq!((members.epoch, replica_ids(&members)), (3, vec![1, 2, 4]));
    assert_eq!(replica_on(&nodes[1]), Some((4, true)));
}

/// An operation is cancelled while its change is not recorded: what it
/// created is deleted and the group is as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_operation_is_rolled_back() {
    let fixture = single_member_group().await;
    let ctx = &fixture.authority.ctx;
    let AdditionUnderWay {
        nodes,
        executor,
        hold,
        ..
    } = addition_under_way(ctx).await;
    let asked = ctx.membership_ops().operations().cancel(0, 1).await.unwrap();
    assert!(asked.record().cancel_requested);
    tokio::time::timeout(Duration::from_secs(10), executor)
        .await
        .expect("the executor sees the request")
        .unwrap();
    hold.store(RELEASED, Ordering::SeqCst);
    let ended = operation(ctx).await;
    assert_eq!(ended.state, GroupOperationState::Cancelled, "{ended:?}");
    let members = record(ctx).await;
    assert_eq!(members.installation, GroupMembershipState::Ready);
    assert_eq!((members.epoch, replica_ids(&members)), (2, vec![1, 2]));
    assert_eq!(replica_on(&nodes[1]), None);
    // The group takes the next operation.
    submit(ctx, ADD_ON_9).await;
}

/// A node that refuses the install stops the operation: its change is
/// recorded, so it is neither rolled back nor repeated until the operator
/// has it tried again. The executor that takes it then completes the
/// recorded change with the replica that was created.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_operation_whose_install_is_refused_stops_until_it_is_tried_again() {
    let refuse = Arc::new(AtomicU16::new(0));
    let fixture = single_member_group_layered(installs_answered_with(&refuse)).await;
    let ctx = &fixture.authority.ctx;
    let node = TestNode::start(ctx, 7).await;
    refuse.store(StatusCode::CONFLICT.as_u16(), Ordering::SeqCst);
    submit(ctx, ADD_ON_7).await;
    execute(ctx).await;
    let stopped = operation(ctx).await;
    assert_eq!(stopped.state, GroupOperationState::Stopped, "{stopped:?}");
    assert!(
        stopped.error.as_ref().is_some_and(|error| error.contains("409")),
        "{stopped:?}"
    );
    let members = record(ctx).await;
    assert!(matches!(
        members.installation,
        GroupMembershipState::Installing { .. }
    ));
    assert_eq!(replica_on(&node), Some((2, false)));

    // A stopped operation is left alone.
    execute(ctx).await;
    assert_eq!(operation(ctx).await, stopped);

    refuse.store(0, Ordering::SeqCst);
    ctx.membership_ops().operations().retry(0, 1).await.unwrap();
    execute(ctx).await;
    let ended = operation(ctx).await;
    assert_eq!(ended.state, GroupOperationState::Succeeded, "{ended:?}");
    assert_eq!(ended.replica_id, Some(2));
    let members = record(ctx).await;
    assert_eq!(members.installation, GroupMembershipState::Ready);
    assert_eq!((members.epoch, replica_ids(&members)), (2, vec![1, 2]));
    assert_eq!(replica_on(&node), Some((2, true)));
}

/// An executor that loses the lead after the change was recorded leaves it
/// recorded. The next leader completes it: no replica is created again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_operation_left_after_its_change_was_recorded_is_completed() {
    let unanswered = Arc::new(AtomicU16::new(0));
    let fixture = single_member_group_layered(installs_answered_with(&unanswered)).await;
    let ctx = &fixture.authority.ctx;
    let node = TestNode::start(ctx, 7).await;
    unanswered.store(StatusCode::SERVICE_UNAVAILABLE.as_u16(), Ordering::SeqCst);
    submit(ctx, ADD_ON_7).await;
    let leads = Arc::new(AtomicBool::new(true));
    let (context, probe) = (ctx.membership_ops(), while_set(&leads));
    let task = tokio::spawn(async move { executor::execute(&context, &probe, 0, 1).await });
    let waiting = until(ctx, "the executor reports the member it waits for", |now| {
        now.waiting.contains("no answer")
    })
    .await;
    assert_eq!(waiting.state, GroupOperationState::Running);
    assert!(waiting.waiting.contains("replica 1"), "{waiting:?}");

    leads.store(false, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("an executor that no longer leads stops")
        .unwrap();
    assert!(matches!(
        record(ctx).await.installation,
        GroupMembershipState::Installing { .. }
    ));

    unanswered.store(0, Ordering::SeqCst);
    execute(ctx).await;
    let ended = operation(ctx).await;
    assert_eq!(ended.state, GroupOperationState::Succeeded, "{ended:?}");
    assert_eq!(ended.replica_id, Some(2));
    let members = record(ctx).await;
    assert_eq!(members.installation, GroupMembershipState::Ready);
    assert_eq!((members.epoch, replica_ids(&members)), (2, vec![1, 2]));
    assert_eq!(replica_on(&node), Some((2, true)));
}

/// A request to cancel that the record takes just before the change is
/// recorded comes too late: the executor finds the change recorded, drops
/// the request and completes the change. Nothing is rolled back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancel_that_meets_a_recorded_change_does_not_roll_it_back() {
    let unanswered = Arc::new(AtomicU16::new(0));
    let fixture = single_member_group_layered(installs_answered_with(&unanswered)).await;
    let ctx = &fixture.authority.ctx;
    let node = TestNode::start(ctx, 7).await;
    unanswered.store(StatusCode::SERVICE_UNAVAILABLE.as_u16(), Ordering::SeqCst);
    submit(ctx, ADD_ON_7).await;
    let context = ctx.membership_ops();
    let task = tokio::spawn(async move { executor::execute(&context, &always(), 0, 1).await });
    until(ctx, "the executor reports the member it waits for", |now| {
        now.waiting.contains("no answer")
    })
    .await;
    assert!(matches!(
        record(ctx).await.installation,
        GroupMembershipState::Installing { .. }
    ));

    // The request as a console wrote it on a record it read before the
    // change was recorded: the client refuses one made now.
    let operations = ctx.membership_ops().operations();
    assert!(operations.cancel(0, 1).await.is_err());
    loop {
        let current = operations.read(0, 1).await.unwrap().unwrap();
        let mut asked = current.record().clone();
        asked.cancel_requested = true;
        if operations.update(&current, asked).await.is_ok() {
            break;
        }
    }
    until(ctx, "the executor drops the request", |now| !now.cancel_requested).await;
    // The member that answers has installed the epoch: the replica votes.
    assert_eq!(replica_on(&node), Some((2, true)));
    assert!(matches!(
        record(ctx).await.installation,
        GroupMembershipState::Installing { .. }
    ));

    unanswered.store(0, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(30), task)
        .await
        .expect("the change is completed")
        .unwrap();
    let ended = operation(ctx).await;
    assert_eq!(ended.state, GroupOperationState::Succeeded, "{ended:?}");
    let members = record(ctx).await;
    assert_eq!(members.installation, GroupMembershipState::Ready);
    assert_eq!((members.epoch, replica_ids(&members)), (2, vec![1, 2]));
    assert_eq!(replica_on(&node), Some((2, true)));
}

/// A console checks an operation before it records it. What cannot be done
/// is refused at once and leaves no record; what is recorded has taken
/// nothing from Group 0 yet; a group with an operation in progress takes
/// no other, and Group 0 takes none for itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_console_submits_only_what_passes_its_checks() {
    use crowdb_console_shared::error::Error;
    use crowdb_paxos_kv_client::membership_ops::submission;
    use crowdb_paxos_kv_client::Error::OperationConflict;

    let fixture = single_member_group().await;
    let ctx = &fixture.authority.ctx;
    let _node = TestNode::start(ctx, 7).await;
    let context = ctx.membership_ops();

    // Node 2 holds the group's member.
    let refused = submission::submit(&context, 0, 1, GroupOperationKind::AddReplica { node_id: 2 }).await;
    assert!(matches!(refused, Err(Error::Conflict { .. })), "{refused:?}");
    // No member holds a replica 9 and no node runs one.
    let refused = submission::submit(
        &context,
        0,
        1,
        GroupOperationKind::RemoveReplica {
            replica_id: 9,
            unreachable: false,
        },
    )
    .await;
    assert!(matches!(refused, Err(Error::NotFound { .. })), "{refused:?}");
    // Replica 1 runs: its node does not report it damaged.
    let refused = submission::submit(
        &context,
        0,
        1,
        GroupOperationKind::ReplaceReplica { replica_id: 1 },
    )
    .await;
    assert!(matches!(refused, Err(Error::Validation { .. })), "{refused:?}");
    let refused = submission::submit(&context, 0, 9, ADD_ON_7).await;
    assert!(matches!(refused, Err(Error::NotFound { .. })), "{refused:?}");
    let refused = submission::submit(&context, 0, 0, ADD_ON_7).await;
    assert!(
        matches!(refused, Err(Error::KvClient(OperationConflict { .. }))),
        "{refused:?}"
    );
    for group in [0, 1, 9] {
        assert!(context.operations().read(0, group).await.unwrap().is_none());
    }

    let submitted = submission::submit(&context, 0, 1, ADD_ON_7).await.unwrap();
    assert_eq!(
        (
            submitted.id,
            submitted.state,
            submitted.replica_id,
            submitted.node_id
        ),
        (1, GroupOperationState::Submitted, None, Some(7))
    );
    assert_eq!(record(ctx).await.epoch, 1);
    let second = submission::submit(
        &context,
        0,
        1,
        GroupOperationKind::RemoveReplica {
            replica_id: 1,
            unreachable: false,
        },
    )
    .await;
    assert!(
        matches!(second, Err(Error::KvClient(OperationConflict { .. }))),
        "{second:?}"
    );
    assert_eq!(
        submission::in_progress(&context, 0, 1).await.unwrap(),
        Some(submitted)
    );
}

/// A console follows the operation it submitted by reading Group 0: it
/// sees the states the executor writes and gets the record the operation
/// came to rest with. Once the record of a later operation has replaced
/// it, who still follows the first is told so.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_console_follows_its_operation_to_the_end() {
    use crowdb_console_shared::error::Error;
    use crowdb_paxos_kv_client::membership_ops::submission::{self, Followed};

    let fixture = single_member_group().await;
    let ctx = &fixture.authority.ctx;
    let _node = TestNode::start(ctx, 7).await;
    let context = ctx.membership_ops();
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let task = tokio::spawn(executor::run(
        ctx.membership_ops(),
        always(),
        Duration::from_millis(50),
        None,
        stopped,
    ));
    let every = Duration::from_millis(10);

    let submitted = submission::submit(&context, 0, 1, ADD_ON_7).await.unwrap();
    let mut states = Vec::new();
    let added = submission::follow(&context, 0, 1, submitted.id, every, |seen| {
        if let Followed::Record(now) = seen {
            if states.last() != Some(&now.state) {
                states.push(now.state);
            }
        }
    });
    let added = tokio::time::timeout(Duration::from_secs(30), added)
        .await
        .expect("the addition comes to rest")
        .unwrap();
    assert_eq!(added.state, GroupOperationState::Succeeded, "{added:?}");
    assert_eq!(
        states.first(),
        Some(&GroupOperationState::Submitted),
        "{states:?}"
    );
    assert_eq!(states.last(), Some(&GroupOperationState::Succeeded), "{states:?}");
    assert_eq!(
        submission::outcome(&added),
        Ok("added replica 2 to group 1 in store 0".to_owned())
    );

    let removal = submission::submit(
        &context,
        0,
        1,
        GroupOperationKind::RemoveReplica {
            replica_id: 2,
            unreachable: false,
        },
    )
    .await
    .unwrap();
    let gone = submission::follow(&context, 0, 1, submitted.id, every, |_| {}).await;
    assert!(matches!(gone, Err(Error::NotFound { .. })), "{gone:?}");
    let removed = submission::follow(&context, 0, 1, removal.id, every, |_| {});
    let removed = tokio::time::timeout(Duration::from_secs(30), removed)
        .await
        .expect("the removal comes to rest")
        .unwrap();
    assert_eq!(
        submission::outcome(&removed),
        Ok("removed replica 2 from group 1 in store 0".to_owned())
    );

    stop.send(true).unwrap();
    task.await.unwrap();
}

/// What Group 0 holds of a group's membership goes with the group: a
/// group of the same id that is created later starts without the record
/// of an operation it never had.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_operation_record_of_a_group_is_removed_with_the_group() {
    let fixture = single_member_group().await;
    let ctx = &fixture.authority.ctx;
    let node = TestNode::start(ctx, 7).await;
    submit(ctx, ADD_ON_7).await;
    execute(ctx).await;
    assert_eq!(operation(ctx).await.state, GroupOperationState::Succeeded);

    crowdb_console_shared::ops::kv_logical::remove_group(ctx, 0, 1)
        .await
        .unwrap();
    assert_eq!(replica_on(&node), None);
    assert!(ctx
        .membership_ops()
        .operations()
        .read(0, 1)
        .await
        .unwrap()
        .is_none());
    assert!(ctx.membership().read(0, 1).await.unwrap().is_none());
    assert!(ctx.sysmd().get_group(0, 1).await.unwrap().is_none());
}

/// A non-voting replica that no operation in progress owns is deleted,
/// with the members' registration of it. While its operation is in
/// progress it stays: it is that operation's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_non_voting_replica_without_an_operation_is_cleaned_up() {
    use crowdb_paxos_kv_client::membership_ops::cleanup::{clean, Leftover};

    let fixture = single_member_group().await;
    let ctx = &fixture.authority.ctx;
    let AdditionUnderWay {
        nodes,
        executor,
        leads,
        hold,
    } = addition_under_way(ctx).await;
    leads.store(false, Ordering::SeqCst);
    executor.await.unwrap();
    hold.store(RELEASED, Ordering::SeqCst);
    let context = ctx.membership_ops();

    assert_eq!(clean(&context).await, []);
    assert_eq!(replica_on(&nodes[1]), Some((3, false)));

    // The operation ends without its executor having deleted the replica.
    let left = context.operations().read(0, 1).await.unwrap().unwrap();
    let mut ended = left.record().clone();
    ended.state = GroupOperationState::Failed;
    context.operations().update(&left, ended).await.unwrap();
    let cleaned = clean(&context).await;
    let leftover = Leftover {
        store_id: 0,
        group_id: 1,
        replica_id: 3,
        node_id: 9,
        removed_member: false,
    };
    assert_eq!(cleaned, [leftover]);
    assert_eq!(replica_on(&nodes[1]), None);
    for member in [&fixture.stores[0], &nodes[0].store] {
        let group = member.get_group(1).unwrap();
        let remotes: Vec<u64> = group
            .remote_replica_info()
            .into_iter()
            .map(|(id, _, _)| id)
            .collect();
        assert!(!remotes.contains(&3), "{remotes:?}");
    }
    // The members and Group 0 are left alone.
    assert_eq!(replica_on(&nodes[0]), Some((2, true)));
    assert!(fixture.stores[0].get_group(0).is_some());
    assert_eq!(clean(&context).await, []);
}

/// The group of a member that a completed change took out is deleted from
/// its node: the record is ready in a later epoch without the replica.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_group_of_a_member_that_a_change_took_out_is_cleaned_up() {
    use crowdb_console_shared::clients::http::ServerClient;
    use crowdb_paxos_kv_client::membership_ops::cleanup::{clean, Leftover};

    let fixture = single_member_group().await;
    let ctx = &fixture.authority.ctx;
    let node = TestNode::start(ctx, 7).await;
    submit(ctx, ADD_ON_7).await;
    execute(ctx).await;
    let context = ctx.membership_ops();
    assert_eq!(clean(&context).await, []);

    // The removal of replica 2 as it ends when its node does not answer:
    // the member that stays installs the next epoch and the change is
    // completed; nothing reaches node 7.
    let before = record(ctx).await;
    let staying = before.members[..1].to_vec();
    let installing = ctx
        .membership()
        .begin_change(0, 1, before.epoch, staying)
        .await
        .unwrap();
    ServerClient::new(fixture.endpoints[0].clone())
        .unwrap()
        .remove_remote_replica_at_epoch(0, 1, 2, 3, before.boundary_slot)
        .await
        .unwrap();
    ctx.membership()
        .complete(&installing, before.boundary_slot)
        .await
        .unwrap();
    assert_eq!(replica_on(&node), Some((2, true)));

    let leftover = Leftover {
        store_id: 0,
        group_id: 1,
        replica_id: 2,
        node_id: 7,
        removed_member: true,
    };
    assert_eq!(clean(&context).await, [leftover]);
    assert_eq!(replica_on(&node), None);
    assert!(fixture.stores[0].get_group(1).is_some());
    assert_eq!(clean(&context).await, []);
}
