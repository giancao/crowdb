// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::*;
use crowdb_console_shared::ops::kv_logical;
use crowdb_paxos_kv_client::membership_ops::submission;

const WAITING: u8 = 0;
const REFUSE: u8 = 2;

/// The management router of a member that holds back the registration of a
/// joining replica of group 1 of `store` until `gate` leaves `WAITING`, and
/// refuses it when `gate` then says `REFUSE`.
fn registration_gated(
    store: u64,
    gate: &Arc<AtomicU8>,
    arrived: &Arc<AtomicBool>,
) -> impl Fn(Router) -> Router {
    let (gate, arrived) = (Arc::clone(gate), Arc::clone(arrived));
    move |router| {
        use axum::response::IntoResponse;

        let (gate, arrived) = (Arc::clone(&gate), Arc::clone(&arrived));
        let path = format!("/stores/{store}/groups/1/remotes");
        router.layer(axum::middleware::from_fn(
            move |request: axum::extract::Request, next: axum::middleware::Next| {
                let registers = request.method() == axum::http::Method::POST && request.uri().path() == path;
                let (gate, arrived) = (Arc::clone(&gate), Arc::clone(&arrived));
                async move {
                    if registers {
                        arrived.store(true, Ordering::SeqCst);
                        while gate.load(Ordering::SeqCst) == WAITING {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                        if gate.load(Ordering::SeqCst) == REFUSE {
                            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
                        }
                    }
                    next.run(request).await
                }
            },
        ))
    }
}

/// An addition that fails before its change is recorded gives back what it
/// created: its replica, and the store it created on the node only when
/// nothing else is in it. The replica of another group that came to that
/// store meanwhile stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_addition_keeps_the_other_groups_of_the_store_it_created() {
    let fixture = single_member_group().await;
    let ctx = &fixture.authority.ctx;
    let store = kv_logical::free_ids(ctx, None).await.unwrap().store_id;
    let gate = Arc::new(AtomicU8::new(WAITING));
    let arrived = Arc::new(AtomicBool::new(false));
    let _seven = TestNode::start_layered(ctx, 7, registration_gated(store, &gate, &arrived)).await;
    let nine = TestNode::start(ctx, 9).await;
    kv_logical::add_store(ctx, store, &[7]).await.unwrap();
    for group in [1, 2] {
        let offered = kv_logical::free_ids(ctx, Some(store)).await.unwrap();
        assert_eq!(offered.group_id, Some(group));
        kv_logical::add_group(ctx, store, group, offered.replica_id.unwrap(), &[7])
            .await
            .unwrap();
    }
    assert!(nine.registry.get_store(store).is_none());

    // The addition to group 1 creates the store on node 9 and its replica
    // there, and waits for the member on node 7 to register that replica.
    let context = ctx.membership_ops();
    submission::submit(&context, store, 1, ADD_ON_9).await.unwrap();
    let first = {
        let context = context.clone();
        tokio::spawn(async move { executor::execute(&context, &always(), store, 1).await })
    };
    tokio::time::timeout(Duration::from_secs(20), async {
        while !arrived.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the addition to group 1 registers its replica on node 7");
    let held = nine
        .registry
        .get_store(store)
        .expect("the store was created on node 9");
    assert!(held.get_group(1).is_some());

    // Meanwhile the addition to group 2 completes in the same store.
    submission::submit(&context, store, 2, ADD_ON_9).await.unwrap();
    executor::execute(&context, &always(), store, 2).await;
    let second = context.operations().read(store, 2).await.unwrap().unwrap();
    assert_eq!(
        second.record().state,
        GroupOperationState::Succeeded,
        "{second:?}"
    );
    let voter = second.record().replica_id.unwrap();
    let on_nine = |group: u64| {
        let store = nine.registry.get_store(store)?;
        let group = store.get_group(group)?;
        let replica = group.local_replica();
        Some((replica.id, replica.voting))
    };
    assert_eq!(on_nine(2), Some((voter, true)));

    // The addition to group 1 fails before its change is recorded.
    gate.store(REFUSE, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(30), first)
        .await
        .expect("the refused addition ends")
        .unwrap();
    let failed = context.operations().read(store, 1).await.unwrap().unwrap();
    assert_eq!(failed.record().state, GroupOperationState::Failed, "{failed:?}");
    let members = ctx.membership().read(store, 1).await.unwrap().unwrap();
    assert_eq!(members.record().installation, GroupMembershipState::Ready);
    assert_eq!(members.record().members.len(), 1);

    // Its replica is gone; the voter of group 2 on the same node is not.
    assert_eq!(on_nine(1), None);
    assert_eq!(on_nine(2), Some((voter, true)));
    let members = ctx.membership().read(store, 2).await.unwrap().unwrap();
    assert_eq!(members.record().installation, GroupMembershipState::Ready);
    assert!(members
        .record()
        .members
        .iter()
        .any(|member| member.replica_id == voter && member.node_id == 9));
}
