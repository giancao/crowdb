// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The ids a console offers for a new store and a new group are accepted
//! as they are: also for what takes the place of a store or a group that
//! was deleted, whose id is free again.

#[path = "common/default_metadata.rs"]
mod default_metadata;
#[path = "common/default_preparation.rs"]
mod default_preparation;
#[path = "common/membership_nodes.rs"]
mod membership_nodes;

use crowdb_console_shared::ops::kv_logical::{self, FreeIds};
use crowdb_console_shared::ops::OpContext;
use crowdb_paxos_kv_client::membership_ops::executor::{self, LeaderProbe};
use crowdb_paxos_kv_client::membership_ops::submission;
use crowdb_protocol::kv_membership::{GroupOperationKind, GroupOperationState};
use membership_nodes::{single_member_group, TestNode};

/// Create a group of `store` on `node` under the ids the console offers.
async fn group_as_offered(ctx: &OpContext, store: u64, node: u64) -> FreeIds {
    let offered = kv_logical::free_ids(ctx, Some(store)).await.unwrap();
    let (group, replica) = (offered.group_id.unwrap(), offered.replica_id.unwrap());
    kv_logical::add_group(ctx, store, group, replica, &[node])
        .await
        .unwrap_or_else(|error| panic!("group {group} with replica {replica} is refused: {error}"));
    offered
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_ids_a_console_offers_are_accepted_also_after_a_deletion() {
    let fixture = single_member_group().await;
    let ctx = &fixture.authority.ctx;
    let _seven = TestNode::start(ctx, 7).await;
    let _nine = TestNode::start(ctx, 9).await;

    // Store 0 holds Group 0 and group 1, whose replica is replica 1.
    let system = kv_logical::free_ids(ctx, Some(0)).await.unwrap();
    assert_eq!((system.store_id, system.group_id), (1, Some(2)));

    let store = kv_logical::free_ids(ctx, None).await.unwrap().store_id;
    kv_logical::add_store(ctx, store, &[7]).await.unwrap();
    let first = group_as_offered(ctx, store, 7).await;
    assert_eq!((first.group_id, first.replica_id), (Some(1), Some(1)));
    // The group changes its members: its record is at a later epoch, and
    // Group 0 has given out a replica id above the group's first.
    let leads: LeaderProbe = std::sync::Arc::new(|| true);
    let context = ctx.membership_ops();
    submission::submit(&context, store, 1, GroupOperationKind::AddReplica { node_id: 9 })
        .await
        .unwrap();
    executor::execute(&context, &leads, store, 1).await;
    let added = context.operations().read(store, 1).await.unwrap().unwrap();
    assert_eq!(added.record().state, GroupOperationState::Succeeded, "{added:?}");
    // The next group does not take the id of a group that is there, nor
    // its first replica the id of a replica of the store.
    let second = group_as_offered(ctx, store, 7).await;
    assert_eq!((second.group_id, second.replica_id), (Some(2), Some(3)));

    // A group that was deleted leaves its id free: what is offered next
    // is that id, and it is accepted.
    kv_logical::remove_group(ctx, store, 2).await.unwrap();
    let again = group_as_offered(ctx, store, 7).await;
    assert_eq!(again.group_id, Some(2));

    // So does a store: the store offered next is the one that was deleted,
    // and so is its first group, whose members had changed.
    kv_logical::remove_store(ctx, store).await.unwrap();
    assert_eq!(kv_logical::free_ids(ctx, None).await.unwrap().store_id, store);
    kv_logical::add_store(ctx, store, &[7]).await.unwrap();
    let rebuilt = group_as_offered(ctx, store, 7).await;
    assert_eq!((rebuilt.group_id, rebuilt.replica_id), (Some(1), Some(1)));
}
