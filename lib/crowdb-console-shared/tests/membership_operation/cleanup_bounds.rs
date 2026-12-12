// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::*;
use crowdb_console_shared::clients::http::ServerClient;
use crowdb_console_shared::ops::kv_logical;
use crowdb_paxos_kv_client::membership_ops::cleanup::{clean, Leftover};

/// A cleanup pass deletes the group of a voting replica only when the
/// record says a change took it out: the record is ready in a later epoch
/// without it. A node that does not answer is passed over, and a voting
/// replica in the record's own epoch is left alone: what it contradicts is
/// not for the cleanup to settle.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cleanup_pass_leaves_what_the_record_does_not_show_as_taken_out() {
    let fixture = single_member_group().await;
    let ctx = &fixture.authority.ctx;
    let node = TestNode::start(ctx, 7).await;
    submit(ctx, ADD_ON_7).await;
    execute(ctx).await;
    let context = ctx.membership_ops();

    // The removal of replica 2 as it ends when its node does not answer.
    let before = record(ctx).await;
    let installing = ctx
        .membership()
        .begin_change(0, 1, before.epoch, before.members[..1].to_vec())
        .await
        .unwrap();
    // The record is not ready yet: the replica may still install.
    assert_eq!(clean(&context).await, []);
    ServerClient::new(fixture.endpoints[0].clone())
        .unwrap()
        .remove_remote_replica_at_epoch(0, 1, 2, installing.record().epoch, before.boundary_slot)
        .await
        .unwrap();
    ctx.membership()
        .complete(&installing, before.boundary_slot)
        .await
        .unwrap();
    let taken_out = node.store.get_group(1).unwrap();
    assert_eq!(replica_on(&node), Some((2, true)));
    assert_eq!(taken_out.membership_epoch() + 1, installing.record().epoch);

    // Nothing listens where node 7 is registered.
    let offline = tokio::net::TcpSocket::new_v4().unwrap();
    offline.bind(([127, 0, 0, 1], 0).into()).unwrap();
    membership_nodes::register(ctx, 7, &format!("http://{}", offline.local_addr().unwrap())).await;
    assert_eq!(clean(&context).await, []);
    assert_eq!(replica_on(&node), Some((2, true)));
    membership_nodes::register(ctx, 7, node.client.base_url()).await;

    // The replica reports the epoch of the record that does not name it.
    let held = taken_out.membership_epoch();
    taken_out.set_membership_epoch(installing.record().epoch);
    assert_eq!(clean(&context).await, []);
    assert_eq!(replica_on(&node), Some((2, true)));

    // In the epoch before the record's it is what the change took out.
    taken_out.set_membership_epoch(held);
    drop(taken_out);
    let leftover = Leftover {
        store_id: 0,
        group_id: 1,
        replica_id: 2,
        node_id: 7,
        removed_member: true,
    };
    assert_eq!(clean(&context).await, [leftover]);
    assert_eq!(replica_on(&node), None);
    assert_eq!(replica_on_member(&fixture.stores[0]), Some((1, true)));
}

fn replica_on_member(store: &crowdb_paxos_kv::cluster::PxKvStore) -> Option<(u64, bool)> {
    let group = store.get_group(1)?;
    let replica = group.local_replica();
    Some((replica.id, replica.voting))
}

/// A replica whose journal is damaged is the operator's: the cleanup does
/// not delete it, also after it was taken out of its group, and the
/// journal that was set aside stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cleanup_pass_leaves_a_damaged_replica_to_the_operator() {
    let fixture = single_member_group().await;
    let ctx = &fixture.authority.ctx;
    let _seven = TestNode::start(ctx, 7).await;
    let nine = TestNode::start(ctx, 9).await;
    for kind in [ADD_ON_7, ADD_ON_9] {
        submit(ctx, kind).await;
        execute(ctx).await;
        assert_eq!(operation(ctx).await.state, GroupOperationState::Succeeded);
    }
    restart_damaged_member(&nine).await;
    let context = ctx.membership_ops();
    assert_eq!(clean(&context).await, []);

    // The first step of its replacement takes the replica out of the group.
    kv_logical::detach_damaged_replica(ctx, 0, 1, 3).await.unwrap();
    let members = record(ctx).await;
    assert_eq!(members.installation, GroupMembershipState::Ready);
    assert_eq!(replica_ids(&members), [1, 2]);
    assert_eq!(clean(&context).await, []);
    assert_eq!(nine.registry.damaged_group(0, 1).unwrap().replica_id, 3);
    assert!(nine.registry.config.wal_root.join("store0/group1").exists());
}
