// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#[path = "common/node_setup.rs"]
mod node_setup;

use crowdb_console_shared::{ops::OpContext, ConsoleConfig};
use crowdb_paxos_kv_client::{ClientConfig, PaxosKvClient};
use crowdb_protocol::{
    common::ReplicaValue,
    kv_membership::GroupMember,
    mgmt::node::{
        recovery::RecoveryGroups,
        setup::{NodeSetupChoices, NodeSetupRequest},
    },
};
use std::sync::Arc;

#[tokio::test]
async fn installing_membership_authorizes_catchup_routes_before_replica_promotion() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("joining-recovery-routes");
    let request = NodeSetupRequest {
        version: 1,
        discovery_id: uuid::Uuid::new_v4().to_string(),
        operation_id: uuid::Uuid::new_v4().to_string(),
        choices: NodeSetupChoices::default(),
    };
    let authority = node_setup::TestAuthority::start(root.path(), &request).await;
    authority.kv.refresh_topology().await.unwrap();
    assert_eq!(authority.registry.nodes[0].node_id, 2);
    let kv = Arc::new(PaxosKvClient::new(ClientConfig::new(
        authority.binding.management_seeds.clone(),
    )));
    let ctx = OpContext::with_shared_client_preserving_hint(
        kv,
        &authority.binding.management_seeds,
        ConsoleConfig::default(),
    );
    let original = GroupMember {
        node_id: 2,
        replica_id: 1,
        endpoint: "127.0.0.1:10100".into(),
        voting: true,
    };
    ctx.sysmd()
        .add_replica(&ReplicaValue {
            store_id: 0,
            group_id: 0,
            node_id: original.node_id,
            replica_id: original.replica_id,
            voting: true,
            endpoint: original.endpoint.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    let initial = ctx
        .membership()
        .create(0, 0, vec![original.clone()])
        .await
        .unwrap();
    ctx.membership().complete(&initial, None).await.unwrap();
    let joining = GroupMember {
        node_id: 4,
        replica_id: 601,
        endpoint: "127.0.0.1:10200".into(),
        voting: true,
    };
    let installing = ctx
        .membership()
        .begin_change(0, 0, 1, vec![original.clone(), joining])
        .await
        .unwrap();
    assert_eq!(ctx.sysmd().list_all_replicas().await.unwrap().len(), 1);
    let snapshot = captured(root.path(), &ctx, &authority.binding.bootstrap, 4).await;
    assert_eq!(
        snapshot.groups.len(),
        1,
        "the joining replica needs recovery routes before catch-up can finish"
    );
    assert_eq!(
        snapshot.groups[0]
            .members
            .iter()
            .map(|member| (member.node_id, member.replica_id))
            .collect::<Vec<_>>(),
        vec![(2, 1), (4, 601)]
    );
    let snapshot = captured(root.path(), &ctx, &authority.binding.bootstrap, 2).await;
    assert!(
        snapshot.groups[0]
            .members
            .iter()
            .any(|member| member.replica_id == 601),
        "existing voters must be able to send catch-up records to the learner"
    );

    ctx.membership().complete(&installing, None).await.unwrap();
    let removing = ctx
        .membership()
        .begin_change(0, 0, 2, vec![original])
        .await
        .unwrap();
    let snapshot = captured(root.path(), &ctx, &authority.binding.bootstrap, 4).await;
    assert_eq!(
        snapshot.groups.len(),
        1,
        "retiring members remain known until installation completes"
    );
    ctx.membership().complete(&removing, None).await.unwrap();
    let snapshot = captured(root.path(), &ctx, &authority.binding.bootstrap, 4).await;
    assert!(
        snapshot.groups.is_empty(),
        "completed removal revokes recovery membership"
    );
}

#[tokio::test]
async fn a_replica_an_operation_adds_has_routes_while_it_catches_up() {
    use crowdb_paxos_kv_client::GroupOperationClient;
    use crowdb_protocol::kv_membership::{GroupOperationKind, GroupOperationState};

    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("catching-up-recovery-routes");
    let request = NodeSetupRequest {
        version: 1,
        discovery_id: uuid::Uuid::new_v4().to_string(),
        operation_id: uuid::Uuid::new_v4().to_string(),
        choices: NodeSetupChoices::default(),
    };
    let authority = node_setup::TestAuthority::start(root.path(), &request).await;
    authority.kv.refresh_topology().await.unwrap();
    let kv = Arc::new(PaxosKvClient::new(ClientConfig::new(
        authority.binding.management_seeds.clone(),
    )));
    let ctx = OpContext::with_shared_client_preserving_hint(
        Arc::clone(&kv),
        &authority.binding.management_seeds,
        ConsoleConfig::default(),
    );
    let member = GroupMember {
        node_id: 2,
        replica_id: 1,
        endpoint: "127.0.0.1:10100".into(),
        voting: true,
    };
    ctx.sysmd()
        .add_replica(&ReplicaValue {
            store_id: 7,
            group_id: 70,
            node_id: member.node_id,
            replica_id: member.replica_id,
            voting: true,
            endpoint: member.endpoint.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    let created = ctx.membership().create(7, 70, vec![member]).await.unwrap();
    ctx.membership().complete(&created, None).await.unwrap();
    let members = |snapshot: &RecoveryGroups| {
        snapshot
            .groups
            .iter()
            .find(|group| (group.store_id, group.group_id) == (7, 70))
            .map(|group| {
                group
                    .members
                    .iter()
                    .map(|member| (member.node_id, member.replica_id))
                    .collect::<Vec<_>>()
            })
    };

    // The addition is submitted: no replica id is taken, nothing is on node 4.
    let operations = GroupOperationClient::from_shared(kv);
    let submitted = operations
        .submit(7, 70, GroupOperationKind::AddReplica { node_id: 4 })
        .await
        .unwrap();
    let snapshot = captured(root.path(), &ctx, &authority.binding.bootstrap, 4).await;
    assert_eq!(members(&snapshot), None);

    // Its executor takes replica 601 for node 4. The membership record is
    // not `Installing` and `/kv/replicas` does not hold the replica yet.
    let mut running = submitted.record().clone();
    running.state = GroupOperationState::Running;
    running.replica_id = Some(601);
    running.node_id = Some(4);
    let running = operations.update(&submitted, running).await.unwrap();
    assert_eq!(ctx.sysmd().list_all_replicas().await.unwrap().len(), 1);
    let snapshot = captured(root.path(), &ctx, &authority.binding.bootstrap, 4).await;
    assert_eq!(
        members(&snapshot),
        Some(vec![(2, 1), (4, 601)]),
        "the replica that catches up needs routes to the members"
    );
    let snapshot = captured(root.path(), &ctx, &authority.binding.bootstrap, 2).await;
    assert_eq!(
        members(&snapshot),
        Some(vec![(2, 1), (4, 601)]),
        "the members need a route to the replica that catches up"
    );

    // The addition fails and is rolled back: the replica has no routes left.
    let mut failed = running.record().clone();
    failed.state = GroupOperationState::Failed;
    operations.update(&running, failed).await.unwrap();
    let snapshot = captured(root.path(), &ctx, &authority.binding.bootstrap, 4).await;
    assert_eq!(members(&snapshot), None);
    let snapshot = captured(root.path(), &ctx, &authority.binding.bootstrap, 2).await;
    assert_eq!(members(&snapshot), Some(vec![(2, 1)]));
}

async fn captured(
    root: &std::path::Path,
    ctx: &OpContext,
    bootstrap: &crowdb_protocol::mgmt::SystemBootstrapIdentity,
    node: u64,
) -> RecoveryGroups {
    crowdb_monitor::capture_recovery_owners_for_tests(root, ctx, bootstrap, node)
        .await
        .unwrap();
    serde_json::from_slice(&std::fs::read(root.join("recovery-groups.json")).unwrap()).unwrap()
}
