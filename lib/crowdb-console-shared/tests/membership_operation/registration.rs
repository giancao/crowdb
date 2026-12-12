// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::*;
use crowdb_paxos_kv_client::{membership_ops::submission, ServiceRegistryClient};
use crowdb_protocol::common::KvServerIdentity;

async fn expire(ctx: &OpContext, node: u64, endpoint: &str) {
    let registry = ServiceRegistryClient::from_shared(ctx.kv_arc().clone())
        .with_registration_ttl(Duration::from_millis(10));
    registry
        .register_kv_server(
            KvServerIdentity {
                instance_id: node,
                node_id: Some(node),
            },
            endpoint,
            &[0],
            &[],
            "ok",
            "",
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        while registry
            .read_all_kv_server_instances()
            .await
            .unwrap()
            .iter()
            .any(|(id, _)| *id == node)
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let raw = registry.read_instance("kv-server", node).await.unwrap().unwrap();
    assert_eq!(raw.rpc_endpoint, endpoint);
    assert!(ctx.membership_ops().node_mgmt_url(node).await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_expired_address_fails_before_install_but_an_inflight_install_keeps_its_client() {
    let fixture = single_member_group().await;
    let ctx = &fixture.authority.ctx;
    let replies = Arc::new(InstallReplies::default());
    let node = TestNode::start_layered(ctx, 7, |router| replies.layer(router)).await;
    let context = ctx.membership_ops();
    let initial = record(ctx).await;
    let operation = submission::submit(&context, 0, 1, ADD_ON_7).await.unwrap();
    expire(ctx, 7, node.client.base_url()).await;
    execute(ctx).await;
    let failed = context.operations().read(0, 1).await.unwrap().unwrap();
    assert_eq!(
        (failed.record().id, failed.record().state),
        (operation.id, GroupOperationState::Failed)
    );
    assert!(failed
        .record()
        .error
        .as_deref()
        .unwrap()
        .contains("live kv-server for node"));
    assert_eq!(record(ctx).await, initial);
    assert!(replica_on(&node).is_none());

    // Replacement must resolve the existing member at submission time.
    expire(ctx, 2, &fixture.endpoints[0]).await;
    let error = submission::submit(
        &context,
        0,
        1,
        GroupOperationKind::ReplaceReplica { replica_id: 1 },
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("live kv-server for node"), "{error}");
    assert_eq!(
        context.operations().read(0, 1).await.unwrap().unwrap().record(),
        failed.record()
    );
    membership_nodes::register(ctx, 2, &fixture.endpoints[0]).await;
    membership_nodes::register(ctx, 7, node.client.base_url()).await;

    replies.status.store(503, Ordering::SeqCst);
    let submitted = submission::submit(&context, 0, 1, ADD_ON_7).await.unwrap();
    let during = async {
        let running = until(ctx, "resolved address waiting for install", |op| {
            op.state == GroupOperationState::Running && replies.requests.load(Ordering::SeqCst) > 0
        })
        .await;
        let installing = record(ctx).await;
        assert!(matches!(
            installing.installation,
            GroupMembershipState::Installing { .. }
        ));
        expire(ctx, 7, node.client.base_url()).await;
        let count = replies.requests.load(Ordering::SeqCst);
        until(ctx, "retry to the already resolved address", |op| {
            op.id == running.id
                && op.state == GroupOperationState::Running
                && replies.requests.load(Ordering::SeqCst) > count
        })
        .await;
        assert_eq!(record(ctx).await, installing);
        replies.status.store(0, Ordering::SeqCst);
        installing
    };
    let ((), installing) = tokio::join!(execute(ctx), during);
    let ended = context.operations().read(0, 1).await.unwrap().unwrap();
    assert_eq!(
        (ended.record().id, ended.record().state),
        (submitted.id, GroupOperationState::Succeeded)
    );
    let ready = record(ctx).await;
    assert_eq!(ready.installation, GroupMembershipState::Ready);
    assert_eq!(
        (ready.epoch, ready.members),
        (installing.epoch, installing.members)
    );
}
