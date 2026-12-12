// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#[path = "common/runtime_shutdown.rs"]
mod common;
use common::{TestRuntimeShutdown, DEADLINE};
use crowdb_paxos_kv::cluster::{
    group::PxGroup, PaxosKvServer, PxKvStore, PxLocalReplica, PxLocalReplicaRole,
};
use crowdb_paxos_kv::paxos::roles::{PxBallot, PxPrepareReply};
use crowdb_paxos_kv::rpc::ReplicaDestination;
use crowdb_paxos_kv_server::shutdown::{shutdown_stores, shutdown_stores_once};
use reqwest::{Method, StatusCode};
use std::sync::Arc;

async fn removal_preserves_accepted_work(method: Method, path: &str) {
    let mut fixture = TestRuntimeShutdown::start().await;
    let (status, body) = fixture.request(method.clone(), path).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert!(body.contains("shutdown incomplete"), "{body}");
    fixture.assert_retained();
    fixture.repair().await;
    let (status, body) = fixture.request(method, path).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert!(body.contains("old Tree release"), "{body}");
    assert!(fixture.store.get_group(1).is_none());
    assert!(fixture.engine_marker.exists());
    assert!(fixture.wal_marker.exists());
    assert_eq!(
        fixture
            .group()
            .local_replica()
            .learner
            .engine()
            .resume_from_slot(),
        2
    );
    drop(fixture.group.take());
    tokio::time::timeout(DEADLINE, fixture.registry.wait_management_idle())
        .await
        .unwrap();
    assert!(!fixture.engine_marker.exists());
    assert!(!fixture.wal_marker.exists());
    if path.ends_with("wipe-user-data") {
        let replacement = fixture.store.get_group(1).unwrap();
        assert_eq!(replacement.local_replica().learner.engine().resume_from_slot(), 0);
    }
    if fixture.registry.get_store(1).is_some() {
        assert!(fixture.store.shutdown(DEADLINE).await.is_clean());
    }
}
#[tokio::test(flavor = "current_thread")]
async fn store_removal_retains_registry_and_wal_until_accepted_gap_drains() {
    removal_preserves_accepted_work(Method::DELETE, "/stores/1").await;
}
#[tokio::test(flavor = "current_thread")]
async fn group_removal_retains_registry_and_wal_until_accepted_gap_drains() {
    removal_preserves_accepted_work(Method::DELETE, "/stores/1/groups/1").await;
}
#[tokio::test(flavor = "current_thread")]
async fn wipe_retains_registry_and_wal_until_accepted_gap_drains() {
    removal_preserves_accepted_work(Method::POST, "/stores/1/groups/1/wipe-user-data").await;
}

/// A replica that is still joining holds slot 2 of a commit prefix it cannot
/// reach: slot 1 never arrives. It counts in no quorum, so a removal does
/// not wait for it to catch up, as the rollback of a failed addition needs.
async fn removal_does_not_wait_for_a_joining_replica_to_catch_up(path: &str) {
    let mut fixture = TestRuntimeShutdown::start_joining().await;
    let replica = fixture.group().local_replica();
    assert!(!replica.voting);
    assert_eq!(replica.last_chosen_slot(), 2);
    assert_eq!(replica.contiguous_applied(), 0);

    let (status, body) = fixture.request(Method::DELETE, path).await;
    // The test still holds the group: the Tree is released when it lets go.
    assert!(!body.contains("shutdown incomplete"), "{status}: {body}");
    assert!(
        status == StatusCode::OK || body.contains("old Tree release"),
        "{status}: {body}"
    );
    drop(fixture.group.take());
    tokio::time::timeout(DEADLINE, fixture.registry.wait_management_idle())
        .await
        .unwrap();
    assert!(fixture.store.get_group(1).is_none());
    assert!(!fixture.engine_marker.exists());
    assert!(!fixture.wal_marker.exists());
    if fixture.registry.get_store(1).is_some() {
        assert!(fixture.store.shutdown(DEADLINE).await.is_clean());
    }
}
#[tokio::test(flavor = "current_thread")]
async fn group_removal_does_not_wait_for_a_joining_replica_to_catch_up() {
    removal_does_not_wait_for_a_joining_replica_to_catch_up("/stores/1/groups/1").await;
}
#[tokio::test(flavor = "current_thread")]
async fn store_removal_does_not_wait_for_a_joining_replica_to_catch_up() {
    removal_does_not_wait_for_a_joining_replica_to_catch_up("/stores/1").await;
}

/// A removal that names a replica removes that replica only. One that
/// names another replica than the group has on this node is answered as a
/// group that is not here, and nothing is touched: it arrived late, or at
/// a node that holds a later replica of the group. One that names the
/// replica here goes on as the removal without a name does.
#[tokio::test(flavor = "current_thread")]
async fn group_removal_that_names_another_replica_removes_nothing() {
    let fixture = TestRuntimeShutdown::start().await;
    let here = fixture.group().local_replica().id;
    let path = "/stores/1/groups/1";
    let (status, body) = fixture.request_for_replica(Method::DELETE, path, here + 1).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert!(body.contains(&format!("replica {}", here + 1)), "{body}");
    fixture.assert_retained();

    let unnamed = fixture.request(Method::DELETE, path).await;
    let named = fixture.request_for_replica(Method::DELETE, path, here).await;
    assert_eq!(named, unnamed);
    assert_eq!(named.0, StatusCode::SERVICE_UNAVAILABLE, "{}", named.1);
    fixture.assert_retained();
}

/// A store removal that names the store as empty removes nothing of a
/// store that holds a group: the caller gives back a store it created, and
/// another group came to it meanwhile. Once the group is gone the same
/// request removes the store.
#[tokio::test(flavor = "current_thread")]
async fn store_removal_that_names_the_store_empty_keeps_a_store_with_a_group() {
    let mut fixture = TestRuntimeShutdown::start().await;
    let (status, body) = fixture.request_for_empty_store(Method::DELETE, "/stores/1").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(body.contains("store 1 is not empty"), "{body}");
    fixture.assert_retained();

    let next = fixture.group().membership_epoch() + 1;
    let (status, body) = fixture
        .request_at_epoch(Method::DELETE, "/stores/1/groups/1", Some(next))
        .await;
    assert!(
        status == StatusCode::OK || body.contains("old Tree release"),
        "{status}: {body}"
    );
    drop(fixture.group.take());
    tokio::time::timeout(DEADLINE, fixture.registry.wait_management_idle())
        .await
        .unwrap();
    assert!(fixture.store.get_group(1).is_none());
    let (status, body) = fixture.request_for_empty_store(Method::DELETE, "/stores/1").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(fixture.registry.get_store(1).is_none());
    let (status, body) = fixture.request_for_empty_store(Method::DELETE, "/stores/1").await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
}

/// A voting replica holds slot 2 of a commit prefix it cannot reach: slot
/// 1 never arrives. A membership change took it out of its group, and the
/// removal names the epoch that change installs: what the replica accepted
/// counts in no quorum any more, so its deletion does not wait for it. The
/// same deletion without that epoch is the removal of a member, and waits.
#[tokio::test(flavor = "current_thread")]
async fn group_removal_does_not_wait_for_a_replica_that_left_its_group() {
    let mut fixture = TestRuntimeShutdown::start().await;
    let replica = fixture.group().local_replica();
    assert!(replica.voting);
    assert_eq!(replica.last_chosen_slot(), 2);
    assert_eq!(replica.contiguous_applied(), 0);
    let path = "/stores/1/groups/1";
    let (status, body) = fixture.request(Method::DELETE, path).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert!(body.contains("shutdown incomplete"), "{body}");
    fixture.assert_retained();

    let next = fixture.group().membership_epoch() + 1;
    let (status, body) = fixture.request_at_epoch(Method::DELETE, path, Some(next)).await;
    // The test still holds the group: the Tree is released when it lets go.
    assert!(!body.contains("shutdown incomplete"), "{status}: {body}");
    assert!(
        status == StatusCode::OK || body.contains("old Tree release"),
        "{status}: {body}"
    );
    drop(fixture.group.take());
    tokio::time::timeout(DEADLINE, fixture.registry.wait_management_idle())
        .await
        .unwrap();
    assert!(fixture.store.get_group(1).is_none());
    assert!(!fixture.engine_marker.exists());
    assert!(!fixture.wal_marker.exists());
    if fixture.registry.get_store(1).is_some() {
        assert!(fixture.store.shutdown(DEADLINE).await.is_clean());
    }
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "current_thread")]
async fn group_removal_waits_for_independent_block_reader_after_tree_close() {
    use crowdb_paxos_kv::kv::CrowdbTreeEngine;

    let mut fixture = TestRuntimeShutdown::start_with_backend("block").await;
    fixture.repair().await;
    let tree = fixture
        .group()
        .local_replica()
        .learner
        .engine()
        .as_any()
        .downcast_ref::<CrowdbTreeEngine>()
        .unwrap()
        .handle();
    let (sequence, coverage) = tree.flush_with_persistent_info().unwrap();
    let view = tree.read_only_view(sequence, coverage).unwrap();
    let closed = tree.close_result().unwrap();
    drop(tree);
    drop(fixture.group.take());

    let path = "/stores/1/groups/1";
    let (status, body) = fixture.request(Method::DELETE, path).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert!(body.contains("old Tree release"), "{body}");
    let (status, body) = fixture.request(Method::DELETE, path).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert!(body.contains("a node directory operation is executing"), "{body}");
    tokio::time::timeout(DEADLINE, closed.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(fixture.engine_marker.exists());
    assert!(fixture.wal_marker.exists());
    let key = 2u64.to_le_bytes();
    assert_eq!(view.get(&key).await.unwrap().unwrap().1, key);

    view.close().await.unwrap();
    drop(view);
    tokio::time::timeout(DEADLINE, fixture.registry.wait_management_idle())
        .await
        .unwrap();
    assert!(!fixture.engine_marker.exists());
    assert!(!fixture.wal_marker.exists());
    let (status, body) = fixture.request(Method::DELETE, path).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
}

#[tokio::test(flavor = "current_thread")]
async fn host_timeout_retains_all_peer_servers_and_waits_for_real_progress() {
    let fixture = TestRuntimeShutdown::start().await;
    let peer = Arc::new(PxKvStore::new(2, "127.0.0.1:0".parse().unwrap()));
    peer.add_group_without_election(PxGroup::new(
        2,
        PxLocalReplica::new(2, PxLocalReplicaRole::Follower),
    ));
    peer.start().await.unwrap();
    fixture.registry.add_store(2, &peer);
    let report = shutdown_stores_once(&fixture.registry).await;
    assert!(!report.is_clean());
    fixture.assert_retained();
    let shutdown = tokio::spawn({
        let registry = fixture.registry.clone();
        async move { shutdown_stores(&registry).await }
    });
    let endpoint = peer.listen_addr().unwrap().to_string();
    let reply = tokio::time::timeout(
        DEADLINE,
        fixture.store.rpc_transport().unwrap().send_prepare(
            ReplicaDestination {
                endpoint: &endpoint,
                replica_id: 2,
            },
            2,
            PxBallot::new(1, 1),
            0,
            2,
            0,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(matches!(reply, PxPrepareReply::Promised { .. }));
    assert!(!shutdown.is_finished());
    fixture.repair().await;
    let report = tokio::time::timeout(DEADLINE, shutdown).await.unwrap().unwrap();
    assert!(report.is_clean(), "{:?}", report.errors);
    assert_eq!(
        fixture
            .group()
            .local_replica()
            .learner
            .engine()
            .resume_from_slot(),
        2
    );
}

#[tokio::test(flavor = "current_thread")]
async fn member_route_shutdown_releases_its_registry_before_returning() {
    let registry = Arc::new(
        crowdb_paxos_kv_server::store_registry::PaxosKvStoreRegistry::with_config(
            crowdb_paxos_kv::common::config::PaxosKvConfig::for_tests(),
        ),
    );
    let weak = Arc::downgrade(&registry);
    let worker = crowdb_paxos_kv_server::recovery::member_routes::start(registry.clone());
    drop(registry);
    worker.stop().await;
    assert!(weak.upgrade().is_none());
}
