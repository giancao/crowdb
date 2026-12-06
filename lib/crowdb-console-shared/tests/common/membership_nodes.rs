// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Group 1 of store 0 on nodes that run a kv-server each: what the tests
//! of the membership operations work on.

#![allow(dead_code)]

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use crowdb_console_shared::clients::http::ServerClient;
use crowdb_console_shared::ops::OpContext;
use crowdb_paxos_kv::cluster::{PaxosKvServer, PxKvStore};
use crowdb_paxos_kv::common::config::PaxosKvConfig;
use crowdb_paxos_kv_server::mgmt::{self, operation_registry::AppState};
use crowdb_paxos_kv_server::store_registry::PaxosKvStoreRegistry;
use crowdb_protocol::common::KvServerIdentity;
use crowdb_protocol::kv_membership::GroupMembership;

use crate::default_metadata::TestDefaultMetadata;

/// A node that hosts store 0 and no group, registered in Group 0.
pub struct TestNode {
    pub store: Arc<PxKvStore>,
    pub registry: Arc<PaxosKvStoreRegistry>,
    pub client: ServerClient,
    server: tokio::task::JoinHandle<()>,
    _root: crowdb_test_harness::test_dirs::TestDir,
}

impl TestNode {
    pub async fn start(ctx: &OpContext, node: u64) -> Self {
        Self::start_layered(ctx, node, |router| router).await
    }

    /// As [`Self::start`], with the management router passed through `layer`.
    pub async fn start_layered(ctx: &OpContext, node: u64, layer: impl FnOnce(Router) -> Router) -> Self {
        Self::start_with_tree(ctx, node, "mem-block", layer).await
    }

    pub async fn start_with_tree(
        ctx: &OpContext,
        node: u64,
        kind: &str,
        layer: impl FnOnce(Router) -> Router,
    ) -> Self {
        let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("replica-join-node");
        let config = PaxosKvConfig {
            config_root: root.path().join("config"),
            data_root: root.path().join("data"),
            wal_root: root.path().join("wal"),
            wal_backend: "file".into(),
            crowtree_store_kind: kind.into(),
            ..PaxosKvConfig::for_tests()
        };
        let registry = Arc::new(PaxosKvStoreRegistry::with_config(config));
        // As on a server: without a metrics registry a group's status
        // reports no applied slot.
        let mut store = PxKvStore::new(0, "127.0.0.1:0".parse().unwrap());
        store.set_metrics_registry(Arc::new(std::sync::Mutex::new(
            crowdb_paxos_kv::metrics::MetricsRegistry::new(),
        )));
        let store = Arc::new(store);
        store.start().await.unwrap();
        registry.add_store(0, &store);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let router = layer(mgmt::router(AppState::with_authority(
            Arc::clone(&registry),
            ctx.kv_arc().clone(),
        )));
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        register(ctx, node, &origin).await;
        Self {
            store,
            registry,
            client: ServerClient::new(origin).unwrap(),
            server,
            _root: root,
        }
    }
}

impl Drop for TestNode {
    fn drop(&mut self) {
        self.server.abort();
        self.store.stop();
    }
}

pub async fn register(ctx: &OpContext, node: u64, origin: &str) {
    ctx.sysmd()
        .register_kv_server(
            KvServerIdentity {
                instance_id: node,
                node_id: Some(node),
            },
            origin,
            &[0],
            &[],
            "ok",
            "",
        )
        .await
        .unwrap();
}

/// Group 1 of store 0 with one replica, on node 2. The store record names
/// node 2 only: another node is recorded when its replica becomes a member.
pub async fn single_member_group() -> TestDefaultMetadata {
    single_member_group_layered(|router| router).await
}

pub async fn single_member_group_layered(layer: impl Fn(Router) -> Router) -> TestDefaultMetadata {
    let fixture = TestDefaultMetadata::start_layered(&[2], layer).await;
    tokio::time::timeout(Duration::from_secs(15), async {
        while !fixture.ensure().await.unwrap() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the group becomes readable");
    fixture.authority.ctx.sysmd().add_store(0, &[2]).await.unwrap();
    fixture
}

pub async fn record(ctx: &OpContext) -> GroupMembership {
    ctx.membership()
        .read(0, 1)
        .await
        .unwrap()
        .expect("membership record")
        .record()
        .clone()
}

pub fn replica_ids(record: &GroupMembership) -> Vec<u64> {
    record.members.iter().map(|member| member.replica_id).collect()
}
