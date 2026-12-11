// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::default_preparation::TestPreparationAuthority;
use crowdb_console_shared::deployment::preparation::{self, DefaultPreparation};
use crowdb_paxos_kv::{
    cluster::{PaxosKvServer, PxKvStore},
    common::config::PaxosKvConfig,
};
use crowdb_paxos_kv_server::{
    mgmt::{self, operation_registry::AppState},
    store_registry::PaxosKvStoreRegistry,
};
use crowdb_protocol::common::KvServerIdentity;
use std::sync::Arc;

pub struct TestDefaultMetadata {
    pub authority: TestPreparationAuthority,
    pub accepted: DefaultPreparation,
    pub stores: Vec<Arc<PxKvStore>>,
    #[allow(dead_code)]
    pub endpoints: Vec<String>,
    servers: Vec<tokio::task::JoinHandle<()>>,
    _root: crowdb_test_harness::test_dirs::TestDir,
}

impl TestDefaultMetadata {
    #[allow(dead_code)]
    pub async fn start(members: &[u64]) -> Self {
        Self::start_layered(members, |router| router).await
    }

    /// As [`Self::start`], with every node's management router passed
    /// through `layer`, for a test that watches the requests a node gets.
    #[allow(dead_code)]
    pub async fn start_layered(members: &[u64], layer: impl Fn(axum::Router) -> axum::Router) -> Self {
        Self::start_configured(members, |_, router| layer(router), |_| {}).await
    }

    pub async fn start_configured(
        members: &[u64],
        layer: impl Fn(u64, axum::Router) -> axum::Router,
        configure: impl Fn(&mut PaxosKvConfig),
    ) -> Self {
        let authority = TestPreparationAuthority::start(members).await;
        let accepted = preparation::reserve(&authority.ctx, &authority.bootstrap.identity)
            .await
            .unwrap();
        let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("default-metadata-nodes");
        let mut stores = Vec::new();
        let mut servers = Vec::new();
        let mut endpoints = Vec::new();
        for (index, node) in members.iter().enumerate() {
            let path = root.path().join(format!("node-{node}"));
            let mut config = PaxosKvConfig {
                config_root: path.join("config"),
                data_root: path.join("data"),
                wal_root: path.join("wal"),
                wal_backend: "file".into(),
                crowtree_store_kind: "mem-block".into(),
                ..PaxosKvConfig::for_tests()
            };
            configure(&mut config);
            let registry = Arc::new(PaxosKvStoreRegistry::with_config(config));
            let store = if index == 0 {
                Arc::clone(&authority.store)
            } else {
                let mut store = PxKvStore::new(0, "127.0.0.1:0".parse().unwrap());
                store.set_metrics_registry(Arc::new(std::sync::Mutex::new(
                    crowdb_paxos_kv::metrics::MetricsRegistry::new(),
                )));
                let store = Arc::new(store);
                store.start().await.unwrap();
                store
            };
            registry.add_store(0, &store);
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let origin = format!("http://{}", listener.local_addr().unwrap());
            let router = layer(
                *node,
                mgmt::router(AppState::with_authority(registry, authority.ctx.kv_arc().clone())),
            );
            servers.push(tokio::spawn(async move {
                axum::serve(listener, router).await.unwrap();
            }));
            authority
                .ctx
                .sysmd()
                .register_kv_server(
                    KvServerIdentity {
                        instance_id: *node,
                        node_id: Some(*node),
                    },
                    &origin,
                    &[0],
                    &[],
                    "ok",
                    "",
                )
                .await
                .unwrap();
            endpoints.push(origin);
            stores.push(store);
        }
        Self {
            authority,
            accepted,
            stores,
            endpoints,
            servers,
            _root: root,
        }
    }

    pub async fn ensure(&self) -> crowdb_console_shared::error::Result<bool> {
        crowdb_console_shared::ops::kv_logical::ensure_default_group(&self.authority.ctx, &self.accepted)
            .await
    }
}

impl Drop for TestDefaultMetadata {
    fn drop(&mut self) {
        for server in &self.servers {
            server.abort();
        }
        for store in &self.stores {
            store.stop();
        }
    }
}
