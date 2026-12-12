// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::system_bootstrap::{identity, TestSystemBootstrap};
use axum::extract::{Request, State};
use axum::middleware::{from_fn_with_state, Next};
use axum::response::Response;
use crowdb_paxos_kv::cluster::PaxosKvServer;
use crowdb_paxos_kv_client::membership_ops::{self, MembershipContext, NodeDirectory};
use crowdb_paxos_kv_client::{ClientConfig, PaxosKvClient};
use crowdb_paxos_kv_server::mgmt::{self, operation_registry::AppState};
use crowdb_protocol::common::{KvServerIdentity, ReplicaValue};
use reqwest::StatusCode;
use serde_json::json;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Clone)]
struct InstallCounts {
    client: Arc<PaxosKvClient>,
    observed: Arc<Mutex<Vec<(u64, u64)>>>,
}

impl InstallCounts {
    async fn watch(State(counts): State<Self>, request: Request, next: Next) -> Response {
        let install = request.headers().contains_key("x-crowdb-membership-epoch");
        let start = counts.client.requests_sent();
        let response = next.run(request).await;
        if install {
            counts
                .observed
                .lock()
                .unwrap()
                .push((start, counts.client.requests_sent()));
        }
        response
    }

    fn check(&self, expected: usize) {
        let spans = std::mem::take(&mut *self.observed.lock().unwrap());
        assert_eq!(spans.len(), expected, "{spans:?}");
        let first = spans.iter().map(|pair| pair.0).min().unwrap();
        let last = spans.iter().map(|pair| pair.1).max().unwrap();
        assert_eq!(last, first, "Group 0 requests during its own install: {spans:?}");
        assert!(
            self.client.requests_sent() > last,
            "the coordinator publishes Ready after install"
        );
    }
}

async fn observe_nodes(
    nodes: &[TestSystemBootstrap],
    counts: &InstallCounts,
    ctx: &MembershipContext,
) -> Vec<tokio::task::JoinHandle<()>> {
    let mut servers = Vec::new();
    for (id, node) in (1u64..).zip(nodes) {
        let router = mgmt::router(AppState::new(node.registry.clone()))
            .layer(from_fn_with_state(counts.clone(), InstallCounts::watch));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        servers.push(tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        }));
        ctx.sysmd()
            .register_kv_server(
                KvServerIdentity {
                    instance_id: id,
                    node_id: Some(id),
                },
                &origin,
                &[0],
                &[],
                "ok",
                "",
            )
            .await
            .unwrap();
    }
    servers
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn group_zero_is_not_queried_between_its_first_and_last_install() {
    let nodes = [
        TestSystemBootstrap::start().await,
        TestSystemBootstrap::start().await,
    ];
    for node in &nodes {
        node.registry.set_port_pool(vec![0]);
    }
    let identity = identity();
    let body = json!({"replica_id":1,"start_election":true,"bootstrap":identity});
    assert_eq!(nodes[0].request("/system/init", &body).await, StatusCode::CREATED);
    let store = nodes[0].registry.get_store(0).unwrap();
    let endpoint = store.listen_addr().unwrap().to_string();
    let origins = nodes.iter().map(|node| node.origin.clone()).collect();
    let kv = Arc::new(PaxosKvClient::new(ClientConfig::new(origins)));
    kv.seed_leader(0, 0, endpoint.clone());
    let counts = InstallCounts {
        client: kv.clone(),
        observed: Arc::default(),
    };
    let ctx = MembershipContext::new(kv.clone(), NodeDirectory::Registered);
    let servers = observe_nodes(&nodes, &counts, &ctx).await;
    seed_singleton(&ctx, &identity, endpoint).await;
    let added = tokio::time::timeout(
        Duration::from_secs(25),
        membership_ops::add_replica(&ctx, 0, 0, 2),
    )
    .await
    .unwrap()
    .unwrap();
    counts.check(2);
    assert_eq!(
        nodes[1]
            .registry
            .get_store(0)
            .unwrap()
            .get_group(0)
            .unwrap()
            .local_replica()
            .id,
        added
    );
    tokio::time::timeout(
        Duration::from_secs(25),
        membership_ops::remove_replica(&ctx, 0, 0, added),
    )
    .await
    .unwrap()
    .unwrap();
    counts.check(2);
    let ready = ctx.membership().read(0, 0).await.unwrap().unwrap();
    assert_eq!(ready.record().members.len(), 1);
    assert_eq!(ready.record().members[0].replica_id, 1);
    assert_eq!(
        ready.record().installation,
        crowdb_protocol::kv_membership::GroupMembershipState::Ready
    );
    for server in servers {
        server.abort();
    }
    for node in &nodes {
        if let Some(store) = node.registry.get_store(0) {
            store.shutdown(Duration::from_secs(2)).await;
        }
    }
}

async fn seed_singleton(
    ctx: &MembershipContext,
    identity: &crowdb_protocol::mgmt::SystemBootstrapIdentity,
    endpoint: String,
) {
    let kv = ctx.kv();
    kv.put(
        0,
        0,
        b"/deployment/cluster",
        &serde_json::to_vec(&json!({"identity":identity})).unwrap(),
        None,
    )
    .await
    .unwrap();
    ctx.sysmd().add_store(0, &[1]).await.unwrap();
    ctx.sysmd().add_group(0, 0).await.unwrap();
    ctx.sysmd()
        .add_replica(&ReplicaValue {
            store_id: 0,
            group_id: 0,
            node_id: 1,
            replica_id: 1,
            role: "leader".into(),
            voting: true,
            endpoint,
        })
        .await
        .unwrap();
}

async fn interrupt_install(
    node: &TestSystemBootstrap,
    signal: Arc<tokio::sync::Notify>,
    stop: Arc<std::sync::atomic::AtomicU64>,
) -> (String, tokio::task::JoinHandle<()>) {
    use axum::response::IntoResponse;
    use std::sync::atomic::Ordering;
    let router = mgmt::router(AppState::new(node.registry.clone())).layer(axum::middleware::from_fn(
        move |req: Request, next: Next| {
            let stop = stop.clone();
            let signal = signal.clone();
            async move {
                let epoch = req
                    .headers()
                    .get("x-crowdb-membership-epoch")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.parse::<u64>().ok());
                if epoch.is_some_and(|v| v != 0 && v == stop.load(Ordering::Acquire)) {
                    signal.notify_one();
                    return StatusCode::CONFLICT.into_response();
                }
                next.run(req).await
            }
        },
    ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (origin, server)
}

/// Group 0 with replica 1 as its only voter, every node registered.
async fn form_one(
    nodes: &[TestSystemBootstrap],
    origins: &[String],
    identity: &crowdb_protocol::mgmt::SystemBootstrapIdentity,
) -> MembershipContext {
    let body = json!({"replica_id":1,"start_election":true,"bootstrap":identity});
    assert_eq!(nodes[0].request("/system/init", &body).await, StatusCode::CREATED);
    let store = nodes[0].registry.get_store(0).unwrap();
    let endpoint = store.listen_addr().unwrap().to_string();
    let kv = Arc::new(PaxosKvClient::new(ClientConfig::new(vec![nodes[0]
        .origin
        .clone()])));
    kv.seed_leader(0, 0, endpoint.clone());
    let ctx = MembershipContext::new(kv.clone(), NodeDirectory::Registered);
    for (id, origin) in (1u64..).zip(origins) {
        ctx.sysmd()
            .register_kv_server(
                KvServerIdentity {
                    instance_id: id,
                    node_id: Some(id),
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
    seed_singleton(&ctx, identity, endpoint).await;
    ctx
}

async fn form_three(
    nodes: &[TestSystemBootstrap],
    origins: &[String],
    identity: &crowdb_protocol::mgmt::SystemBootstrapIdentity,
) -> MembershipContext {
    let ctx = form_one(nodes, origins, identity).await;
    for id in [2, 3] {
        membership_ops::add_replica(&ctx, 0, 0, id).await.unwrap();
    }
    ctx
}

fn installed_epochs(nodes: &[TestSystemBootstrap]) -> Vec<u64> {
    nodes
        .iter()
        .map(|n| {
            n.registry
                .get_store(0)
                .unwrap()
                .get_group(0)
                .unwrap()
                .membership_epoch()
        })
        .collect()
}

/// The first change of a Group 0 that began with one voter. The coordinator
/// stops after that voter installed and before the joining replica did, so
/// neither epoch has a majority. The replicas of the first configuration
/// hold the epoch of its record, so the joining replica reports the epoch
/// before the one to install and the resume completes the install.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resume_split_first_change_of_group_zero() {
    use crowdb_paxos_kv_client::{GetOutcome, ReadMode};
    use crowdb_protocol::kv_membership::GroupMembershipState;
    use membership_ops::resume_system::resume;
    use std::sync::atomic::{AtomicU64, Ordering};
    use tokio::sync::Notify;

    let nodes = [
        TestSystemBootstrap::start().await,
        TestSystemBootstrap::start().await,
    ];
    for node in &nodes {
        node.registry.set_port_pool(vec![0]);
    }
    let identity = identity();
    let reached = Arc::new(Notify::new());
    let stop_epoch = Arc::new(AtomicU64::new(0));
    let mut origins: Vec<_> = nodes.iter().map(|n| n.origin.clone()).collect();
    let (origin, server) = interrupt_install(&nodes[1], reached.clone(), stop_epoch.clone()).await;
    origins[1] = origin;
    let ctx = form_one(&nodes, &origins, &identity).await;
    let kv = ctx.kv();
    kv.put(0, 0, b"witness", b"chosen", None).await.unwrap();
    let read = || kv.get(0, 0, b"witness", ReadMode::Linearizable, None);
    let GetOutcome::Found { revision, value } = read().await.unwrap() else {
        panic!("missing witness")
    };
    // The replica holds the first epoch from its creation.
    assert_eq!(installed_epochs(&nodes[..1]), [1]);
    let epoch = 2;
    stop_epoch.store(epoch, Ordering::Release);
    let failure = tokio::time::timeout(
        Duration::from_secs(40),
        membership_ops::add_replica(&ctx, 0, 0, 2),
    )
    .await
    .unwrap();
    assert!(failure.is_err(), "the interrupted coordinator must exit");
    tokio::time::timeout(Duration::from_secs(1), reached.notified())
        .await
        .unwrap();
    stop_epoch.store(0, Ordering::Release);
    // The joining replica caught up in the epoch of its source.
    assert_eq!(installed_epochs(&nodes), [epoch, epoch - 1]);
    for (id, e, participants) in [
        (identity.cluster_id.as_str(), epoch, &origins[..1]),
        (identity.cluster_id.as_str(), epoch + 1, &origins[..]),
        ("other", epoch, &origins[..]),
    ] {
        assert!(resume(id, e, participants).await.is_err());
        assert_eq!(installed_epochs(&nodes), [epoch, epoch - 1]);
    }
    tokio::time::timeout(
        Duration::from_secs(45),
        resume(&identity.cluster_id, epoch, &origins),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(installed_epochs(&nodes), [epoch; 2]);
    let ready = ctx.membership().read(0, 0).await.unwrap().unwrap();
    assert_eq!(ready.record().epoch, epoch);
    assert_eq!(ready.record().installation, GroupMembershipState::Ready);
    assert_eq!(ready.record().members.len(), 2);
    assert!(matches!(read().await.unwrap(),GetOutcome::Found{value:v,revision:r} if v==value && r==revision));
    resume(&identity.cluster_id, epoch, &origins).await.unwrap();
    assert_eq!(installed_epochs(&nodes), [epoch; 2]);
    server.abort();
    for n in &nodes {
        n.registry
            .get_store(0)
            .unwrap()
            .shutdown(Duration::from_secs(2))
            .await;
    }
}

/// Drop the coordinator after two original voters install; the blocked request
/// never reaches the third. It cannot accidentally finish the change later.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn resume_split_group_zero_preserves_confirmed_values_and_revisions() {
    use crowdb_paxos_kv_client::{GetOutcome, ReadMode};
    use membership_ops::resume_system::resume;
    use std::sync::atomic::{AtomicU64, Ordering};
    use tokio::sync::Notify;

    let nodes = [
        TestSystemBootstrap::start().await,
        TestSystemBootstrap::start().await,
        TestSystemBootstrap::start().await,
        TestSystemBootstrap::start().await,
    ];
    for node in &nodes {
        node.registry.set_port_pool(vec![0]);
    }
    let identity = identity();
    let reached = Arc::new(Notify::new());
    let stop_epoch = Arc::new(AtomicU64::new(0));
    let mut origins: Vec<_> = nodes.iter().map(|n| n.origin.clone()).collect();
    let (origin, server) = interrupt_install(&nodes[2], reached.clone(), stop_epoch.clone()).await;
    origins[2] = origin;
    let ctx = form_three(&nodes, &origins, &identity).await;
    let kv = ctx.kv();
    kv.put(0, 0, b"witness", b"chosen", None).await.unwrap();
    kv.put(0, 0, b"deleted", b"old", None).await.unwrap();
    kv.delete(0, 0, b"deleted", None).await.unwrap();
    let read = || kv.get(0, 0, b"witness", ReadMode::Linearizable, None);
    let GetOutcome::Found { revision, value } = read().await.unwrap() else {
        panic!("missing witness")
    };
    let epoch = ctx.membership().read(0, 0).await.unwrap().unwrap().record().epoch + 1;
    stop_epoch.store(epoch, Ordering::Release);
    let failure = tokio::time::timeout(
        Duration::from_secs(40),
        membership_ops::add_replica(&ctx, 0, 0, 4),
    )
    .await
    .unwrap();
    assert!(failure.is_err(), "the interrupted coordinator must exit");
    tokio::time::timeout(Duration::from_secs(1), reached.notified())
        .await
        .unwrap();
    stop_epoch.store(0, Ordering::Release);
    let epochs = || {
        nodes
            .iter()
            .map(|n| {
                n.registry
                    .get_store(0)
                    .unwrap()
                    .get_group(0)
                    .unwrap()
                    .membership_epoch()
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(epochs(), [epoch, epoch, epoch - 1, epoch - 1]);
    for (id, e, participants) in [
        (identity.cluster_id.as_str(), epoch, &origins[..1]),
        (identity.cluster_id.as_str(), epoch + 1, &origins[..]),
        ("other", epoch, &origins[..]),
    ] {
        assert!(resume(id, e, participants).await.is_err());
        assert_eq!(epochs(), [epoch, epoch, epoch - 1, epoch - 1]);
    }
    tokio::time::timeout(
        Duration::from_secs(45),
        resume(&identity.cluster_id, epoch, &origins),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(epochs(), [epoch; 4]);
    let ready = ctx.membership().read(0, 0).await.unwrap().unwrap();
    assert_eq!(ready.record().epoch, epoch);
    assert_eq!(
        ready.record().installation,
        crowdb_protocol::kv_membership::GroupMembershipState::Ready
    );
    assert!(matches!(read().await.unwrap(),GetOutcome::Found{value:v,revision:r} if v==value && r==revision));
    assert!(matches!(
        kv.get(0, 0, b"deleted", ReadMode::Linearizable, None)
            .await
            .unwrap(),
        GetOutcome::NotFound
    ));
    resume(&identity.cluster_id, epoch, &origins).await.unwrap();
    assert_eq!(epochs(), [epoch; 4]);
    server.abort();
    for n in &nodes {
        n.registry
            .get_store(0)
            .unwrap()
            .shutdown(Duration::from_secs(2))
            .await;
    }
}
