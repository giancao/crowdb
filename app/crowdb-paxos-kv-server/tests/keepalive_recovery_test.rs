// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use axum::{extract::State, routing::get, Json, Router};
use crowdb_paxos_kv::cluster::{
    group::PxGroup, PaxosKvServer, PxKvStore, PxLocalReplica, PxLocalReplicaRole,
};
use crowdb_paxos_kv::common::config::PaxosKvConfig;
use crowdb_paxos_kv_client::{ClientConfig, GetOutcome, PaxosKvClient, ReadMode};
use crowdb_paxos_kv_server::{
    background::keepalive::{KeepAliveLoop, KeepAliveTiming},
    store_registry::PaxosKvStoreRegistry,
};
use crowdb_protocol::common::KvServerIdentity;
use std::{sync::Arc, time::Duration};

struct TestDelayedTopology {
    store: Arc<PxKvStore>,
    first: std::sync::atomic::AtomicBool,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

async fn delayed_topology(State(state): State<Arc<TestDelayedTopology>>) -> Json<serde_json::Value> {
    if state.first.swap(false, std::sync::atomic::Ordering::AcqRel) {
        state.entered.notify_one();
        state.release.notified().await;
    }
    Json(serde_json::json!({"stores": [state.store.status()]}))
}

/// A heartbeat every `interval_secs`, retried after a second, live for five
/// seconds longer; the groups of these tests elect a leader within a second.
fn timing(interval_secs: u64) -> KeepAliveTiming {
    KeepAliveTiming::new(
        Duration::from_secs(interval_secs),
        Duration::from_secs(1),
        Duration::from_secs(interval_secs + 5),
        Duration::from_secs(1),
    )
    .unwrap()
}

#[tokio::test]
async fn slow_registration_does_not_add_its_latency_to_the_first_heartbeat_interval() {
    let store = Arc::new(PxKvStore::new(0, "127.0.0.1:0".parse().unwrap()));
    store.add_group(PxGroup::new(
        0,
        PxLocalReplica::new(1, PxLocalReplicaRole::Leader),
    ));
    store.start().await.unwrap();
    let registry = Arc::new(PaxosKvStoreRegistry::with_config(PaxosKvConfig::for_tests()));
    registry.add_store(0, &store);
    let delay = Arc::new(TestDelayedTopology {
        store: store.clone(),
        first: std::sync::atomic::AtomicBool::new(true),
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let management = format!("http://{}", listener.local_addr().unwrap());
    let router = Router::new()
        .route("/topology", get(delayed_topology))
        .with_state(delay.clone());
    let http = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let keepalive = KeepAliveLoop::spawn(
        registry,
        KvServerIdentity {
            instance_id: 7,
            node_id: Some(1),
        },
        management.clone(),
        &store.listen_addr().unwrap().to_string(),
        vec![management],
        String::new(),
        timing(1),
    );
    tokio::time::timeout(Duration::from_secs(1), delay.entered.notified())
        .await
        .unwrap();
    // Inject discovery latency after register() has stamped its first value.
    tokio::time::sleep(Duration::from_millis(900)).await;
    delay.release.notify_one();
    let client = PaxosKvClient::new(ClientConfig::new(Vec::new()));
    client.seed_leader(0, 0, store.listen_addr().unwrap().to_string());
    let observations = crowdb_paxos_kv_client::ServiceRegistryClient::new(client);
    let initial = tokio::time::timeout(Duration::from_millis(250), async {
        loop {
            if let Some(value) = observations.read_instance("kv-server", 7).await.unwrap() {
                break value.last_heartbeat_ms;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_millis(750), async {
        loop {
            let current = observations.read_instance("kv-server", 7).await.unwrap().unwrap();
            if current.last_heartbeat_ms > initial {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("registration latency must not postpone the next heartbeat beyond its original cadence");
    keepalive.stop().await;
    http.abort();
    store.shutdown(Duration::from_secs(1)).await;
}

#[tokio::test]
async fn a_recovered_singleton_registers_its_current_address_with_unreachable_retained_seeds() {
    async fn topology(State(store): State<Arc<PxKvStore>>) -> Json<serde_json::Value> {
        Json(serde_json::json!({"stores": [store.status()]}))
    }
    let store = Arc::new(PxKvStore::new(0, "127.0.0.1:0".parse().unwrap()));
    store.add_group(PxGroup::new(
        0,
        PxLocalReplica::new(1, PxLocalReplicaRole::Leader),
    ));
    store.start().await.unwrap();
    let registry = Arc::new(PaxosKvStoreRegistry::with_config(PaxosKvConfig::for_tests()));
    registry.add_store(0, &store);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let current = format!("http://{}", listener.local_addr().unwrap());
    let router = Router::new()
        .route("/topology", get(topology))
        .with_state(store.clone());
    let http = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let keepalive = KeepAliveLoop::spawn(
        registry,
        KvServerIdentity {
            instance_id: 7,
            node_id: Some(1),
        },
        current.clone(),
        "192.0.2.1:10100",
        vec!["http://127.0.0.1:1".into()],
        String::new(),
        timing(1),
    );
    let client = PaxosKvClient::new(ClientConfig::new(vec![current.clone()]));
    client.seed_leader(0, 0, store.listen_addr().unwrap().to_string());
    let value = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let GetOutcome::Found { value, .. } = client
                .get(0, 0, b"/srv/kv-server/7", ReadMode::Linearizable, None)
                .await
                .unwrap()
            {
                break serde_json::from_slice::<serde_json::Value>(&value).unwrap();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("local authority must publish the current registration without a reachable old seed");
    assert_eq!(value["rpc_endpoint"], current);
    assert_eq!(value["extra"]["kv_server"]["node_id"], 1);
    keepalive.stop().await;
    http.abort();
    store.shutdown(Duration::from_secs(1)).await;
}

#[tokio::test]
async fn a_heartbeat_missed_while_registered_is_retried_well_before_the_next_interval() {
    async fn topology(State(store): State<Arc<PxKvStore>>) -> Json<serde_json::Value> {
        Json(serde_json::json!({"stores": [store.status()]}))
    }
    fn unix_ms() -> u64 {
        u64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap()
    }
    const INTERVAL_SECS: u64 = 6;
    let store = Arc::new(PxKvStore::new(0, "127.0.0.1:0".parse().unwrap()));
    store.add_group(PxGroup::new(
        0,
        PxLocalReplica::new(1, PxLocalReplicaRole::Leader),
    ));
    store.start().await.unwrap();
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("keepalive-missed-heartbeat");
    let mut config = PaxosKvConfig::for_tests();
    config.config_root = root.path().to_path_buf();
    let registry = Arc::new(PaxosKvStoreRegistry::with_config(config));
    registry.add_store(0, &store);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let management = format!("http://{}", listener.local_addr().unwrap());
    let router = Router::new()
        .route("/topology", get(topology))
        .with_state(store.clone());
    let http = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let keepalive = KeepAliveLoop::spawn(
        registry,
        KvServerIdentity {
            instance_id: 7,
            node_id: Some(1),
        },
        management.clone(),
        &store.listen_addr().unwrap().to_string(),
        Vec::new(),
        String::new(),
        timing(INTERVAL_SECS),
    );
    let client = PaxosKvClient::new(ClientConfig::new(Vec::new()));
    client.seed_leader(0, 0, store.listen_addr().unwrap().to_string());
    let observations = crowdb_paxos_kv_client::ServiceRegistryClient::new(client);
    let registered = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Some(value) = observations.read_instance("kv-server", 7).await.unwrap() {
                break value.last_heartbeat_ms;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    // Discovery hints that resolve nowhere make the first regular heartbeat miss.
    let hints = root.path().join("group0-discovery.json");
    std::fs::write(&hints, br#"{"management_seeds":["http://127.0.0.1:1"]}"#).unwrap();
    let missed = registered + INTERVAL_SECS * 1000 + 300;
    tokio::time::sleep(Duration::from_millis(missed.saturating_sub(unix_ms()))).await;
    std::fs::write(
        &hints,
        serde_json::to_vec(&serde_json::json!({"management_seeds": [management]})).unwrap(),
    )
    .unwrap();
    // The next regular heartbeat is a whole interval after the missed one.
    let before_next_interval = registered + 2 * INTERVAL_SECS * 1000 - 1500;
    tokio::time::timeout(
        Duration::from_millis(before_next_interval.saturating_sub(unix_ms())),
        async {
            loop {
                let current = observations.read_instance("kv-server", 7).await.unwrap().unwrap();
                if current.last_heartbeat_ms > registered {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await
    .expect("a missed heartbeat must be retried before the registration can expire");
    keepalive.stop().await;
    http.abort();
    store.shutdown(Duration::from_secs(1)).await;
}

#[test]
fn a_ttl_that_a_heartbeat_missed_during_an_election_outlives_is_refused() {
    let seconds = Duration::from_secs;
    // The default election: a three-second lease and a timeout of up to two.
    let election = seconds(5);
    assert!(KeepAliveTiming::new(seconds(10), seconds(1), seconds(20), election).is_ok());
    assert!(KeepAliveTiming::new(seconds(2), seconds(1), seconds(10), election).is_ok());
    assert!(KeepAliveTiming::new(seconds(10), seconds(1), seconds(15), election).is_err());
    assert!(KeepAliveTiming::new(seconds(2), seconds(1), seconds(6), election).is_err());
    assert!(KeepAliveTiming::new(seconds(2), seconds(1), seconds(8), election).is_err());
    assert!(KeepAliveTiming::new(seconds(10), seconds(1), seconds(11), seconds(0)).is_err());
    assert!(KeepAliveTiming::new(seconds(0), seconds(1), seconds(20), election).is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_cancels_in_flight_initial_registration_without_waiting_for_unreachable_group0() {
    let store = Arc::new(PxKvStore::new(0, "127.0.0.1:0".parse().unwrap()));
    store.add_group(PxGroup::new(
        0,
        PxLocalReplica::new(1, PxLocalReplicaRole::Follower),
    ));
    store.start().await.unwrap();
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("keepalive-stop-fast");
    let mut config = PaxosKvConfig::for_tests();
    config.config_root = root.path().to_path_buf();
    let registry = Arc::new(PaxosKvStoreRegistry::with_config(config));
    registry.add_store(0, &store);
    let keepalive = KeepAliveLoop::spawn(
        registry,
        KvServerIdentity {
            instance_id: 9,
            node_id: Some(1),
        },
        "http://127.0.0.1:1".into(),
        &store.listen_addr().unwrap().to_string(),
        vec!["http://127.0.0.1:1".into()],
        String::new(),
        timing(6),
    );
    tokio::time::sleep(Duration::from_millis(50)).await;
    tokio::time::timeout(Duration::from_millis(500), keepalive.stop())
        .await
        .expect("keep-alive stop must cancel an in-flight registration against unreachable Group 0");
    store.shutdown(Duration::from_secs(1)).await;
}
