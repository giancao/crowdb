// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::{
    context_through, control_until, group_zero_leader, index_of, request, setup, wait_for_registrations,
};
use crowdb_common::config::BaseConfig;
use crowdb_console_shared::clients::http::ServerClient;
use crowdb_paxos_kv::common::config::PaxosKvConfig;
use crowdb_paxos_kv_client::{
    membership_ops::submission, ClientConfig, GetOutcome, PaxosKvClient, ReadMode, ServiceRegistryClient,
};
use crowdb_protocol::kv_membership::{GroupOperationKind, GroupOperationState};
use reqwest::Method;
use serde_json::json;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

#[tokio::test]
#[ignore = "requires three KV voters with production election and registration timing"]
async fn group_zero_recovers_and_expires_the_frozen_leader() {
    let (http, base, ips) = setup(3);
    let servers: Vec<_> = ips
        .iter()
        .map(|ip| ServerClient::new(format!("http://{ip}:7000")).unwrap())
        .collect();
    for index in 0..3 {
        let config = crate::common::control::node("kv-read-timing", index).await;
        let mut config: PaxosKvConfig = serde_json::from_value(config).unwrap();
        config.fill_skip_defaults();
        let e = config.election;
        assert_eq!(
            (
                e.heartbeat_interval_ms,
                e.election_min_ms,
                e.election_max_ms,
                e.lease_duration_ms
            ),
            (150, 1000, 2000, 3000)
        );
        assert_eq!(
            (
                config.server.keepalive_interval_secs,
                config.server.keepalive_ttl_secs
            ),
            (10, 20)
        );
    }
    let leader = group_zero_leader(&servers).await;
    let survivors: Vec<_> = (1..=3).filter(|id| *id != leader).collect();
    let ctx = context_through(&ips, &survivors);
    let ops = ctx.membership_ops();
    wait_for_registrations(&ops, &[1, 2, 3], true).await;
    request(
        &http,
        &base,
        Method::POST,
        "/api/stores",
        json!({"store_id":7,"nodes":[1,2,3]}),
        201,
    )
    .await;
    request(
        &http,
        &base,
        Method::POST,
        "/api/stores/7/groups",
        json!({"group_id":70,"replica_id":1,"nodes":[survivors[0]]}),
        201,
    )
    .await;
    let kv = Arc::new(PaxosKvClient::new(ClientConfig::new(
        survivors
            .iter()
            .map(|n| format!("http://{}:7000", ips[index_of(*n)]))
            .collect(),
    )));
    let registry = ServiceRegistryClient::from_shared(kv.clone());
    let rows = registry.read_all_kv_server_instances().await.unwrap();
    assert!(rows.len() >= 3 && rows.iter().all(|(_, row)| row.ttl_ms == 20_000));
    let written = kv.put(0, 0, b"/test/failover", b"confirmed", None).await.unwrap();
    let started = Instant::now();
    control_until("pause", leader, "paused").await;
    let remaining: Vec<_> = survivors.iter().map(|n| servers[index_of(*n)].clone()).collect();
    let next = survivors[index_of(group_zero_leader(&remaining).await)];
    let elected = started.elapsed();
    let read = kv
        .get(0, 0, b"/test/failover", ReadMode::Linearizable, None)
        .await
        .unwrap();
    assert!(
        matches!(read, GetOutcome::Found { revision, value } if revision == written.revision && value.as_ref() == b"confirmed")
    );
    let readable = started.elapsed();
    wait_for_registrations(&ops, &[leader], false).await;
    let expired = started.elapsed();
    let submitted = submission::submit(&ops, 7, 70, GroupOperationKind::AddReplica { node_id: leader })
        .await
        .unwrap();
    let ended = tokio::time::timeout(
        Duration::from_secs(12),
        submission::follow(&ops, 7, 70, submitted.id, Duration::from_millis(100), |_| {}),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(ended.state, GroupOperationState::Failed, "{ended:?}");
    assert!(
        ended
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("live kv-server for node"),
        "{ended:?}"
    );
    eprintln!("old_leader={leader} new_leader={next} election_ms={} readable_ms={} registration_expired_ms={} operation={} state={:?}",
        elected.as_millis(), readable.as_millis(), expired.as_millis(), ended.id, ended.state);
    control_until("unpause", leader, "running").await;
}
