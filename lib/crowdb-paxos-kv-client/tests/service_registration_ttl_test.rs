// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#[allow(dead_code)]
#[path = "common/storage.rs"]
mod storage;
use crowdb_paxos_kv_client::{Error, ServiceRegistryClient};
use crowdb_protocol::key::InstanceKey;
use std::time::Duration;
use storage::TestStorage;

/// A registration carries the TTL of its writer, and a reader judges every
/// registration by the TTL it carries: two instances of one service with
/// different TTLs expire at different times, without any reader setting.
#[tokio::test]
async fn a_reader_judges_each_registration_by_its_own_ttl() {
    let fixture = TestStorage::start().await;
    let reader = ServiceRegistryClient::from_shared(fixture.hardware.shared_kv());
    let long = reader.clone().with_registration_ttl(Duration::from_secs(60));
    let short = reader.clone().with_registration_ttl(Duration::from_millis(100));
    long.register_chunkdb(1, "http://127.0.0.1:1").await.unwrap();
    short.register_chunkdb(2, "http://127.0.0.1:2").await.unwrap();
    let written = reader.read_all_instance_observations("chunkdb").await.unwrap();
    let ttls: Vec<(u64, u64)> = written.iter().map(|(id, value)| (*id, value.ttl_ms)).collect();
    assert_eq!(ttls, vec![(1, 60_000), (2, 100)]);

    tokio::time::sleep(Duration::from_millis(300)).await;
    let live: Vec<u64> = reader
        .read_all_instances("chunkdb")
        .await
        .unwrap()
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    assert_eq!(live, vec![1], "only the registration within its own TTL is live");
    // The expired registration is still recorded: expiry is not deletion.
    assert_eq!(
        reader
            .read_all_instance_observations("chunkdb")
            .await
            .unwrap()
            .len(),
        2
    );
}

/// A registration without a TTL is malformed. No default is read into it.
#[tokio::test]
async fn a_registration_without_a_ttl_is_not_decoded() {
    let fixture = TestStorage::start().await;
    let reader = ServiceRegistryClient::from_shared(fixture.hardware.shared_kv());
    let key = InstanceKey {
        service: "chunkdb".into(),
        instance_id: 3,
    }
    .to_path();
    let record =
        br#"{"instance_id":3,"rpc_endpoint":"http://127.0.0.1:3","last_heartbeat_ms":1,"extra":null}"#;
    reader.kv().put(0, 0, key.as_bytes(), record, None).await.unwrap();
    assert!(matches!(
        reader.read_all_instances("chunkdb").await,
        Err(Error::SysdataDecode { .. })
    ));
}
