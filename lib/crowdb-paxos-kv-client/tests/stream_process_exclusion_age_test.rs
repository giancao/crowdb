// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! A process that named a shorter write request age waits that long. The age
//! is one value of the whole process, so this file holds a single test.

#[path = "common/stream_lease.rs"]
mod fixture;

use crowdb_paxos_kv_client::StreamProcessLeaseClient;
use crowdb_protocol::{
    chunk_stream::StreamPurpose,
    timing::{set_write_request_age_ms, MAX_WRITE_CLOCK_SKEW_MS},
};
use fixture::TestStreamLeaseKv;

#[tokio::test]
async fn exclusion_is_confirmed_after_the_age_the_process_named() {
    set_write_request_age_ms(5_000).unwrap();
    let fixture = TestStreamLeaseKv::start().await;
    let client = StreamProcessLeaseClient::new(fixture.kv.clone());
    let lease = client
        .claim(StreamPurpose::Wal, 7, [1; 16], None, 1_000, 100_000)
        .await
        .unwrap();
    let safe = lease.expires_at_ms + MAX_WRITE_CLOCK_SKEW_MS + 5_000;
    assert_eq!(
        client.confirm_exclusion(lease.identity, safe - 1).await.unwrap(),
        None
    );
    assert_eq!(
        client.confirm_exclusion(lease.identity, safe).await.unwrap(),
        Some(safe)
    );
}
