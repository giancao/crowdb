// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! One dial per peer endpoint at a time.

use std::time::Duration;

use crowdb_paxos_kv::rpc::PeerDials;

#[tokio::test]
async fn a_call_that_arrives_during_a_dial_waits_for_it_and_another_endpoint_dials_at_once() {
    let dials = PeerDials::default();
    let first = dials.begin("10.0.0.1:7000").expect("the first call dials");
    let mut signal = dials
        .begin("10.0.0.1:7000")
        .err()
        .expect("the second call waits for the first");
    let other = dials
        .begin("10.0.0.2:7000")
        .expect("another endpoint is not held up");

    let waiter = tokio::spawn(async move {
        let _ = signal.changed().await;
    });
    tokio::task::yield_now().await;
    assert!(!waiter.is_finished());
    drop(first);
    tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .expect("the waiting call goes on once the dial ends")
        .unwrap();

    // The endpoint is free again, so the next call that finds no connection dials.
    assert!(dials.begin("10.0.0.1:7000").is_ok());
    assert!(dials.begin("10.0.0.2:7000").is_err());
    drop(other);
    assert!(dials.begin("10.0.0.2:7000").is_ok());
}

#[tokio::test]
async fn a_signal_taken_just_before_the_dial_ends_still_completes() {
    let dials = PeerDials::default();
    let first = dials.begin("peer").expect("the first call dials");
    let mut late = dials.begin("peer").err().expect("the second call waits");
    drop(first);
    // The dial ended before this call started to wait: it must not wait for
    // a wakeup that has already happened.
    let ended = tokio::time::timeout(Duration::from_secs(5), late.changed()).await;
    assert!(ended.expect("the wait ends").is_err());
}
