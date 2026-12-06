// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Once the members of a group have installed a membership epoch, the
//! change is only completed. The writes to Group 0 that complete it are
//! repeated until Group 0 accepts them: when the group that changed is
//! Group 0 itself, it has no leader until it has elected one in the new
//! epoch, and how long that takes is not the coordinator's to decide.

use crowdb_console_shared::error::Error;
use crowdb_console_shared::ops::kv_logical::group_zero_write_for_tests;
use crowdb_paxos_kv_client::Error as Kv;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

/// A write that fails `failures` times with what `error` makes, then
/// returns the number of the attempt that went through.
async fn write_after(failures: u32, error: impl Fn() -> Kv) -> (Result<u32, Error>, u32, Duration) {
    let attempts = AtomicU32::new(0);
    let started = tokio::time::Instant::now();
    let outcome = group_zero_write_for_tests(|| async {
        let attempt = attempts.fetch_add(1, Ordering::SeqCst) + 1;
        if attempt <= failures {
            Err(Error::KvClient(error()))
        } else {
            Ok(attempt)
        }
    })
    .await;
    (outcome, attempts.load(Ordering::SeqCst), started.elapsed())
}

fn no_leader() -> Kv {
    Kv::NoLeader {
        store_id: 0,
        group_id: 0,
    }
}

#[tokio::test(start_paused = true)]
async fn a_write_without_a_leader_is_repeated_at_doubling_intervals() {
    let (outcome, attempts, waited) = write_after(4, no_leader).await;
    assert_eq!(outcome.unwrap(), 5);
    assert_eq!(attempts, 5);
    // 200, 400, 800 and 1600 ms.
    assert_eq!(waited, Duration::from_millis(3000));

    // What the Group 0 client reports when its own retries ran out.
    let exhausted = || Kv::RetriesExhausted {
        attempts: 11,
        last: "not leader".into(),
    };
    let (outcome, attempts, _) = write_after(2, exhausted).await;
    assert_eq!(outcome.unwrap(), 3);
    assert_eq!(attempts, 3);
}

#[tokio::test(start_paused = true)]
async fn the_interval_stops_growing_at_five_minutes_and_the_write_goes_on() {
    let failures = 20;
    let (outcome, attempts, waited) = write_after(failures, no_leader).await;
    assert_eq!(outcome.unwrap(), failures + 1);
    assert_eq!(attempts, failures + 1);
    let longest = Duration::from_secs(5 * 60);
    let intervals: Vec<Duration> = (0..failures)
        .map(|doubling| (Duration::from_millis(200) * 2u32.pow(doubling)).min(longest))
        .collect();
    assert_eq!(waited, intervals.iter().sum::<Duration>());
    // The interval reaches its limit after eleven doublings and stays there.
    assert!(intervals[10] < longest);
    assert!(intervals[11..].iter().all(|interval| *interval == longest));
}

#[tokio::test(start_paused = true)]
async fn a_decision_about_the_record_is_returned_at_once() {
    let conflict = || Kv::MembershipConflict {
        store_id: 0,
        group_id: 0,
        expected_epoch: 3,
    };
    let (outcome, attempts, waited) = write_after(1, conflict).await;
    assert!(matches!(
        outcome,
        Err(Error::KvClient(Kv::MembershipConflict { .. }))
    ));
    assert_eq!(attempts, 1);
    assert_eq!(waited, Duration::ZERO);
}
