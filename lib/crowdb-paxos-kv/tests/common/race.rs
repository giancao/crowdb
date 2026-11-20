// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Two operations that race once per round.

use std::sync::atomic::{AtomicU64, Ordering};

/// Run `first(round)` and `second(round)` on two threads for every round in
/// `1..=rounds`, and return what they returned, by round. Both threads spin
/// until a round is released, so its two operations overlap as closely as
/// two threads can make them; `settled(round)` runs after both returned,
/// before the next round is released.
pub fn race_in_rounds<A: Send, B: Send>(
    rounds: u64,
    first: impl Fn(u64) -> A + Sync,
    second: impl Fn(u64) -> B + Sync,
    mut settled: impl FnMut(u64),
) -> (Vec<A>, Vec<B>) {
    let released = AtomicU64::new(0);
    let returned = [AtomicU64::new(0), AtomicU64::new(0)];
    std::thread::scope(|scope| {
        let first = scope.spawn(|| run(rounds, &released, &returned[0], &first));
        let second = scope.spawn(|| run(rounds, &released, &returned[1], &second));
        for round in 1..=rounds {
            released.store(round, Ordering::Release);
            while returned
                .iter()
                .any(|returned| returned.load(Ordering::Acquire) < round)
            {
                std::hint::spin_loop();
            }
            settled(round);
        }
        (first.join().unwrap(), second.join().unwrap())
    })
}

fn run<T>(rounds: u64, released: &AtomicU64, returned: &AtomicU64, operation: impl Fn(u64) -> T) -> Vec<T> {
    (1..=rounds)
        .map(|round| {
            while released.load(Ordering::Acquire) < round {
                std::hint::spin_loop();
            }
            let result = operation(round);
            returned.store(round, Ordering::Release);
            result
        })
        .collect()
}
