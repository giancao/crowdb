// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use std::collections::HashSet;

use crowdb_paxos_kv_client::new_client_id;

/// A server answers a `(client_id, seq)` it has seen without writing, so
/// two sessions of one process must not draw one id, however close
/// together they are opened. The clock alone repeats under this load.
#[test]
fn sessions_opened_together_draw_different_client_ids() {
    let threads: Vec<_> = (0..8)
        .map(|_| std::thread::spawn(|| (0..50_000).map(|_| new_client_id()).collect::<Vec<_>>()))
        .collect();
    let mut seen = HashSet::new();
    for thread in threads {
        for id in thread.join().unwrap() {
            assert_ne!(id, 0);
            assert!(seen.insert(id), "client id {id} was drawn twice");
        }
    }
    assert_eq!(seen.len(), 400_000);
}
