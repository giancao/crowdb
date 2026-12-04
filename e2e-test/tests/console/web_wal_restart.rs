// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

mod http;
mod recovery;
mod state;
mod wal;

use crowdb_protocol::port::ports::WEB_BASE;
use recovery::{restart_recovery, GroupSpec, REPLAY_PUTS};
use std::path::PathBuf;
use std::time::{Duration, Instant};
use wal::*;

/// The fixture admitted every node and formed Group 0 on all but the last, whose Web console answers.
struct Cluster {
    base: String,
    client: reqwest::Client,
    dir: PathBuf,
    wal_dirs: Vec<PathBuf>,
}

fn setup_cluster() -> Cluster {
    let ips: Vec<String> = serde_json::from_str(&std::env::var("CROWDB_E2E_RPC").unwrap()).unwrap();
    let dir = PathBuf::from(std::env::var("CROWDB_E2E_ARTIFACTS").unwrap());
    let mounts: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.join("mounts.json")).unwrap()).unwrap();
    let count = ips.len() - 1;
    let wal_dirs = mounts["host_data"].as_array().unwrap()[..count]
        .iter()
        .enumerate()
        .map(|(index, data)| super::web_voters::kv_root(data.as_str().unwrap(), index + 1).join("waldata"))
        .collect();
    Cluster {
        base: format!("http://{}:{WEB_BASE}", ips[count]),
        client: reqwest::Client::new(),
        dir,
        wal_dirs,
    }
}

impl Cluster {
    fn node_wal_dir(&self, node_id: u64) -> PathBuf {
        self.wal_dirs[usize::try_from(node_id - 1).unwrap()].clone()
    }

    // Each node runs its KV server under a monitor, which acts on it only while Group 0 answers: the
    // fixture stops and starts the nodes themselves.
    async fn stop_all(&self) {
        crate::common::control::node("stop-voters", 0).await;
    }

    async fn restart_all(&self) {
        crate::common::control::node("start-voters", 0).await;
    }

    async fn verify_wal_for_nodes(
        &self,
        label: &str,
        store_id: u64,
        group_id: u64,
        nodes: &[u64],
    ) -> Vec<WalSummary> {
        let mut summaries = Vec::new();
        for node_id in nodes {
            let wal_dir = self.node_wal_dir(*node_id);
            let records = read_wal_records(&wal_dir, store_id, group_id).await;
            let summary = summarize_wal(&records);
            print_wal_summary(
                &format!("{label} node={node_id} store={store_id} group={group_id}"),
                &summary,
            );
            summaries.push(summary);
        }
        summaries
    }

    /// Wait until all nodes in a group have converged to the same WAL
    /// `max_slot`. This prevents a lagging follower from catching up
    /// between the pre-restart WAL snapshot and `stop_all`, which would
    /// cause a false "WAL changed after stop" assertion.
    async fn wait_for_wal_convergence(&self, store_id: u64, group_id: u64, nodes: &[u64], timeout: Duration) {
        let deadline = Instant::now() + timeout;
        loop {
            let summaries = self
                .verify_wal_for_nodes("convergence", store_id, group_id, nodes)
                .await;
            let max_slots: Vec<u64> = summaries.iter().map(|s| s.max_slot).collect();
            let min = *max_slots.iter().min().unwrap_or(&0);
            let max = *max_slots.iter().max().unwrap_or(&0);
            if min == max && min > 0 {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "WAL did not converge for store {store_id} group {group_id} \
                 within {timeout:?}: slots={max_slots:?}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

#[tokio::test]
#[ignore = "requires separately owned release KV containers"]
async fn restart_1node_1group() {
    restart_recovery(
        "restart-1n-1g",
        &[GroupSpec {
            store_id: 10,
            group_id: 1,
            replica_id: 1000,
            nodes: vec![1],
            n_puts: REPLAY_PUTS,
            deleted_keys: vec![1, 10, 20, 30, 40, 50],
        }],
    )
    .await;
}

#[tokio::test]
#[ignore = "requires separately owned release KV containers"]
async fn restart_3node_1group() {
    let group = GroupSpec {
        store_id: 10,
        group_id: 1,
        replica_id: 1000,
        nodes: vec![1, 2, 3],
        n_puts: REPLAY_PUTS,
        deleted_keys: vec![1, 10, 20, 30, 40, 50],
    };
    restart_recovery("restart-3n-1g", std::slice::from_ref(&group)).await;
    let cluster = setup_cluster();
    let (sid, gid) = (group.store_id, group.group_id);
    // Kill every node immediately after a put and a delete have been
    // acknowledged. There is no flush or convergence wait before the signal.
    http::kv_put(&cluster.client, &cluster.base, sid, gid, "k1", "new").await;
    http::kv_delete(&cluster.client, &cluster.base, sid, gid, "k2").await;
    assert_eq!(crate::common::control::node("kill-voters", 0).await["nodes"], 3);
    cluster.restart_all().await;
    let mut expected = group.expected();
    expected.insert("k1".into(), Some("new".into()));
    expected.insert("k2".into(), None);
    http::wait_for_group_leader(
        &cluster.client,
        &cluster.base,
        sid,
        gid,
        3,
        super::web_voters::RECOVERY,
    )
    .await;
    state::wait_for_kv_state(
        &cluster.client,
        &cluster.base,
        sid,
        gid,
        &expected,
        super::web_voters::RECOVERY,
    )
    .await;
}

#[tokio::test]
#[ignore = "requires separately owned release KV containers"]
async fn restart_5node_1group() {
    restart_recovery(
        "restart-5n-1g",
        &[GroupSpec {
            store_id: 10,
            group_id: 1,
            replica_id: 1000,
            nodes: vec![1, 2, 3, 4, 5],
            n_puts: REPLAY_PUTS,
            deleted_keys: vec![1, 5, 10, 20, 30, 40],
        }],
    )
    .await;
}

#[tokio::test]
#[ignore = "requires separately owned release KV containers"]
async fn restart_5node_2group() {
    restart_recovery(
        "restart-5n-2g",
        &[
            GroupSpec {
                store_id: 11,
                group_id: 1,
                replica_id: 1000,
                nodes: vec![1, 2, 3, 4, 5],
                n_puts: REPLAY_PUTS,
                deleted_keys: vec![1, 5, 10, 20, 30, 40],
            },
            GroupSpec {
                store_id: 11,
                group_id: 2,
                replica_id: 2000,
                nodes: vec![1, 2, 3],
                n_puts: REPLAY_PUTS,
                deleted_keys: vec![2, 8, 15, 22],
            },
        ],
    )
    .await;
}

#[tokio::test]
#[ignore = "requires separately owned release KV containers"]
async fn restart_6node_2group_overlap() {
    restart_recovery(
        "restart-6n-2g-overlap",
        &[
            GroupSpec {
                store_id: 11,
                group_id: 1,
                replica_id: 1000,
                nodes: vec![1, 2, 3, 4, 5],
                n_puts: REPLAY_PUTS,
                deleted_keys: vec![1, 10, 15, 20, 25],
            },
            GroupSpec {
                store_id: 11,
                group_id: 2,
                replica_id: 2000,
                nodes: vec![2, 5, 6],
                n_puts: REPLAY_PUTS,
                deleted_keys: vec![2, 10, 15, 25],
            },
        ],
    )
    .await;
}
