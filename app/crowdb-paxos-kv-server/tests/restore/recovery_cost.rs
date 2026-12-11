// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::voters::{config, copy, elect, open, put, voters, WAIT};
use crowdb_paxos_kv::cluster::{
    group_operations::{KvGroupOperations, KvReadConsistency},
    PxKvStore,
};
use std::{
    fs,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};

async fn seed(root: &Path, covered: u64, suffix: u64) {
    let stores = voters(root).await;
    elect(&stores[0].get_group(1).unwrap()).await;
    for slot in 1..=covered + suffix {
        let value: &[u8] = if slot <= covered { b"oldvalue" } else { b"newvalue" };
        assert_eq!(put(&stores[0], b"witness", value).await.unwrap(), slot);
        if (slot <= covered && slot % 2 == 0) || slot == covered + suffix {
            for store in &stores {
                let group = store.get_group(1).unwrap();
                let local = group.local_replica();
                tokio::time::timeout(WAIT, local.await_apply_fence(slot))
                    .await
                    .unwrap();
                local.wal().unwrap().seal_all().await.unwrap();
                if slot == covered {
                    assert_eq!(group.persist_on_request().await.unwrap(), covered);
                }
            }
        }
    }
    for store in stores {
        let group = store.get_group(1).unwrap();
        assert_eq!(group.local_replica().learner.engine().resume_from_slot(), covered);
    }
    fs::write(root.join("sealed"), []).unwrap();
    // The parent makes independent copies of the same sealed journals. Leave
    // these Trees at the selected root instead of checkpointing during shutdown.
    std::process::exit(0);
}

async fn read(store: &Arc<PxKvStore>, slot: u64, value: &[u8]) {
    let kv = KvGroupOperations::new(store.get_group(1).unwrap(), 1 << 20);
    let result = kv
        .get(b"witness", KvReadConsistency::MinAppliedSlot(slot))
        .await
        .unwrap();
    assert_eq!(result.revision, slot);
    assert_eq!(result.value.unwrap().as_ref(), value);
}

async fn cold(root: &Path, covered: u64) {
    let mut cfg = config(root, 1);
    cfg.election.election_driver_disabled = true;
    let started = Instant::now();
    let store = open(cfg).await;
    read(&store, covered, b"oldvalue").await;
    let elapsed = started.elapsed();
    assert_eq!(
        store.get_group(1).unwrap().local_replica().contiguous_applied(),
        covered
    );
    let status = fs::read_to_string("/proc/self/status").unwrap();
    let rss = status
        .lines()
        .find_map(|l| l.strip_prefix("VmHWM:"))
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap();
    eprintln!("cold_us={} peak_rss_kib={rss}", elapsed.as_micros());
}

async fn recover(root: &Path, covered: u64, suffix: u64) {
    let first = open(config(root, 1)).await;
    let group = first.get_group(1).unwrap();
    let local = group.local_replica();
    assert_eq!(local.contiguous_applied(), covered);
    assert!(!local.is_leader());

    // Once two listeners are online a voter may prove slots before the
    // election finishes. Measure the first fenced read, including peer startup.
    fs::write(root.join("proof-begin"), []).unwrap();
    let started = Instant::now();
    let peers = async { tokio::join!(open(config(root, 2)), open(config(root, 3))) };
    let observe = async {
        tokio::time::timeout(Duration::from_secs(60), local.await_apply_fence(covered + suffix))
            .await
            .unwrap();
        read(&first, covered + suffix, b"newvalue").await;
        let elapsed = started.elapsed();
        fs::write(root.join("proof-end"), []).unwrap();
        elapsed
    };
    let (_peers, elapsed) = tokio::join!(peers, observe);
    eprintln!("proof_us={} suffix={suffix}", elapsed.as_micros());
}

fn smoke_test() {
    let temp = crowdb_test_harness::test_dirs::tempdir_in_test_data("restore-measurement");
    let root = temp.path();
    let seed = root.join("seed");
    for phase in ["seed", "cold", "recover"] {
        let dir = root.join(phase);
        if phase != "seed" {
            copy(&seed, &dir);
        }
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--ignored",
                "--exact",
                "recovery_cost::measure_cold_start_or_majority_recovery",
                "--nocapture",
            ])
            .env("CROWDB_TEST_RECOVERY_ROOT", &dir)
            .env("CROWDB_TEST_RECOVERY_PHASE", phase)
            .env("CROWDB_TEST_COVERED", "4")
            .env("CROWDB_TEST_SUFFIX", "2")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{phase}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(seed.join("sealed").exists());
        if phase != "seed" {
            assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual measurements on independent copies of sealed voter directories"]
async fn measure_cold_start_or_majority_recovery() {
    let Some(root) = std::env::var_os("CROWDB_TEST_RECOVERY_ROOT") else {
        smoke_test();
        return;
    };
    let root = Path::new(&root);
    let covered = std::env::var("CROWDB_TEST_COVERED")
        .unwrap()
        .parse::<u64>()
        .unwrap();
    let suffix = std::env::var("CROWDB_TEST_SUFFIX")
        .unwrap()
        .parse::<u64>()
        .unwrap();
    assert!(covered > 0 && covered % 2 == 0 && suffix > 0);
    match std::env::var("CROWDB_TEST_RECOVERY_PHASE").unwrap().as_str() {
        "seed" => seed(root, covered, suffix).await,
        "cold" => cold(root, covered).await,
        "recover" => recover(root, covered, suffix).await,
        other => panic!("unknown measurement phase {other}"),
    }
}
