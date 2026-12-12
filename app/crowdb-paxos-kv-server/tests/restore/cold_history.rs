// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::voters::{config, copy, elect, open, put, voters, WAIT};
use crowdb_paxos_kv::{
    cluster::kv_store::KvStore,
    kv::CrowdbTreeEngine,
    paxos::roles::PxBallot,
    rpc::{KvErrorCode, ReadMode},
    wal::{segment_meta::SEGMENT_META_FILE, WALRecord},
};
use std::{collections::BTreeMap, fs, path::Path, process::Command};

const TEST: &str = "cold_history::server_restore_reads_the_suffix_and_both_tip_candidates";
const INPUT: &str = "CROWDB_TEST_COLD_HISTORY";
const VALUES: [&[u8]; 8] = [
    b"one", b"two", b"three", b"four", b"five", b"six", b"seven", b"eight",
];

async fn prepare(root: &Path) {
    let stores = voters(root).await;
    elect(&stores[0].get_group(1).unwrap()).await;
    for (i, value) in VALUES.into_iter().enumerate() {
        let slot = put(&stores[0], b"history", value).await.unwrap();
        assert_eq!(slot, i as u64 + 1);
        if slot % 2 != 0 {
            continue;
        }
        for (j, store) in stores.iter().enumerate() {
            let group = store.get_group(1).unwrap();
            let local = group.local_replica();
            tokio::time::timeout(WAIT, local.await_apply_fence(slot))
                .await
                .unwrap();
            local.wal().unwrap().seal_all().await.unwrap();
            if slot == 4 || slot == 8 {
                assert_eq!(group.persist_on_request().await.unwrap(), slot);
                let cfg = config(root, j as u64 + 1);
                let tree = local
                    .learner
                    .engine()
                    .as_any()
                    .downcast_ref::<CrowdbTreeEngine>()
                    .unwrap()
                    .handle();
                let entry = tree.list_open_roots().unwrap().pop().unwrap();
                assert_eq!(entry.last_applied_slot, slot);
                tree.check_open_root(entry.snapshot_seq).unwrap();
                copy(
                    &cfg.data_root,
                    &cfg.data_root.with_file_name(format!("tree-{slot}")),
                );
                fs::write(
                    cfg.data_root.with_file_name(format!("seq-{slot}")),
                    entry.snapshot_seq.to_string(),
                )
                .unwrap();
            }
        }
    }
    for (i, store) in stores.iter().enumerate() {
        let cfg = config(root, i as u64 + 1);
        let group = store.get_group(1).unwrap();
        let local = group.local_replica();
        let wal = local.wal().unwrap();
        // The same chosen value can be accepted again under a later proposal.
        // Both sealed entries have max_slot 8. A vote-only segment follows.
        let mut tip = local.accepted_at(8).await.unwrap();
        tip.term = 7;
        tip.ballot = PxBallot::new(0, 2);
        wal.append(&WALRecord::from_accepted(1, &tip)).await.unwrap();
        wal.seal_all().await.unwrap();
        wal.append(&WALRecord::from_vote_granted(1, 9, 3)).await.unwrap();
        wal.seal_all().await.unwrap();
        let bounds: BTreeMap<_, _> = wal
            .index()
            .segments_snapshot()
            .iter()
            .map(|m| (m.segment_id, m.max_slot))
            .collect();
        assert_eq!(bounds.values().filter(|s| **s == 8).count(), 2);
        fs::write(
            cfg.data_root.with_file_name("segments"),
            serde_json::to_vec(&bounds).unwrap(),
        )
        .unwrap();
        copy(&cfg.wal_root, &cfg.wal_root.with_file_name("sealed-wal"));
    }
    for store in stores {
        store.shutdown(WAIT).await;
    }
}

async fn cold(root: &Path, coverage: u64, count: usize) {
    let mut stores = Vec::new();
    for i in 1..=count {
        let mut cfg = config(root, i as u64);
        cfg.election.election_driver_disabled = true;
        cfg.data_root = cfg.data_root.with_file_name(format!("tree-{coverage}"));
        cfg.wal_root = cfg.wal_root.with_file_name("sealed-wal");
        stores.push(open(cfg).await);
    }
    fs::write(root.join("startup-complete"), []).unwrap();
    for (i, store) in stores.iter().enumerate() {
        let group = store.get_group(1).unwrap();
        let local = group.local_replica();
        assert_eq!(local.learner.engine().resume_from_slot(), coverage);
        assert_eq!(local.contiguous_applied(), coverage);
        assert_eq!(local.accepted_log_tip(), (7, 8));
        assert_eq!((local.current_term_snapshot(), local.voted_for()), (9, Some(3)));
        assert_eq!(
            local.acceptor.retained_slots(),
            usize::try_from((8 - coverage).max(1)).unwrap()
        );
        if coverage > 0 {
            let cfg = config(root, i as u64 + 1);
            let expected_seq =
                fs::read_to_string(cfg.data_root.with_file_name(format!("seq-{coverage}"))).unwrap();
            let tree = local
                .learner
                .engine()
                .as_any()
                .downcast_ref::<CrowdbTreeEngine>()
                .unwrap()
                .handle();
            let actual = tree.list_open_roots().unwrap().pop().unwrap();
            assert_eq!(
                (actual.snapshot_seq.to_string(), actual.last_applied_slot),
                (expected_seq, coverage)
            );
        }
    }
    if coverage > 0 {
        let scan = stores[0]
            .kv_journal_scan(1, 1, coverage, b"history", 0, ReadMode::MinSlot as i32, 1, 1)
            .await;
        if count == 1 {
            assert!(!scan.ok && scan.ops.is_empty());
            assert_eq!(
                scan.error_code,
                KvErrorCode::KvErrorJournalScanGcGap as i32,
                "{scan:?}"
            );
        } else {
            assert!(scan.ok, "{scan:?}");
            let values: Vec<_> = scan.ops.iter().map(|op| (op.slot, op.value.as_ref())).collect();
            assert_eq!(
                values,
                (1..=coverage)
                    .map(|s| (s, VALUES[usize::try_from(s).unwrap() - 1]))
                    .collect::<Vec<_>>()
            );
        }
    }
    fs::write(root.join("scan-complete"), []).unwrap();
    // End this cold process with its reference media still at the observed roots.
    std::process::exit(0);
}

// A trace per thread keeps the result and byte count on the same syscall line.
fn reads(from: &str, until: &str, path: &str, lines: &[String]) -> u64 {
    lines
        .iter()
        .filter_map(|line| {
            let (time, call) = line.split_once(' ')?;
            if time < from
                || time >= until
                || !(call.starts_with("pread64(") || call.starts_with("read("))
                || !call.contains(path)
            {
                return None;
            }
            call.rsplit_once(" = ")?.1.parse::<u64>().ok()
        })
        .sum()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Linux strace for per-file read accounting"]
async fn server_restore_reads_the_suffix_and_both_tip_candidates() {
    if let Some(root) = std::env::var_os(INPUT) {
        cold(
            Path::new(&root),
            std::env::var("CROWDB_TEST_COVERAGE").unwrap().parse().unwrap(),
            std::env::var("CROWDB_TEST_VOTERS").unwrap().parse().unwrap(),
        )
        .await;
        return;
    }
    let temp = crowdb_test_harness::test_dirs::tempdir_in_test_data("server-cold-history");
    let seed = temp.path().join("seed");
    prepare(&seed).await;
    for (coverage, count) in [(8, 1), (8, 2), (8, 3), (4, 2), (0, 3)] {
        let root = temp.path().join(format!("cold-{coverage}-{count}"));
        copy(&seed, &root);
        let status = Command::new("strace")
            .args([
                "-ff",
                "-ttt",
                "-yy",
                "-s",
                "0",
                "-e",
                "trace=read,pread64,openat",
                "-o",
            ])
            .arg(root.join("trace"))
            .arg(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", TEST, "--nocapture"])
            .env(INPUT, &root)
            .env("CROWDB_TEST_COVERAGE", coverage.to_string())
            .env("CROWDB_TEST_VOTERS", count.to_string())
            .status()
            .unwrap();
        assert!(
            status.success() && root.join("scan-complete").is_file(),
            "{coverage}/{count}: {status}"
        );
        let mut lines = Vec::new();
        for path in fs::read_dir(&root).unwrap().map(|d| d.unwrap().path()) {
            if path.file_name().unwrap().to_string_lossy().starts_with("trace.") {
                lines.extend(fs::read_to_string(path).unwrap().lines().map(str::to_owned));
            }
        }
        let marker = |name: &str| {
            lines
                .iter()
                .find(|l| l.contains(name) && l.contains("openat("))
                .unwrap()
                .split_whitespace()
                .next()
                .unwrap()
        };
        let startup = marker("startup-complete");
        let end = marker("scan-complete");
        for id in 1..=count {
            let cfg = config(&root, id);
            let bounds: BTreeMap<u64, u64> =
                serde_json::from_slice(&fs::read(cfg.data_root.with_file_name("segments")).unwrap()).unwrap();
            let dir = format!("/voter-{id}/sealed-wal/store0/group1/");
            let mut measured = Vec::new();
            for (segment, highest) in bounds {
                let path = format!("{dir}seg-{segment:07}.ck>");
                let bytes = reads("", startup, &path, &lines);
                let history_bytes = reads(startup, end, &path, &lines);
                measured.push((segment, highest, bytes, history_bytes));
                assert_eq!(
                    bytes > 0,
                    highest > coverage || highest == 8,
                    "C={coverage} voter={id} segments={measured:?}"
                );
            }
            let metadata = reads("", startup, &format!("{dir}{SEGMENT_META_FILE}>"), &lines);
            assert!(metadata > 0, "expected seal metadata reads");
            eprintln!("C={coverage} voters={count} id={id} metadata={metadata} (segment,max_slot,startup,history)={measured:?}");
        }
    }
}
