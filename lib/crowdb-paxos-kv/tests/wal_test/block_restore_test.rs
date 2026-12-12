// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use std::sync::Arc;

use bytes::Bytes;
use crowdb_paxos_kv::paxos::roles::{PxBallot, PxLogEntry};
use crowdb_paxos_kv::wal::pipeline_backend::WalBlockAlignment;
use crowdb_paxos_kv::wal::record::WALRecord;
use crowdb_paxos_kv::wal::replay::replay_group;
use crowdb_paxos_kv::wal::segment::WalSegment;
use crowdb_paxos_kv::wal::{BlockDevice, IoBackend, OpenOptions, WalConfig, WalEngine};

#[tokio::test]
async fn short_physical_io_retries_in_a_new_segment_and_recovers_all_acked_bytes() {
    const ROOT: &str = "CROWDB_TEST_SHORT_IO_ROOT";
    const MODE: &str = "CROWDB_TEST_SHORT_IO_MODE";
    let records = [1_u8, 2].map(|value| {
        WALRecord::from_accepted(
            1,
            &PxLogEntry {
                slot: u64::from(value),
                term: 7,
                ballot: PxBallot::new(3, 1),
                payload: Bytes::from(vec![value; 200]).into(),
            },
        )
    });
    if let Some(root) = std::env::var_os(ROOT) {
        let root = std::path::PathBuf::from(root);
        let mode = std::env::var(MODE).unwrap();
        let aligned = match mode.as_str() {
            "unaligned-write" => WalBlockAlignment::Unaligned,
            "aligned-read" | "aligned-write" => WalBlockAlignment::default_aligned(),
            other => panic!("unknown fault {other}"),
        };
        let device = BlockDevice::with_alignment(aligned, false);
        let backend = Arc::new(IoBackend::BlockDevice(device.clone()));
        let wal = WalEngine::create(backend, WalConfig::with_root(root.clone()), 1)
            .await
            .unwrap();
        let first = wal.append(&records[0]).await.unwrap();
        device.shorten_next_io_for_tests(mode != "aligned-read", 1);
        let second = wal.append(&records[1]).await.unwrap();
        assert_ne!(first.segment_id, second.segment_id);
        std::fs::write(root.join("ack"), []).unwrap();
        std::future::pending::<()>().await;
        unreachable!();
    }
    for mode in ["unaligned-write", "aligned-write", "aligned-read"] {
        let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("block-wal-short");
        let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "block_restore_test::short_physical_io_retries_in_a_new_segment_and_recovers_all_acked_bytes",
            ])
            .env(ROOT, root.path())
            .env(MODE, mode)
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(40), async {
            while !root.path().join("ack").exists() {
                assert!(
                    child.try_wait().unwrap().is_none(),
                    "writer exited before ACK ({mode})"
                );
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        child.kill().await.unwrap();
        let disks = [root.path().to_path_buf()];
        let recovered = replay_group(&Arc::new(IoBackend::block_device()), &disks, 1)
            .await
            .unwrap();
        assert_eq!(recovered.records, records, "{mode}");
    }
}

#[tokio::test]
async fn direct_block_replay_recovers_sealed_and_unsealed_records() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("block-wal-replay");
    let backend = Arc::new(IoBackend::block_device());
    let group = root.path().join("group1");
    for id in 1..=2 {
        let mut segment = WalSegment::create(&backend, &group, id, 1).await.unwrap();
        segment
            .append(&WALRecord::from_promised(1, id, id, PxBallot::new(0, 1)))
            .await
            .unwrap();
        if id == 1 {
            segment.seal().await.unwrap();
        } else {
            segment.fdatasync().await.unwrap();
        }
    }
    let recovered = replay_group(&backend, &[root.path().to_path_buf()], 1)
        .await
        .unwrap();
    assert_eq!(recovered.records.len(), 2);
    assert_eq!(recovered.current_term, 2);
}

#[tokio::test]
async fn full_unit_direct_writes_accept_aligned_and_unaligned_sources() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("wal-full-unit");
    let backend = IoBackend::BlockDevice(BlockDevice::ssd());
    let path = root.path().join("segment");
    let mut file = backend.open(&path, OpenOptions::create_rw()).await.unwrap();
    let bytes: Vec<u8> = (0_u8..251).cycle().take(8192).collect();
    let start = bytes.as_ptr().align_offset(4096);
    for (unit, src) in [start, start + 1].into_iter().enumerate() {
        file.write_at(&bytes[src..src + 4096], (unit * 4096) as u64)
            .await
            .unwrap();
    }
    file.fdatasync().await.unwrap();
    drop(file);
    let stored = std::fs::read(path).unwrap();
    assert_eq!(&stored[..4096], &bytes[start..start + 4096]);
    assert_eq!(&stored[4096..], &bytes[start + 1..start + 4097]);
}

#[tokio::test]
async fn direct_block_reads_unaligned_ranges_and_eof() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("block-wal-read");
    let backend = IoBackend::block_device();
    let path = root.path().join("segment");
    let mut file = backend.open(&path, OpenOptions::create_rw()).await.unwrap();
    let bytes: Vec<u8> = (0..8192)
        .map(|offset| u8::try_from(offset % 251).unwrap())
        .collect();
    file.write_at(&bytes, 0).await.unwrap();
    file.fdatasync().await.unwrap();
    drop(file);
    let mut file = backend.open(&path, OpenOptions::read_only()).await.unwrap();
    let mut result = [0_u8; 32];
    file.read_exact_at(&mut result, 4089).await.unwrap();
    assert_eq!(result, bytes[4089..4121]);
    assert_eq!(file.read_at(&mut result, 8185).await.unwrap(), 7);
    assert_eq!(&result[..7], &bytes[8185..]);
    assert_eq!(file.read_at(&mut result, 8192).await.unwrap(), 0);
    assert_eq!(file.read_at(&mut [], 1).await.unwrap(), 0);
}

/// Replay only reads. A segment without a seal entry ends at the first
/// position that is not a record, wherever it sits among the segments, and
/// its file is left as it was.
#[tokio::test]
async fn invalid_bytes_end_an_unsealed_segment_and_are_left_in_place() {
    for backend in [IoBackend::File, IoBackend::block_device()] {
        let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("block-wal-unreadable");
        let group = root.path().join("group1");
        std::fs::create_dir_all(&group).unwrap();
        let invalid = group.join("seg-0000001.ck");
        std::fs::write(&invalid, b"invalid segment").unwrap();
        let backend = Arc::new(backend);
        let disks = [root.path().to_path_buf()];
        let replay = replay_group(&backend, &disks, 1).await.unwrap();
        assert!(replay.records.is_empty());
        assert_eq!(replay.pending_entries.len(), 1);
        assert_eq!(replay.pending_entries[0].entry.seal_length, 0);
        assert_eq!(std::fs::read(&invalid).unwrap(), b"invalid segment");

        let mut segment = WalSegment::create(&backend, &group, 2, 1).await.unwrap();
        segment
            .append(&WALRecord::from_promised(1, 1, 1, PxBallot::new(0, 1)))
            .await
            .unwrap();
        segment.seal().await.unwrap();
        let end = segment.len();
        drop(segment);
        let replay = replay_group(&backend, &disks, 1).await.unwrap();
        assert_eq!(replay.records.len(), 1);
        let lengths: Vec<_> = replay
            .pending_entries
            .iter()
            .map(|segment| (segment.entry.segment_id, segment.entry.seal_length))
            .collect();
        assert_eq!(lengths, [(1, 0), (2, end)]);
        assert_eq!(std::fs::read(&invalid).unwrap(), b"invalid segment");
    }
}

#[tokio::test]
async fn an_empty_segment_is_a_segment_without_records() {
    for backend in [IoBackend::File, IoBackend::block_device()] {
        let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("wal-empty-tail");
        let group = root.path().join("group1");
        let mut segment = WalSegment::create(&backend, &group, 1, 1).await.unwrap();
        segment
            .append(&WALRecord::from_promised(1, 1, 1, PxBallot::new(0, 1)))
            .await
            .unwrap();
        segment.seal().await.unwrap();
        drop(segment);
        // A segment has no header, so a new tail is empty until its first
        // record. Recovery keeps it: a live writer may own the file.
        let tail = group.join("seg-0000002.ck");
        std::fs::write(&tail, []).unwrap();
        let backend = Arc::new(backend);
        let disks = [root.path().to_path_buf()];
        let replay = replay_group(&backend, &disks, 1).await.unwrap();
        assert_eq!(replay.records.len(), 1);
        assert_eq!(replay.max_segment_id, 2);
        assert!(tail.exists());
        // An empty sealed segment holds no records either.
        std::fs::write(group.join("seg-0000000.ck"), []).unwrap();
        let replay = replay_group(&backend, &disks, 1).await.unwrap();
        assert_eq!(replay.records.len(), 1);
        assert_eq!(replay.max_segment_id, 2);
    }
}
