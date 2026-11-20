// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Segment file format tests (W3) — `SimDisk` backend.

use bytes::Bytes;
use crowdb_paxos_kv::paxos::roles::PxBallot;
use crowdb_paxos_kv::wal::pipeline_backend::WalBlockAlignment;
use crowdb_paxos_kv::wal::record::{RecordError, RecordType, SegmentEpoch, WALRecord, MIN_RECORD_SIZE};
use crowdb_paxos_kv::wal::segment::{SegmentReader, WalSegment};
use crowdb_paxos_kv::wal::{IoBackend, MemBlockDevice, OpenOptions};
use std::path::PathBuf;

fn sim_backend() -> IoBackend {
    IoBackend::MemBlock(MemBlockDevice::new())
}

/// 4 KiB-aligned block device (SSD/NVMe model). Every physical write is widened
/// to the enclosing 4 KiB unit, so the file is longer than its records. The
/// reader is given the seal length and never reads past it.
fn aligned_backend() -> IoBackend {
    IoBackend::MemBlock(MemBlockDevice::with_alignment(
        WalBlockAlignment::default_aligned(),
    ))
}

async fn write_bytes(backend: &IoBackend, path: &std::path::Path, offset: u64, bytes: &[u8]) {
    let mut file = backend.open(path, OpenOptions::create_rw()).await.unwrap();
    file.write_at(bytes, offset).await.unwrap();
}

fn accepted_record(group: u64, slot: u64, payload_len: usize) -> WALRecord {
    let payload: Vec<u8> = (0..payload_len)
        .map(|i| u8::try_from(i % 251).expect("i % 251 < u8::MAX"))
        .collect();
    WALRecord {
        record_type: RecordType::Accepted,
        group_id: group,
        term: 1,
        slot,
        ballot: PxBallot::new(0, 1),
        payload: Bytes::from(payload).into(),
    }
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn buffered_binary_replay_keeps_payloads_across_refills_and_large_frames() {
    let backend = aligned_backend();
    let directory = PathBuf::from("/buffer-boundary/group1");
    let mut segment = WalSegment::create(&backend, &directory, 1, 1).await.unwrap();
    let mut records = Vec::new();
    for (index, length) in [13, 65536, 1_048_500, 37, 1_048_577, 0, 32768]
        .into_iter()
        .enumerate()
    {
        let record = accepted_record(1, u64::try_from(index).unwrap() + 1, length);
        segment.append(&record).await.unwrap();
        records.push(record);
    }
    segment.seal().await.unwrap();
    let mut reader = SegmentReader::open(&backend, segment.path(), 1).await.unwrap();
    reader.limit(segment.len()).unwrap();
    let mut recovered = Vec::new();
    while let Some((record, _)) = reader.next_record().await.unwrap() {
        recovered.push(record);
    }
    assert_eq!(reader.offset(), segment.len());
    drop(reader);
    drop(segment);
    assert_eq!(
        recovered, records,
        "earlier payload owners must survive every refill"
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_new_segment_is_an_empty_file() {
    let backend = sim_backend();
    let dir = PathBuf::from("/wal/group1");
    let seg = WalSegment::create(&backend, &dir, 1, 100).await.unwrap();
    assert_eq!(seg.segment_id, 1);
    assert_eq!(seg.group_id, 100);
    assert_eq!(seg.len(), 0);
    assert!(!seg.is_sealed());
    let mut reader = SegmentReader::open(&backend, seg.path(), 100).await.unwrap();
    assert!(reader.next_record().await.unwrap().is_none());
    assert_eq!(reader.offset(), 0);
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn append_and_seal() {
    let backend = sim_backend();
    let dir = PathBuf::from("/wal/group1");
    let mut seg = WalSegment::create(&backend, &dir, 1, 100).await.unwrap();

    let r1 = WALRecord::from_promised(100, 1, 10, PxBallot::new(0, 1));
    let off1 = seg.append(&r1).await.unwrap();
    assert_eq!(off1, 0);
    assert_eq!(seg.record_count, 1);

    let r2 = WALRecord {
        record_type: RecordType::Accepted,
        group_id: 100,
        term: 1,
        slot: 20,
        ballot: PxBallot::new(0, 1),
        payload: Bytes::from_static(b"test payload").into(),
    };
    let off2 = seg.append(&r2).await.unwrap();
    assert!(off2 > off1);
    assert_eq!(seg.record_count, 2);
    assert_eq!(seg.min_slot, 10);
    assert_eq!(seg.max_slot, 20);

    assert_eq!(off2, MIN_RECORD_SIZE as u64);
    let written = seg.len();
    // Sealing writes nothing to the segment: its length goes to the segment metadata file.
    seg.seal().await.unwrap();
    assert!(seg.is_sealed());
    assert_eq!(seg.len(), written);
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn segment_reader_reads_records() {
    let backend = sim_backend();
    let dir = PathBuf::from("/wal/group2");
    let mut seg = WalSegment::create(&backend, &dir, 5, 200).await.unwrap();

    for i in 1..=3 {
        let r = WALRecord::from_promised(200, 1, i * 10, PxBallot::new(0, 1));
        seg.append(&r).await.unwrap();
    }
    seg.seal().await.unwrap();

    // Now read it back, up to its seal length.
    let mut reader = SegmentReader::open(&backend, seg.path(), 200).await.unwrap();
    assert_eq!(reader.segment_id, 5);
    assert_eq!(reader.group_id, 200);
    reader.limit(seg.len()).unwrap();

    let mut count = 0;
    while let Some((rec, _offset)) = reader.next_record().await.unwrap() {
        count += 1;
        assert_eq!(rec.record_type, RecordType::Promised);
        assert_eq!(rec.group_id, 200);
    }
    assert_eq!(count, 3);
    assert_eq!(reader.offset(), seg.len());

    // A seal length beyond the file is a truncated segment.
    let mut short = SegmentReader::open(&backend, seg.path(), 200).await.unwrap();
    assert!(short.limit(seg.len() + 1).is_err());

    // A reader without an expected epoch takes the one its first frame carries.
    assert_eq!(reader.epoch(), Some(seg.epoch()));

    // The same bytes are not records of a segment with another epoch.
    let mut other_epoch = SegmentReader::open(&backend, seg.path(), 200).await.unwrap();
    other_epoch.expect_epoch(SegmentEpoch::from_bits(1).unwrap());
    assert!(matches!(
        other_epoch.next_record().await,
        Err((RecordError::Frame(_), 0))
    ));
}

/// A sealed segment is read only below its seal length. What follows it,
/// here block padding overwritten with bytes that are neither zero nor a
/// frame, is never read and changes nothing.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn sealed_segment_is_read_only_below_its_seal_length() {
    let backend = aligned_backend();
    let dir = PathBuf::from("/dev/nvme0/group7");
    let mut seg = WalSegment::create(&backend, &dir, 9, 7).await.unwrap();

    let count = 40u64;
    for slot in 1..=count {
        let r = accepted_record(7, slot, 200);
        seg.append(&r).await.unwrap();
    }
    let seal_length = seg.len();
    assert_ne!(seal_length % 4096, 0, "the records must end inside a block");
    // Leave garbage where the device padded the last block.
    let garbage = vec![0xA5; 4096 - usize::try_from(seal_length % 4096).unwrap()];
    write_bytes(&backend, seg.path(), seal_length, &garbage).await;
    seg.seal().await.unwrap();
    assert_eq!(seg.len(), seal_length);

    let mut reader = SegmentReader::open(&backend, seg.path(), 7).await.unwrap();
    reader.limit(seal_length).unwrap();
    let mut recovered = 0u64;
    while let Some((rec, _off)) = reader.next_record().await.unwrap() {
        recovered += 1;
        assert_eq!(rec.record_type, RecordType::Accepted);
        assert_eq!(rec.slot, recovered);
        assert_eq!(rec.payload.len(), 200);
    }
    assert_eq!(recovered, count);
    assert_eq!(reader.offset(), seal_length);
}

/// A segment without a seal length ends at the first position that is not a
/// valid frame of it. Zero padding and any other bytes are the same there.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn unsealed_segment_ends_at_its_first_invalid_frame() {
    for garbage in [None, Some(0xA5_u8)] {
        let backend = aligned_backend();
        let dir = PathBuf::from("/dev/nvme0/group8");
        let mut seg = WalSegment::create(&backend, &dir, 3, 8).await.unwrap();

        let count = 12u64;
        for slot in 1..=count {
            let r = accepted_record(8, slot, 100);
            seg.append(&r).await.unwrap();
        }
        let end = seg.len();
        assert_ne!(end % 4096, 0);
        if let Some(byte) = garbage {
            let tail = vec![byte; 4096 - usize::try_from(end % 4096).unwrap()];
            write_bytes(&backend, seg.path(), end, &tail).await;
        }

        let mut reader = SegmentReader::open(&backend, seg.path(), 8).await.unwrap();
        let mut recovered = 0u64;
        let stopped = loop {
            match reader.next_record().await {
                Ok(Some((rec, _off))) => {
                    recovered += 1;
                    assert_eq!(rec.slot, recovered);
                }
                Ok(None) => panic!("the file is longer than its records"),
                Err((error, offset)) => break (error, offset),
            }
        };
        assert_eq!(recovered, count);
        assert_eq!(stopped.1, end);
        assert!(!matches!(stopped.0, RecordError::Io(_)));
        assert_eq!(reader.offset(), end);
    }
}
