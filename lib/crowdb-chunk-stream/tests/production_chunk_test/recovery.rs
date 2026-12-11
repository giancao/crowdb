// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::*;

async fn recover_case(shorter: bool, corrupt: bool) {
    let allocator = Arc::new(Allocator::new());
    let disks = Arc::new(Disks::default());
    let make = || {
        ProductionStreamChunkStore::new(
            allocator.clone(),
            disks.clone(),
            30_000,
            ChunkReadPolicy::default(),
        )
        .unwrap()
    };
    let writer = make();
    let name = StreamName { high: 801, low: 91 };
    let active = writer
        .allocate_mirrored(name, 9, crowdb_chunk_stream::StreamPurpose::Stream)
        .await
        .unwrap();
    let mut encoded = TestGroupedStrip::default();
    let first_end = encoded.append(&writer, name, 9, active.chunk_id, b"first").await;
    let final_end = encoded.append(&writer, name, 9, active.chunk_id, b"second").await;
    assert_eq!(allocator.advance_calls.load(Ordering::Acquire), 0);
    assert_eq!(
        allocator
            .chunk
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .acknowledged_cursor,
        0
    );
    {
        let mut bytes = disks.bytes.lock().unwrap();
        let replica = bytes.get_mut(&2).unwrap();
        if shorter {
            replica[usize::try_from(first_end).unwrap()..].fill(0);
        }
        if corrupt {
            replica[20] ^= 0x40;
        }
    }
    drop(writer);
    let cold = make();
    let memory = MemoryStreamStore::new(1024);
    cold.bind_writer(name, 10, memory.claim_writer(name, 10).await.unwrap());
    let recovered = cold.recover_tail(name, 10, &active).await.unwrap();
    // A replica whose first append does not carry a matching checksum holds
    // none of this chunk's data, and the shortest replica that reads decides.
    let (physical, logical, extents) = match (shorter, corrupt) {
        (_, true) => (0, 0, 0),
        (true, false) => (first_end, 5, 1),
        (false, false) => (final_end, 11, 2),
    };
    assert_eq!(recovered.physical_end, physical);
    assert_eq!(recovered.logical_end, logical);
    assert_eq!(recovered.extents.len(), extents);
    assert_eq!(allocator.advance_calls.load(Ordering::Acquire), 0);
    cold.seal(active.chunk_id, 10, recovered.physical_end)
        .await
        .unwrap();
    assert_eq!(
        allocator
            .chunk
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .acknowledged_cursor,
        recovered.physical_end
    );
}

#[tokio::test]
async fn wal_replacement_syncs_only_the_prefix_and_recovers_with_a_clean_peer() {
    use crowdb_protocol::frame::{FRAME_EXTENDED_HEADER_BYTES, FRAME_FOOTER_BYTES};
    const BODY: usize = 4096 - FRAME_EXTENDED_HEADER_BYTES - FRAME_FOOTER_BYTES;
    let allocator = Arc::new(Allocator::new());
    let disks = Arc::new(Disks::default());
    let make = || {
        ProductionStreamChunkStore::new(
            allocator.clone(),
            disks.clone(),
            30_000,
            ChunkReadPolicy::default(),
        )
        .unwrap()
    };
    let writer = make();
    let name = StreamName { high: 807, low: 97 };
    let active = writer
        .allocate_mirrored(name, 9, crowdb_chunk_stream::StreamPurpose::Wal)
        .await
        .unwrap();
    let mut strip = TestGroupedStrip::default();
    let first_end = strip
        .append(&writer, name, 9, active.chunk_id, &[0x31; BODY])
        .await;
    assert_eq!(first_end, 4096);
    let mut old = vec![0xa5; 1024 * 1024];
    {
        let mut media = disks.bytes.lock().unwrap();
        old[8192..12288].copy_from_slice(&media[&1][..4096]);
        media.insert(101, old.clone());
    }
    disks.fail_disk_once.store(1, Ordering::Release);
    let end = strip
        .append(&writer, name, 9, active.chunk_id, &[0x32; BODY])
        .await;
    assert_eq!(end, 8192);
    {
        let media = disks.bytes.lock().unwrap();
        assert_eq!(media[&101][..8192], media[&2][..8192]);
        assert_eq!(media[&101][8192..], old[8192..]);
        let submissions = disks.writes.lock().unwrap();
        let mut replacement = submissions
            .iter()
            .filter(|(segment, ..)| segment.disk_id.unwrap().high == 101);
        let (_, _, offset, data) = replacement.next().unwrap();
        assert_eq!((*offset, data.len()), (0, 8192));
        assert!(replacement.next().is_none());
    }
    assert_eq!(writer.durable_cursor(active.chunk_id, 9).await.unwrap().offset, 0);
    drop(writer);
    let cold = make();
    let memory = MemoryStreamStore::new(1024);
    cold.bind_writer(name, 10, memory.claim_writer(name, 10).await.unwrap());
    let recovered = cold.recover_tail(name, 10, &active).await.unwrap();
    assert_eq!(recovered.physical_end, end);
    assert_eq!(recovered.extents.len(), 2);
}

#[tokio::test]
async fn cold_adapter_recovers_complete_writes_beyond_zero_checkpoint() {
    recover_case(false, false).await;
}

#[tokio::test]
async fn cold_adapter_uses_the_shortest_healthy_complete_prefix() {
    recover_case(true, false).await;
}

#[tokio::test]
async fn cold_adapter_ends_the_tail_where_a_replica_that_reads_stops_matching() {
    recover_case(false, true).await;
}

#[tokio::test]
async fn cold_adapter_recovers_an_empty_sealed_tail_after_its_strips_are_reclaimed() {
    let allocator = Arc::new(Allocator::new());
    let disks = Arc::new(Disks::default());
    let make = || {
        ProductionStreamChunkStore::new(
            allocator.clone(),
            disks.clone(),
            30_000,
            ChunkReadPolicy::default(),
        )
        .unwrap()
    };
    let writer = make();
    let name = StreamName { high: 803, low: 93 };
    let mut active = writer
        .allocate_mirrored(name, 9, crowdb_chunk_stream::StreamPurpose::Wal)
        .await
        .unwrap();
    active.logical_start = 42;
    // DiskDB returns all strips when ChunkDB seals a physically empty chunk.
    let sealed = {
        let mut chunk = allocator.chunk.lock().unwrap();
        let chunk = chunk.as_mut().unwrap();
        chunk.state = ChunkState::Sealed as i32;
        chunk.modify_ts += 1;
        chunk.capacity = 0;
        chunk.strips.clear();
        chunk.clone()
    };
    drop(writer);
    let cold = make();
    let memory = MemoryStreamStore::new(1024);
    cold.bind_writer(name, 10, memory.claim_writer(name, 10).await.unwrap());
    let recovered = cold.recover_tail(name, 10, &active).await.unwrap();
    assert_eq!((recovered.physical_end, recovered.logical_end), (0, 42));
    assert!(recovered.extents.is_empty());
    for case in 0..8 {
        let mut invalid = sealed.clone();
        let mut descriptor = active.clone();
        match case {
            0 => invalid.state = ChunkState::Active as i32,
            1 => invalid.capacity = 1,
            2 => invalid.sealed_length = 1,
            3 => invalid.acknowledged_cursor = 1,
            4 => descriptor.acknowledged_cursor = 1,
            5 => descriptor.physical_start = 1,
            6 => invalid.writer_epoch = 0,
            _ => invalid.chunk_type = crowdb_protocol::chunkdb::rpc::ChunkType::S3Dedicated as i32,
        }
        *allocator.chunk.lock().unwrap() = Some(invalid);
        assert!(matches!(
            cold.recover_tail(name, 10, &descriptor).await,
            Err(crowdb_chunk_stream::StreamError::Corruption(_))
        ));
    }
    let mut changed = sealed.clone();
    changed.modify_ts += 1;
    *allocator.chunk.lock().unwrap() = Some(changed);
    *allocator.stale_query_once.lock().unwrap() = Some(sealed);
    assert!(matches!(
        cold.recover_tail(name, 10, &active).await,
        Err(crowdb_chunk_stream::StreamError::StaleWriter)
    ));
}
