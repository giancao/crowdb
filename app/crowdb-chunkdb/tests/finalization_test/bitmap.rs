// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Bitmap recovery of Shared chunks: which units Finalize marks valid, and
//! what a restarted handler reads back for a sealed chunk.

use super::padded_shared_objects;
use crate::common::finalization::TestFinalization;
use crowdb_chunkdb::task::TaskOutcome;
use crowdb_protocol::chunkdb::rpc::{Chunk, ChunkRange, ChunkState, ChunkType, DeleteChunkRangeRequest};

const UNIT: u32 = 4096;

/// The first bitmap byte of the chunk's only strip; every later byte is zero.
fn first_bitmap_byte(chunk: &Chunk) -> u8 {
    let bitmap = &chunk.strips[0].usage_bitmap;
    assert!(bitmap[1..].iter().all(|byte| *byte == 0));
    bitmap[0]
}

async fn write_to_every_replica(test: &TestFinalization, image: &[u8]) {
    for replica in 0..3 {
        test.write(replica, image.to_vec()).await;
    }
}

/// Every write was confirmed and only the seal was missing: the seal is at the
/// confirmed cursor and the bitmap is the one the confirmations left.
#[tokio::test]
async fn finalizer_seals_confirmed_writes_at_their_cursor_with_the_same_bitmap() {
    let mut test = TestFinalization::start(ChunkType::S3Shared).await;
    let image = padded_shared_objects(test.chunk.id.unwrap(), &[(1000, 0x51), (5000, 0x52)]);
    write_to_every_replica(&test, &image).await;
    test.checkpoint(u64::from(3 * UNIT)).await;
    assert_eq!(first_bitmap_byte(&test.chunk), 0b0000_0111);
    let outcome = test.run().await;
    assert!(matches!(outcome, TaskOutcome::Complete), "{outcome:?}");
    let sealed = test.current().await;
    assert_eq!(sealed.state, ChunkState::Sealed as i32);
    assert_eq!(sealed.acknowledged_cursor, u64::from(3 * UNIT));
    assert_eq!(first_bitmap_byte(&sealed), 0b0000_0111);
}

/// Nothing was written: the seal is at zero, no unit is marked, and the empty
/// chunk goes on to deletion like one without a bitmap.
#[tokio::test]
async fn finalizer_seals_an_unwritten_shared_chunk_at_zero() {
    let test = TestFinalization::start(ChunkType::S3Shared).await;
    let outcome = test.run().await;
    assert!(matches!(outcome, TaskOutcome::Complete), "{outcome:?}");
    let current = test.current().await;
    assert_eq!(current.state, ChunkState::Deleted as i32);
    assert_eq!(current.acknowledged_cursor, 0);
    assert!(current.strips.is_empty());
}

/// An object with an empty payload still owns the unit its frame is in.
#[tokio::test]
async fn finalizer_marks_the_unit_of_an_object_with_an_empty_payload() {
    let test = TestFinalization::start(ChunkType::S3Shared).await;
    let image = padded_shared_objects(test.chunk.id.unwrap(), &[(0, 0), (1000, 0x61)]);
    assert_eq!(image.len(), 2 * UNIT as usize);
    write_to_every_replica(&test, &image).await;
    let outcome = test.run().await;
    assert!(matches!(outcome, TaskOutcome::Complete), "{outcome:?}");
    let sealed = test.current().await;
    assert_eq!(sealed.state, ChunkState::Sealed as i32);
    assert_eq!(sealed.acknowledged_cursor, u64::from(2 * UNIT));
    assert_eq!(first_bitmap_byte(&sealed), 0b0000_0011);
}

/// A complete frame on one data mirror extends the recovered prefix. A torn frame does not.
#[tokio::test]
async fn finalizer_recovers_the_longest_complete_shared_data_prefix() {
    for torn in [false, true] {
        let mut test = TestFinalization::start(ChunkType::S3Shared).await;
        let id = test.chunk.id.unwrap();
        let confirmed = padded_shared_objects(id, &[(1000, 0x71)]);
        let mut longer = padded_shared_objects(id, &[(1000, 0x71), (5000, 0x72)]);
        if torn {
            // The second object's frame stops partway; the rest was never written.
            longer.truncate(confirmed.len() + 3000);
        }
        test.write(0, longer).await;
        test.write(1, confirmed.clone()).await;
        test.write(2, confirmed).await;
        test.checkpoint(u64::from(UNIT)).await;
        let outcome = test.run().await;
        assert!(
            matches!(outcome, TaskOutcome::Complete),
            "torn={torn}: {outcome:?}"
        );
        let sealed = test.current().await;
        assert_eq!(sealed.state, ChunkState::Sealed as i32, "torn={torn}");
        let units = if torn { 1 } else { 3 };
        assert_eq!(sealed.acknowledged_cursor, u64::from(units * UNIT), "torn={torn}");
        assert_eq!(first_bitmap_byte(&sealed), (1 << units) - 1, "torn={torn}");
        let bad = &sealed.strips[0].unavailable_segments;
        if torn {
            assert!(bad.is_empty());
        } else {
            let Some(crowdb_protocol::chunkdb::rpc::Strip::MirrorStrip(mirror)) = &sealed.strips[0].strip
            else {
                panic!("expected mirror")
            };
            assert_eq!(bad, &mirror.segments[1..]);
            let tasks = test.tasks().list_partition(&id).await.unwrap();
            assert!(tasks
                .iter()
                .any(|task| task.kind == crowdb_protocol::chunk_task::TASK_KIND_REPAIR_STRIP));
        }
    }
}

/// A frame torn on every replica does not carry a matching checksum, so it
/// is not the chunk's data: the chunk is sealed before it, at the object its
/// writer confirmed.
#[tokio::test]
async fn finalizer_seals_before_an_unconfirmed_write_torn_on_every_replica() {
    let mut test = TestFinalization::start(ChunkType::S3Shared).await;
    let mut image = padded_shared_objects(test.chunk.id.unwrap(), &[(1000, 0x81), (5000, 0x82)]);
    image.truncate(UNIT as usize + 3000);
    write_to_every_replica(&test, &image).await;
    test.checkpoint(u64::from(UNIT)).await;
    let outcome = test.run().await;
    assert!(matches!(outcome, TaskOutcome::Complete), "{outcome:?}");
    let sealed = test.current().await;
    assert_eq!(sealed.state, ChunkState::Sealed as i32);
    assert_eq!(sealed.acknowledged_cursor, u64::from(UNIT));
    assert_eq!(first_bitmap_byte(&sealed), 0b0000_0001);
}

/// The sealed length and the units cleared after the seal are what a restarted
/// `ChunkDB` reads: eight units `11111111` cleared to `11001111` stay that way,
/// and Finalize does not scan a sealed chunk again.
#[tokio::test]
async fn a_restart_keeps_the_sealed_length_and_the_units_cleared_after_the_seal() {
    let mut test = TestFinalization::start(ChunkType::S3Shared).await;
    let id = test.chunk.id.unwrap();
    let image = padded_shared_objects(id, &[(1000, 0x91); 8]);
    write_to_every_replica(&test, &image).await;
    test.checkpoint(u64::from(8 * UNIT)).await;
    let outcome = test.run().await;
    assert!(matches!(outcome, TaskOutcome::Complete), "{outcome:?}");
    assert_eq!(first_bitmap_byte(&test.current().await), 0b1111_1111);
    test.harness
        .handler
        .delete_chunk_range(&DeleteChunkRangeRequest {
            chunk_id: Some(id),
            ranges: vec![ChunkRange {
                offset: 2 * UNIT,
                size: 2 * UNIT,
            }],
            expected_modify_ts: 0,
            valid_length: 0,
        })
        .await
        .unwrap();
    let cleared = test.current().await;
    assert_eq!(first_bitmap_byte(&cleared), 0b1111_0011);

    test.restart().await;
    let reads = test.io_counts().1;
    let reloaded = test.current().await;
    assert_eq!(reloaded, cleared);
    assert_eq!(reloaded.state, ChunkState::Sealed as i32);
    assert_eq!(reloaded.acknowledged_cursor, u64::from(8 * UNIT));
    let outcome = test.run().await;
    assert!(matches!(outcome, TaskOutcome::Complete), "{outcome:?}");
    assert_eq!(test.current().await, cleared);
    assert_eq!(test.io_counts().1, reads);
}

/// An object that starts in one strip and ends in the next is recovered as a
/// whole, and each strip's bitmap marks the units it holds of it.
#[tokio::test]
async fn finalizer_recovers_an_object_that_crosses_a_strip_boundary() {
    let mut test = TestFinalization::start_with_strips(ChunkType::S3Shared, 2).await;
    let id = test.chunk.id.unwrap();
    let strip_bytes = usize::try_from(test.chunk.strips[0].capacity).unwrap() * 1024;
    let strip_units = strip_bytes / UNIT as usize;
    // Fifteen-unit objects fill the first strip up to its last unit; the next
    // object takes that unit and the first one of the second strip.
    let filler_objects = (strip_units - 1) / 15;
    assert_eq!(filler_objects * 15, strip_units - 1);
    let mut objects = vec![(60_000, 0xa1); filler_objects];
    objects.extend([(5000, 0xa2), (1000, 0xa3)]);
    let image = padded_shared_objects(id, &objects);
    assert_eq!(image.len(), strip_bytes + 2 * UNIT as usize);
    for replica in 0..3 {
        test.write_strip(0, replica, image[..strip_bytes].to_vec()).await;
        test.write_strip(1, replica, image[strip_bytes..].to_vec()).await;
    }
    // Only the objects before the crossing one were confirmed.
    test.checkpoint((strip_bytes - UNIT as usize) as u64).await;
    let confirmed = &test.chunk.strips[0].usage_bitmap;
    assert_eq!(confirmed[strip_units / 8 - 1], 0b0111_1111);
    assert!(test.chunk.strips[1].usage_bitmap.iter().all(|byte| *byte == 0));

    let outcome = test.run().await;
    assert!(matches!(outcome, TaskOutcome::Complete), "{outcome:?}");
    let sealed = test.current().await;
    assert_eq!(sealed.state, ChunkState::Sealed as i32);
    assert_eq!(sealed.acknowledged_cursor, image.len() as u64);
    assert!(sealed.strips[0].usage_bitmap.iter().all(|byte| *byte == 0xff));
    assert_eq!(sealed.strips[1].usage_bitmap[0], 0b0000_0011);
    assert!(sealed.strips[1].usage_bitmap[1..].iter().all(|byte| *byte == 0));
}

/// Objects whose frames end exactly on a unit carry no padding: Finalize
/// walks from one frame straight into the next and marks one unit each.
#[tokio::test]
async fn finalizer_recovers_objects_that_fill_their_units_exactly() {
    let test = TestFinalization::start(ChunkType::S3Shared).await;
    let overhead = crowdb_protocol::frame::FRAME_HEADER_BYTES + crowdb_protocol::frame::FRAME_FOOTER_BYTES;
    let payload = UNIT as usize - overhead;
    let image = padded_shared_objects(test.chunk.id.unwrap(), &[(payload, 0xa1), (payload, 0xa2)]);
    assert_eq!(image.len(), 2 * UNIT as usize);
    write_to_every_replica(&test, &image).await;
    let outcome = test.run().await;
    assert!(matches!(outcome, TaskOutcome::Complete), "{outcome:?}");
    let sealed = test.current().await;
    assert_eq!(sealed.state, ChunkState::Sealed as i32);
    assert_eq!(sealed.acknowledged_cursor, u64::from(2 * UNIT));
    assert_eq!(first_bitmap_byte(&sealed), 0b0000_0011);
}

/// A stray byte in an object's padding does not make its frame someone
/// else's: the frame matches, so the object's units are the chunk's and the
/// seal includes them.
#[tokio::test]
async fn finalizer_seals_an_object_whose_padding_holds_a_stray_byte() {
    let mut test = TestFinalization::start(ChunkType::S3Shared).await;
    let mut image = padded_shared_objects(test.chunk.id.unwrap(), &[(1000, 0xb1), (5000, 0xb2)]);
    write_to_every_replica(&test, &image[..UNIT as usize]).await;
    test.checkpoint(u64::from(UNIT)).await;
    // The second object's padding holds a stray byte on every replica.
    let last = image.len() - 1;
    image[last] = 0x5a;
    write_to_every_replica(&test, &image).await;
    let outcome = test.run().await;
    assert!(matches!(outcome, TaskOutcome::Complete), "{outcome:?}");
    let sealed = test.current().await;
    assert_eq!(sealed.state, ChunkState::Sealed as i32);
    assert_eq!(sealed.acknowledged_cursor, image.len() as u64);
    assert_eq!(first_bitmap_byte(&sealed), 0b0000_0111);
}

/// A restarted `ChunkDB` reads the units confirmed on a chunk that is still
/// Active, and Finalize then seals at that cursor with the same bitmap.
#[tokio::test]
async fn a_restart_keeps_the_confirmed_units_of_an_active_chunk() {
    let mut test = TestFinalization::start(ChunkType::S3Shared).await;
    let image = padded_shared_objects(test.chunk.id.unwrap(), &[(1000, 0xc1), (5000, 0xc2)]);
    write_to_every_replica(&test, &image).await;
    test.checkpoint(u64::from(3 * UNIT)).await;
    assert_eq!(first_bitmap_byte(&test.chunk), 0b0000_0111);

    test.restart().await;
    let reread = test.current().await;
    assert_eq!(reread, test.chunk);
    assert_eq!(reread.state, ChunkState::Active as i32);
    let outcome = test.run().await;
    assert!(matches!(outcome, TaskOutcome::Complete), "{outcome:?}");
    let sealed = test.current().await;
    assert_eq!(sealed.state, ChunkState::Sealed as i32);
    assert_eq!(sealed.acknowledged_cursor, u64::from(3 * UNIT));
    assert_eq!(first_bitmap_byte(&sealed), 0b0000_0111);
}

#[tokio::test]
async fn finalizer_scans_live_frames_after_a_retired_strip_across_restart() {
    for corrupt_live in [false, true] {
        let mut test = TestFinalization::start_with_strips(ChunkType::S3Shared, 2).await;
        let id = test.chunk.id.unwrap();
        let first = test.chunk.strips[0].capacity * 1024;
        let mut tail = padded_shared_objects(id, &[(100, 1), (500, 2)]);
        if corrupt_live {
            tail[0] ^= 0xff;
        }
        for replica in 0..3 {
            test.write_strip(1, replica, tail.clone()).await;
        }
        let recorded = test
            .harness
            .handler
            .advance_chunk_write(
                &id,
                test.chunk.writer_epoch,
                test.chunk.modify_ts,
                u64::from(first + UNIT),
                Some(0),
                60_000,
            )
            .await
            .unwrap();
        let retired = test
            .harness
            .handler
            .delete_chunk_range(&DeleteChunkRangeRequest {
                chunk_id: Some(id),
                ranges: vec![ChunkRange {
                    offset: 0,
                    size: first,
                }],
                expected_modify_ts: recorded.modify_ts,
                valid_length: 0,
            })
            .await
            .unwrap()
            .chunk
            .unwrap();
        assert_eq!(retired.strips.len(), 1);
        test.restart().await;
        let outcome = test.run().await;
        let observed = test.current().await;
        if corrupt_live {
            assert!(matches!(outcome, TaskOutcome::Retry { .. }), "{outcome:?}");
            assert_eq!(observed, retired);
        } else {
            assert!(matches!(outcome, TaskOutcome::Complete), "{outcome:?}");
            assert_eq!(observed.acknowledged_cursor, u64::from(first + 2 * UNIT));
            assert_eq!(observed.strips[0].chunk_offset, first / 1024);
            assert_eq!(first_bitmap_byte(&observed), 3);
        }
    }
}

#[tokio::test]
async fn finalizer_keeps_the_retired_unit_of_a_partial_checkpoint_clear() {
    let mut test = TestFinalization::start(ChunkType::S3Shared).await;
    let id = test.chunk.id.unwrap();
    let mut data = padded_shared_objects(id, &[(1000, 1), (1000, 2)]);
    data[..UNIT as usize].fill(0x9a);
    write_to_every_replica(&test, &data).await;
    test.checkpoint(1024).await;
    test.harness
        .handler
        .delete_chunk_range(&DeleteChunkRangeRequest::one(id, 0, 1024))
        .await
        .unwrap();
    assert_eq!(first_bitmap_byte(&test.current().await), 0);
    let outcome = test.run().await;
    assert!(matches!(outcome, TaskOutcome::Complete), "{outcome:?}");
    let sealed = test.current().await;
    assert_eq!(sealed.acknowledged_cursor, u64::from(2 * UNIT));
    assert_eq!(first_bitmap_byte(&sealed), 0b10);
}

/// When a broken frame forced a second comparison, a different padding byte on
/// another strip must not mark that healthy physical segment for replacement.
#[tokio::test]
async fn only_encoded_differences_mark_a_segment_damaged() {
    let mut test = TestFinalization::start_with_strips(ChunkType::S3Shared, 2).await;
    let chunk_id = test.chunk.id.unwrap();
    let strip_bytes = test.chunk.strips[0].capacity as usize * 1024;
    let first = padded_shared_objects(chunk_id, &vec![(1000, 0x51); strip_bytes / UNIT as usize]);
    let second = padded_shared_objects(chunk_id, &[(1000, 0x63)]);
    for replica in 0..3 {
        let mut a = first.clone();
        if replica == 1 {
            a[0] ^= 0x6f;
        }
        let mut b = second.clone();
        b[UNIT as usize - 8..].fill(0x50 + u8::try_from(replica).unwrap());
        test.write_strip(0, replica, a).await;
        test.write_strip(1, replica, b).await;
    }
    test.checkpoint(strip_bytes as u64 + u64::from(UNIT)).await;
    let outcome = test.run().await;
    assert!(matches!(outcome, TaskOutcome::Complete), "{outcome:?}");
    let sealed = test.current().await;
    let Some(crowdb_protocol::chunkdb::rpc::Strip::MirrorStrip(mirror)) = &sealed.strips[0].strip else {
        panic!("expected mirror");
    };
    assert_eq!(sealed.strips[0].unavailable_segments, [mirror.segments[1]]);
    assert!(sealed.strips[1].unavailable_segments.is_empty());
    assert_eq!(sealed.acknowledged_cursor, strip_bytes as u64 + u64::from(UNIT));
}
