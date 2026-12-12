// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::*;
use crowdb_chunkdb::task::TaskStore;
use crowdb_protocol::chunk_bitmap::SHARED_COARSE_UNIT_BYTES;
use crowdb_protocol::chunk_task::{ChunkTaskState, TASK_KIND_REPAIR_STRIP};
use crowdb_protocol::common::ChunkId;
use crowdb_protocol::frame::{FramePrefixScanner, FrameScanConfig, FrameScanMode};

use std::io::Write;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;

const CHILD_ENDPOINTS: &str = "CROWDB_E2E_INTERRUPTED_WRITER_ENDPOINTS";
const LOCATIONS: &str = "object locations: ";

async fn write_in_child(endpoints: Vec<String>) {
    let kv = Arc::new(PaxosKvClient::new(ClientConfig::new(endpoints)));
    let service = ServiceRegistryClient::from_shared(kv.clone());
    let hardware = HardwareClient::from_shared(kv);
    let chunkdb = Arc::new(ChunkdbClient::new(
        service.clone(),
        Arc::new(ChunkdbRpcTransport::new()),
    ));
    chunkdb.refresh_endpoints().await.unwrap();
    let disks = Arc::new(RoutedDiskWriter::connect(&service, &hardware).await.unwrap());
    let client = ChunkIoClient::from_parts_with_small_policy(chunkdb, disks, policy()).unwrap();
    let mut locations = Vec::new();
    for value in 1..=20_u8 {
        locations.push(write_object(&client, Bytes::from(vec![value; 60 * KIB])).await);
    }
    println!("{LOCATIONS}{}", serde_json::to_string(&locations).unwrap());
    std::io::stdout().flush().unwrap();
    std::future::pending::<()>().await;
}

async fn spawn_writer(stack: &E2eStack) -> (tokio::process::Child, Vec<(Bytes, Location)>) {
    let test = std::thread::current().name().unwrap().to_owned();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", &test, "--ignored", "--nocapture"])
        .env(
            CHILD_ENDPOINTS,
            serde_json::to_string(&stack.cluster.mgmt_endpoints).unwrap(),
        )
        .stdout(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap()).lines();
    let locations: Vec<Location> = tokio::time::timeout(Duration::from_secs(60), async {
        while let Some(line) = stdout.next_line().await.unwrap() {
            if let Some((_, locations)) = line.split_once(LOCATIONS) {
                return serde_json::from_str(locations).unwrap();
            }
        }
        panic!("writer exited before reporting its locations");
    })
    .await
    .unwrap();
    assert_eq!(locations.len(), 20);
    let objects: Vec<_> = (1..=20_u8)
        .zip(locations)
        .map(|(value, location)| (Bytes::from(vec![value; 60 * KIB]), location))
        .collect();
    (child, objects)
}

/// Read the live writer's locations in a second process, then kill the writer
/// and verify that background Finalize independently seals where its frames end.
#[tokio::test]
#[ignore = "requires the owned release storage containers"]
async fn finalizer_seals_what_an_interrupted_small_writer_left_and_marks_its_units() {
    if let Ok(endpoints) = std::env::var(CHILD_ENDPOINTS) {
        write_in_child(serde_json::from_str(&endpoints).unwrap()).await;
        return;
    }
    let mut options = ChunkdbStartOptions {
        writer_liveness_ms: 20_000,
        repair_enabled: false,
        // Explicit repair tasks run even with periodic discovery disabled.
        // Hold this one at memory admission until the process restarts.
        repair_memory_bytes: MIB,
        ..ChunkdbStartOptions::default()
    };
    let mut stack = E2eStack::start_with_chunkdb_options(policy(), options).await;
    let (mut child, objects) = spawn_writer(&stack).await;
    let open = stack.query_chunk(&objects[0].1).await;
    assert_eq!(open.state, ChunkState::Active as i32);
    assert_eq!(open.acknowledged_cursor, 0);
    assert_objects_readable(&stack, &objects).await;
    child.kill().await.unwrap();

    let unit = u64::from(SHARED_COARSE_UNIT_BYTES);
    let (_, last) = objects.last().unwrap();
    assert!(objects
        .iter()
        .all(|(_, location)| location.chunk_id == last.chunk_id && location.offset % unit == 0));
    let end = (last.offset + last.length).next_multiple_of(unit);
    assert!(end > MIB as u64, "the objects cross the first strip");
    let tail_strip = open
        .strips
        .iter()
        .find(|strip| {
            let start = u64::from(strip.chunk_offset) * 1024;
            (start..start + u64::from(strip.capacity) * 1024).contains(&last.offset)
        })
        .unwrap();
    let Some(Strip::MirrorStrip(mirror)) = &tail_strip.strip else {
        panic!("expected mirrors")
    };
    let bad = mirror.segments[0];
    let unit_bytes = u64::from(tail_strip.unit_kb) * 1024;
    let offset = last.offset - u64::from(tail_strip.chunk_offset) * 1024;
    let (_, disks) = real_write_parts(&stack).await;
    // The healthy replicas of the first strip already disagree in padding
    // when the production Finalize scanner observes the interrupted chunk.
    vary_first_object_padding(disks.as_ref(), &open.strips[0], &objects[0].1).await;
    disks
        .write_at_byte_offset(&bad, unit_bytes, offset, Bytes::from(vec![0; 4096]))
        .await
        .unwrap();
    disks.fsync(&bad).await.unwrap();
    let sealed = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let chunk = stack.query_chunk(last).await;
            if chunk.state == ChunkState::Sealed as i32 {
                break chunk;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("the finalizer seals the chunk once the writer liveness has run out");
    assert_eq!(sealed.chunk_type, ChunkType::S3Shared as i32);
    assert_eq!(sealed.bitmap_unit_bytes, SHARED_COARSE_UNIT_BYTES);
    assert_eq!(sealed.acknowledged_cursor, end);
    assert!(sealed.strips.len() >= 2);
    // Every unit below the seal is valid and none above it.
    let mut strip_start = 0;
    for strip in &sealed.strips {
        let units = u64::from(strip.capacity) * KIB as u64 / unit;
        for bit in 0..units {
            let index = usize::try_from(bit).unwrap();
            let valid = strip.usage_bitmap[index / 8] >> (index % 8) & 1 == 1;
            assert_eq!(
                valid,
                strip_start + bit * unit < end,
                "unit {bit} of the strip at {strip_start}"
            );
        }
        strip_start += units * unit;
    }
    let affected = sealed
        .strips
        .iter()
        .find(|strip| strip.strip_sequence == tail_strip.strip_sequence)
        .unwrap();
    assert_eq!(affected.unavailable_segments, [bad]);
    assert!(sealed.strips[0].unavailable_segments.is_empty());
    let id = sealed.id.unwrap();
    let tasks = crate::chunkdb::tasks::store().await;
    let pending = pending_repair(&tasks, id).await;
    options.repair_memory_bytes = ChunkdbStartOptions::default().repair_memory_bytes;
    stack.crash_and_restart_chunkdb_with_options(options).await;
    verify_rebuilt_mirrors(&stack, &objects, tail_strip, bad).await;
    crate::chunkdb::tasks::completed(&tasks, id, TASK_KIND_REPAIR_STRIP, pending).await;
    assert_objects_readable(&stack, &objects).await;
}

async fn pending_repair(tasks: &TaskStore, id: ChunkId) -> ChunkId {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let repairs: Vec<_> = tasks
                .list_partition(&id)
                .await
                .unwrap()
                .into_iter()
                .filter(|task| task.kind == TASK_KIND_REPAIR_STRIP)
                .collect();
            if let [task] = repairs.as_slice() {
                assert!(matches!(
                    task.state,
                    ChunkTaskState::Pending | ChunkTaskState::Running | ChunkTaskState::RetryWait
                ));
                break task.task_id;
            }
            assert!(repairs.is_empty(), "duplicate repair tasks");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("Finalize registers the damaged mirror for repair")
}

async fn assert_objects_readable(stack: &E2eStack, objects: &[(Bytes, Location)]) {
    for (data, location) in objects {
        assert_eq!(
            stack
                .client
                .read_object(std::slice::from_ref(location))
                .await
                .unwrap()
                .concat(),
            *data
        );
    }
}

async fn verify_rebuilt_mirrors(
    stack: &E2eStack,
    objects: &[(Bytes, Location)],
    tail_strip: &crowdb_protocol::chunkdb::rpc::ChunkStrip,
    bad: Segment,
) {
    let (_, last) = objects.last().unwrap();
    let Some(Strip::MirrorStrip(mirror)) = &tail_strip.strip else {
        panic!("expected mirrors")
    };
    let unit_bytes = u64::from(tail_strip.unit_kb) * 1024;
    let rebuilt = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let current = stack.query_chunk(last).await;
            let strip = current
                .strips
                .iter()
                .find(|strip| strip.strip_sequence == tail_strip.strip_sequence)
                .unwrap();
            let Some(Strip::MirrorStrip(repaired)) = &strip.strip else {
                panic!("expected mirrors")
            };
            if !repaired.segments.contains(&bad) && strip.unavailable_segments.is_empty() {
                break repaired.segments.clone();
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("restarted ChunkDB repairs the mirror reported by Finalize");
    assert_eq!(rebuilt.len(), mirror.segments.len());
    let (_, disks) = real_write_parts(stack).await;
    let start = u64::from(tail_strip.chunk_offset) * 1024;
    let length = tail_strip.capacity * 1024;
    let mut digests = Vec::new();
    let mut prefixes = Vec::new();
    for (i, segment) in rebuilt.iter().enumerate() {
        let fill = 0x51 + u8::try_from(i).unwrap();
        overwrite_padding(disks.as_ref(), segment, unit_bytes, last, start, fill).await;
        let raw = stack.read_segment(segment, unit_bytes, 0, length).await;
        let pad = usize::try_from(last.offset - start + last.length).unwrap();
        assert!(raw[pad..pad + last.padding_length as usize]
            .iter()
            .all(|&v| v == fill));
        let id = last.chunk_id.unwrap();
        let mut encoded = Vec::new();
        for (body, location) in objects.iter().filter(|(_, loc)| loc.offset >= start) {
            let offset = usize::try_from(location.offset - start).unwrap();
            let frame = &raw[offset..offset + usize::try_from(location.length).unwrap()];
            assert_eq!(
                crowdb_protocol::frame::parse_frame_content(frame, id)
                    .unwrap()
                    .payload,
                body.as_ref()
            );
            encoded.extend_from_slice(frame);
        }
        let end = last.offset + last.length + u64::from(last.padding_length);
        let mut scan = FramePrefixScanner::new(FrameScanConfig {
            chunk_id: id,
            mode: FrameScanMode::Ordinary,
            align: SHARED_COARSE_UNIT_BYTES,
            physical_start: start,
            physical_limit: start + u64::from(length),
            required_end: end,
            logical_start: 0,
            max_append_bytes: u64::from(length),
        })
        .unwrap();
        scan.push(start, &raw, 1024).unwrap();
        let summary = scan.finish().unwrap();
        assert_eq!(summary.physical_end, end);
        digests.push(summary.digest);
        prefixes.push(encoded);
    }
    assert!(digests.windows(2).all(|w| w[0] == w[1]));
    assert!(prefixes.windows(2).all(|w| w[0] == w[1]));
}

async fn vary_first_object_padding(
    disks: &dyn DiskWriter,
    strip: &crowdb_protocol::chunkdb::rpc::ChunkStrip,
    first: &Location,
) {
    let Some(Strip::MirrorStrip(first_mirror)) = &strip.strip else {
        panic!("expected mirrors");
    };
    for (replica, segment) in first_mirror.segments.iter().enumerate() {
        overwrite_padding(
            disks,
            segment,
            u64::from(strip.unit_kb) * 1024,
            first,
            u64::from(strip.chunk_offset) * 1024,
            0xa1 + u8::try_from(replica).unwrap(),
        )
        .await;
    }
}

async fn overwrite_padding(
    disks: &dyn DiskWriter,
    segment: &Segment,
    unit: u64,
    location: &Location,
    strip_start: u64,
    fill: u8,
) {
    assert!(location.padding_length > 0);
    disks
        .write_synchronized_views_at_byte_offset(
            segment,
            unit,
            location.offset - strip_start + location.length,
            vec![Bytes::from(vec![fill; location.padding_length as usize])],
        )
        .await
        .unwrap();
}
