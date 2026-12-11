// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use bytes::Bytes;
use crowdb_chunkdb::conversion::io::ConversionDiskIo;
use crowdb_diskdb_client::{DiskdbClient, DiskdbClientError, DiskdbRpcTransport};
use crowdb_paxos_kv_client::{HardwareClient, ServiceRegistryClient};
use crowdb_protocol::common::ChunkId;
use crowdb_protocol::diskdb::rpc::{AllocateBlocksRequest, CompactZoneRequest, FreeBlocksRequest, Segment};
use crowdb_protocol::frame::{
    encode_stored_frame, parse_frame, FrameExtension, FrameHeader, FramePrefixScanner, FrameScanConfig,
    FrameScanMode, FrameType,
};
use std::sync::Arc;

const ALIGN: u16 = 4096;

fn frame(id: ChunkId, payload: &[u8]) -> Vec<u8> {
    let mut header = FrameHeader::plain(FrameType::S3Shared, FrameExtension::None, payload.len()).unwrap();
    header.padding_length = ALIGN - u16::try_from(header.encoded_length()).unwrap();
    encode_stored_frame(header, id, &[], payload, 42).unwrap()
}

async fn release(client: &DiskdbClient, segments: Vec<Segment>) {
    let disk_id = segments[0].disk_id;
    let count = segments.len();
    let freed = client.free_blocks(FreeBlocksRequest { segments }).await.unwrap();
    assert_eq!(usize::try_from(freed.freed_count).unwrap(), count);
    let compacted = client
        .compact_zone(CompactZoneRequest {
            disk_id,
            zone_indices: vec![0],
        })
        .await
        .unwrap();
    assert_eq!(compacted.compacted_zone_count, 1);
    assert!(compacted.zones.iter().all(|zone| zone.success));
}

async fn verify_reused_bytes(
    io: &ConversionDiskIo,
    segment: &Segment,
    unit: u64,
    old: ChunkId,
    new: ChunkId,
) {
    let length = u32::from(ALIGN) * 2;
    let before = io.read_segment_range(segment, unit, 0, length).await.unwrap();
    assert_eq!(parse_frame(&before, old).unwrap().payload, b"old head");
    let tail = &before[usize::from(ALIGN)..];
    assert_eq!(parse_frame(tail, old).unwrap().payload, b"old tail");
    let mut written = frame(new, b"new object");
    written[1024..].fill(0xa5);
    io.write_segment(segment, unit, written.into()).await.unwrap();
    io.fsync_segment(segment).await.unwrap();
    let data = io.read_segment_range(segment, unit, 0, length).await.unwrap();
    assert_eq!(&data[usize::from(ALIGN)..], tail);
    assert_eq!(parse_frame(&data, new).unwrap().payload, b"new object");
    let mut scanner = FramePrefixScanner::new(FrameScanConfig {
        chunk_id: new,
        mode: FrameScanMode::Ordinary,
        align: u32::from(ALIGN),
        physical_start: 0,
        physical_limit: u64::from(length),
        required_end: u64::from(ALIGN),
        logical_start: 0,
        max_append_bytes: u64::from(length),
    })
    .unwrap();
    let batch = scanner.push(0, &data, 8).unwrap();
    assert_eq!(batch.extents.len(), 1);
    let prefix = scanner.finish().unwrap();
    assert_eq!((prefix.physical_end, prefix.logical_end), (u64::from(ALIGN), 10));
}

async fn verify_wide_read(io: &ConversionDiskIo, segment: &Segment, unit: u64) {
    let window = crowdb_diskio_client::DISKIO_DATA_CAPACITY;
    let size = 5 * window + 17;
    let bytes = Bytes::from(
        (0..size)
            .map(|i| u8::try_from(i % 251).unwrap())
            .collect::<Vec<_>>(),
    );
    io.write_segment(segment, unit, bytes.clone()).await.unwrap();
    io.fsync_segment(segment).await.unwrap();
    let offset = window - 7;
    let read = io
        .read_segment_range(segment, unit, u64::from(offset), size - offset)
        .await
        .unwrap();
    assert_eq!(read, bytes.slice(offset as usize..));
}

#[tokio::test]
#[ignore = "requires the owned file-backed storage containers"]
async fn fragmented_zone_reassigns_exact_ranges_and_preserves_old_bytes() {
    let registry = ServiceRegistryClient::new(crate::common::hardware::kv_client());
    let hardware = HardwareClient::new(crate::common::hardware::kv_client());
    let disks = hardware.list_all_disks().await.unwrap();
    let chosen = disks.first().unwrap();
    assert_eq!(chosen.value.zone_count, 1);
    let unit = u64::from(chosen.value.unit_size_bytes);
    let capacity = u32::try_from(chosen.value.capacity_units).unwrap();
    assert!(capacity >= 16 && capacity % 8 == 0);
    let client = DiskdbClient::new(registry.clone(), Arc::new(DiskdbRpcTransport::new()));
    client.refresh_endpoints().await.unwrap();
    let io = ConversionDiskIo::connect(&registry, &hardware).await.unwrap();
    let old = ChunkId {
        high: (FrameType::S3Shared as u64) << 56,
        low: 41,
    };
    let new = ChunkId { low: 42, ..old };
    let request = |owner, count, units| AllocateBlocksRequest {
        disk_group_id: chosen.disk_group_id,
        unit_count: units,
        count,
        owner_chunk: Some(owner),
        allow_disk_reuse: true,
        exclude_disk_ids: disks
            .iter()
            .filter(|d| d.disk_group_id == chosen.disk_group_id && d.disk_id != chosen.disk_id)
            .map(|d| d.disk_id)
            .collect(),
    };
    let mut all = client
        .allocate_blocks(request(old, capacity / 4, 4))
        .await
        .unwrap()
        .segments;
    all.sort_by_key(|s| s.unit_offset);
    assert_eq!(u32::try_from(all.len()).unwrap() * 4, capacity);
    for (i, s) in all.iter().enumerate() {
        assert_eq!((s.disk_id, s.zone_index), (Some(chosen.disk_id), 0));
        assert_eq!((s.unit_offset, s.unit_count), (u64::try_from(i).unwrap() * 4, 4));
        assert_eq!(s.owner_chunk, Some(old));
    }
    let old_bytes = [frame(old, b"old head"), frame(old, b"old tail")].concat();
    io.write_segment(&all[0], unit, Bytes::from(old_bytes))
        .await
        .unwrap();
    io.fsync_segment(&all[0]).await.unwrap();
    let holes: Vec<_> = all.iter().step_by(2).copied().collect();
    release(&client, holes.clone()).await;
    assert!(matches!(
        client.allocate_blocks(request(new, 1, 12)).await,
        Err(DiskdbClientError::NoSpace(_))
    ));
    let mut replacements = client
        .allocate_blocks(request(new, capacity / 8, 4))
        .await
        .unwrap()
        .segments;
    replacements.sort_by_key(|s| s.unit_offset);
    assert_eq!(replacements.len(), holes.len());
    for (a, b) in holes.iter().zip(&replacements) {
        assert_eq!(
            (a.disk_id, a.zone_index, a.unit_offset, a.unit_count),
            (b.disk_id, b.zone_index, b.unit_offset, b.unit_count)
        );
        assert_eq!(b.owner_chunk, Some(new));
    }
    verify_reused_bytes(&io, &replacements[0], unit, old, new).await;
    release(&client, vec![replacements[0], all[1], replacements[1]]).await;
    let wide = client
        .allocate_blocks(request(new, 1, 12))
        .await
        .unwrap()
        .segments;
    assert_eq!(wide.len(), 1);
    assert_eq!(
        (
            wide[0].disk_id,
            wide[0].zone_index,
            wide[0].unit_offset,
            wide[0].unit_count
        ),
        (Some(chosen.disk_id), 0, 0, 12)
    );
    verify_wide_read(&io, &wide[0], unit).await;
}
