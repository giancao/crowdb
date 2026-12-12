// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Reader tests covering compacted EC/Mirror strips, cross-strip objects,
//! partial byte ranges, deleted holes, and corrupt mirror fallback.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use crowdb_chunk_client::{
    ChunkAllocator, ChunkReadPolicy, ChunkReader, DiskWriter, IoError, ReadError, Result,
};
use crowdb_common::ec::{encode, EcScheme};
use crowdb_protocol::chunk_bitmap::{build_stored_bitmap, zeroed, BITMAP_UNIT_BYTES};
use crowdb_protocol::chunkdb::rpc::{
    AllocateChunkRequest, AllocateChunkResponse, AppendChunkRequest, AppendChunkResponse, Chunk, ChunkState,
    ChunkStrip, ChunkType, DeleteChunkRequest, DeleteChunkResponse, EcState, EcStrip, Location, MirrorStrip,
    QueryChunkRequest, QueryChunkResponse, ReplaceChunkStripRangeRequest, ReplaceChunkStripRangeResponse,
    SealChunkRequest, SealChunkResponse, Strip, StripType,
};
use crowdb_protocol::common::{ChunkId, DiskId};
use crowdb_protocol::diskdb::rpc::Segment;
use crowdb_protocol::frame::{encode_frame_views_with_padding, FrameType};

const UNIT: usize = BITMAP_UNIT_BYTES as usize;
const SHARD_KB: u32 = 64;
const SHARD_BYTES: usize = (SHARD_KB as usize) * 1024;

struct MemoryDisk {
    blocks: HashMap<(u64, u64), Bytes>,
}

#[async_trait]
impl DiskWriter for MemoryDisk {
    async fn write(&self, _seg: &Segment, _unit_bytes: u64, _data: Bytes) -> Result<()> {
        unreachable!("test disk is read-only")
    }

    async fn write_at_byte_offset(
        &self,
        _seg: &Segment,
        _unit_bytes: u64,
        _byte_offset: u64,
        _data: Bytes,
    ) -> Result<()> {
        unreachable!("test disk is read-only")
    }

    async fn read(&self, segment: &Segment, _unit_bytes: u64, offset: u64, length: u32) -> Result<Bytes> {
        let disk = segment.disk_id.unwrap_or_default();
        let bytes = self
            .blocks
            .get(&(disk.low, segment.unit_offset))
            .ok_or_else(|| IoError::ReadFailed("missing test block".into()))?;
        let start = usize::try_from(offset).unwrap();
        let end = start + usize::try_from(length).unwrap();
        if end > bytes.len() {
            return Err(IoError::ReadFailed("short test block".into()));
        }
        Ok(bytes.slice(start..end))
    }
}

struct StaticAllocator {
    chunk: Chunk,
}

#[async_trait]
impl ChunkAllocator for StaticAllocator {
    async fn allocate_chunk(&self, _req: AllocateChunkRequest) -> Result<AllocateChunkResponse> {
        unreachable!()
    }
    async fn append_chunk(&self, _req: AppendChunkRequest) -> Result<AppendChunkResponse> {
        unreachable!()
    }
    async fn query_chunk(&self, _req: QueryChunkRequest) -> Result<QueryChunkResponse> {
        Ok(QueryChunkResponse {
            chunk: Some(self.chunk.clone()),
            layout_validity_ms: 30_000,
        })
    }
    async fn seal_chunk(&self, _req: SealChunkRequest) -> Result<SealChunkResponse> {
        unreachable!()
    }
    async fn delete_chunk(&self, _req: DeleteChunkRequest) -> Result<DeleteChunkResponse> {
        unreachable!()
    }
    async fn replace_chunk_strip_range(
        &self,
        _req: ReplaceChunkStripRangeRequest,
    ) -> Result<ReplaceChunkStripRangeResponse> {
        unreachable!()
    }
}

fn join_bytes(parts: Vec<Bytes>) -> Vec<u8> {
    let mut out = Vec::new();
    for part in parts {
        out.extend_from_slice(&part);
    }
    out
}

fn shared_chunk_id(low: u64) -> ChunkId {
    ChunkId {
        high: (u64::from(ChunkType::S3Shared as u8) << 56) | 1,
        low,
    }
}

fn encode_shared_object(chunk_id: ChunkId, payload: &[u8]) -> (Vec<u8>, usize, u32) {
    let raw_len = payload.len();
    let encoded_len = 11 + raw_len + 26;
    let allocated = encoded_len.div_ceil(UNIT) * UNIT;
    let padding = u16::try_from(allocated - encoded_len).unwrap();
    let views = encode_frame_views_with_padding(
        FrameType::S3Shared,
        chunk_id,
        vec![Bytes::copy_from_slice(payload)],
        1_700_000_000_000,
        padding,
    )
    .unwrap();
    let mut out = Vec::with_capacity(allocated);
    for view in views {
        out.extend_from_slice(&view);
    }
    out.resize(allocated, 0xA5);
    (out, encoded_len, u32::from(padding))
}

fn make_segment(chunk_id: ChunkId, disk_low: u64, unit_offset: u64) -> Segment {
    Segment {
        disk_id: Some(DiskId {
            high: 1,
            low: disk_low,
        }),
        owner_chunk: Some(chunk_id),
        unit_offset,
        zone_index: 0,
        unit_count: 1,
        allocation_ts: 1,
    }
}

#[tokio::test]
async fn compacted_ec_strip_serves_stable_locations_ranges_and_rejects_holes() {
    let chunk_id = shared_chunk_id(42);
    // Object A lived at logical unit 10 (1 unit = 4 KiB).
    let payload_a: Vec<u8> = (0..3000_u32).map(|i| (i % 251) as u8).collect();
    let (bytes_a, enc_a, pad_a) = encode_shared_object(chunk_id, &payload_a);
    // Object B lived at logical units 40..43 (3 units = 12 KiB).
    let payload_b: Vec<u8> = (0..10_000_u32).map(|i| ((i * 7 + 3) % 251) as u8).collect();
    let (bytes_b, enc_b, pad_b) = encode_shared_object(chunk_id, &payload_b);

    // Compacted into a 2+2 EC strip (128 KiB physical data capacity, 64 KiB/shard)
    // holding only 4 live units (16 KiB physically, leaving shard 1 completely empty).
    let live_units = vec![10_u32, 40, 41, 42];
    let (offset_kb, logical_count, stored) = build_stored_bitmap(&live_units, BITMAP_UNIT_BYTES).unwrap();
    let mut usage = zeroed(2 * SHARD_KB, BITMAP_UNIT_BYTES).unwrap();
    usage[0] = 0b0000_1111;

    let mut shard0 = vec![0_u8; SHARD_BYTES];
    shard0[..UNIT].copy_from_slice(&bytes_a);
    shard0[UNIT..4 * UNIT].copy_from_slice(&bytes_b);
    let shard1 = vec![0_u8; SHARD_BYTES];
    let mut full_data = Vec::with_capacity(2 * SHARD_BYTES);
    full_data.extend_from_slice(&shard0);
    full_data.extend_from_slice(&shard1);
    let encoded_shards = encode(EcScheme::new(2, 2), &full_data).unwrap();

    let mut blocks = HashMap::new();
    let mut segments = Vec::new();
    for (idx, shard) in encoded_shards.into_iter().enumerate() {
        let seg = make_segment(chunk_id, (idx + 1) as u64, 0);
        blocks.insert((idx as u64 + 1, 0), Bytes::from(shard));
        segments.push(seg);
    }

    let strip = ChunkStrip {
        chunk_offset: offset_kb,
        strip_sequence: 9,
        unit_kb: SHARD_KB,
        capacity: 2 * SHARD_KB,
        sealed_length: 4 * 4,
        strip_type: StripType::Ec as i32,
        strip: Some(Strip::EcStrip(EcStrip {
            data_num: 2,
            code_num: 2,
            ec_state: EcState::Parity as i32,
            segments,
        })),
        usage_bitmap: usage,
        logical_unit_count: logical_count,
        stored_bitmap: stored,
        ..ChunkStrip::default()
    };
    let chunk = Chunk {
        id: Some(chunk_id),
        modify_ts: 5,
        state: ChunkState::Sealed as i32,
        capacity: 512,
        sealed_length: 512,
        acknowledged_cursor: 512 * 1024,
        chunk_type: ChunkType::S3Shared as i32,
        bitmap_unit_bytes: BITMAP_UNIT_BYTES,
        strips: vec![strip],
        ..Chunk::default()
    };

    let reader = ChunkReader::new(
        Arc::new(StaticAllocator { chunk }),
        Arc::new(MemoryDisk { blocks }),
        ChunkReadPolicy::default(),
    )
    .unwrap();

    let loc_a = Location {
        chunk_id: Some(chunk_id),
        offset: 10 * UNIT as u64,
        length: enc_a as u64,
        logical_offset: 0,
        logical_length: payload_a.len() as u64,
        padding_length: pad_a,
    };
    let loc_b = Location {
        chunk_id: Some(chunk_id),
        offset: 40 * UNIT as u64,
        length: enc_b as u64,
        logical_offset: 0,
        logical_length: payload_b.len() as u64,
        padding_length: pad_b,
    };

    assert_eq!(
        join_bytes(reader.read_object(std::slice::from_ref(&loc_a)).await.unwrap()),
        payload_a
    );
    assert_eq!(
        join_bytes(reader.read_object(std::slice::from_ref(&loc_b)).await.unwrap()),
        payload_b
    );
    // Sub-range inside object B (non-aligned byte bounds).
    assert_eq!(
        join_bytes(reader.read_range(&[loc_b], 1234, 5432).await.unwrap()),
        payload_b[1234..5432]
    );
    // Deleted hole at logical unit 25 must fail explicitly.
    let hole = Location {
        chunk_id: Some(chunk_id),
        offset: 25 * UNIT as u64,
        length: 4096,
        logical_offset: 0,
        logical_length: 4096,
        padding_length: 0,
    };
    assert!(matches!(
        reader.read_object(&[hole]).await,
        Err(ReadError::InvalidLocations(_))
    ));
}

#[tokio::test]
async fn cross_strip_object_and_corrupt_compacted_mirror_fallback_succeed() {
    let chunk_id = shared_chunk_id(99);
    // 10 KiB object spanning 3 units (logical units 20, 21, 22), split across two
    // compacted mirror strips: strip 0 holds unit 20 at phys 1 (after unit 2),
    // strip 1 holds units 21..23 at phys 0..2.
    let obj0_payload = vec![0x11_u8; 2000];
    let (obj0_bytes, _, _) = encode_shared_object(chunk_id, &obj0_payload);
    let big_payload: Vec<u8> = (0..10_000_u32).map(|i| ((i * 13 + 5) % 251) as u8).collect();
    let (big_bytes, big_enc, big_pad) = encode_shared_object(chunk_id, &big_payload);

    let (off0, cnt0, stored0) = build_stored_bitmap(&[2, 20], BITMAP_UNIT_BYTES).unwrap();
    let (off1, cnt1, stored1) = build_stored_bitmap(&[21, 22], BITMAP_UNIT_BYTES).unwrap();
    let mut usage0 = zeroed(SHARD_KB, BITMAP_UNIT_BYTES).unwrap();
    usage0[0] = 0b0000_0011;
    let mut usage1 = zeroed(SHARD_KB, BITMAP_UNIT_BYTES).unwrap();
    usage1[0] = 0b0000_0011;

    let mut s0_good = vec![0_u8; SHARD_BYTES];
    s0_good[..UNIT].copy_from_slice(&obj0_bytes);
    s0_good[UNIT..2 * UNIT].copy_from_slice(&big_bytes[..UNIT]);
    // Corrupt primary replica of strip 0 at physical offset UNIT (logical unit 20)!
    let mut s0_corrupt = s0_good.clone();
    s0_corrupt[UNIT + 50] ^= 0xFF;

    let mut s1_good = vec![0_u8; SHARD_BYTES];
    s1_good[..2 * UNIT].copy_from_slice(&big_bytes[UNIT..3 * UNIT]);

    let mut blocks = HashMap::new();
    blocks.insert((1, 0), Bytes::from(s0_corrupt));
    blocks.insert((2, 0), Bytes::from(s0_good));
    blocks.insert((3, 0), Bytes::from(s1_good.clone()));
    blocks.insert((4, 0), Bytes::from(s1_good));

    let strip0 = ChunkStrip {
        chunk_offset: off0,
        strip_sequence: 5,
        unit_kb: SHARD_KB,
        capacity: SHARD_KB,
        sealed_length: 2 * 4,
        strip_type: StripType::Mirror as i32,
        strip: Some(Strip::MirrorStrip(MirrorStrip {
            segments: vec![make_segment(chunk_id, 1, 0), make_segment(chunk_id, 2, 0)],
        })),
        usage_bitmap: usage0,
        logical_unit_count: cnt0,
        stored_bitmap: stored0,
        ..ChunkStrip::default()
    };
    let strip1 = ChunkStrip {
        chunk_offset: off1,
        strip_sequence: 6,
        unit_kb: SHARD_KB,
        capacity: SHARD_KB,
        sealed_length: 2 * 4,
        strip_type: StripType::Mirror as i32,
        strip: Some(Strip::MirrorStrip(MirrorStrip {
            segments: vec![make_segment(chunk_id, 3, 0), make_segment(chunk_id, 4, 0)],
        })),
        usage_bitmap: usage1,
        logical_unit_count: cnt1,
        stored_bitmap: stored1,
        ..ChunkStrip::default()
    };
    let chunk = Chunk {
        id: Some(chunk_id),
        modify_ts: 7,
        state: ChunkState::Sealed as i32,
        capacity: 512,
        sealed_length: 512,
        acknowledged_cursor: 512 * 1024,
        chunk_type: ChunkType::S3Shared as i32,
        bitmap_unit_bytes: BITMAP_UNIT_BYTES,
        strips: vec![strip0, strip1],
        ..Chunk::default()
    };

    let reader = ChunkReader::new(
        Arc::new(StaticAllocator { chunk }),
        Arc::new(MemoryDisk { blocks }),
        ChunkReadPolicy::default(),
    )
    .unwrap();
    let loc = Location {
        chunk_id: Some(chunk_id),
        offset: 20 * UNIT as u64,
        length: big_enc as u64,
        logical_offset: 0,
        logical_length: big_payload.len() as u64,
        padding_length: big_pad,
    };
    // Mirror combination verification must use physical offset (UNIT) on replica 2,
    // NOT logical offset (20 * UNIT - 2 * UNIT = 18 * UNIT), to recover cleanly.
    let read = join_bytes(reader.read_object(&[loc]).await.unwrap());
    assert_eq!(read, big_payload);
}
