// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Unit and integration tests for S3 deleted-object durable cleanup records,
//! grace-period & revision authority verification, neighbor isolation,
//! quarantine, retry idempotency, and bucket listing collision safety.

#[path = "common/bucket_client.rs"]
mod bucket_client;

use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use crowdb_access_s3::bucket;
use crowdb_access_s3::cleanup::{
    delete_object_with_cleanup, RangeReclaimer, ReclaimError, S3CleanupConfig, S3CleanupSweep,
};
use crowdb_access_s3::metadata::{
    deterministic_cleanup_id, BucketId, BucketNameRecord, ChunkKvMetadataStore, CleanupRecord, CleanupState,
    MetadataKey, ObjectRecord, TenantId,
};
use crowdb_access_s3::metrics::S3Metrics;
use crowdb_access_s3::object;
use crowdb_access_s3::publication::{publish_versioned, PublicationRequest};
use crowdb_chunk_client::ReclaimOutcome;
use crowdb_chunk_kv_client::{ChunkKvTransport, Result};
use crowdb_protocol::chunk_kv::*;
use crowdb_protocol::chunkdb::rpc::{ChunkType, Location};
use crowdb_protocol::common::ChunkId;

#[derive(Default)]
struct KvState {
    values: BTreeMap<Vec<u8>, RpcValue>,
    revision: u64,
}

#[derive(Default)]
struct MemoryKvTransport(Mutex<KvState>);

fn insert_value(st: &mut KvState, key: &[u8], value: &[u8]) -> u64 {
    st.revision += 1;
    let rev = st.revision;
    st.values.insert(
        key.to_vec(),
        RpcValue {
            key: key.to_vec(),
            value: value.to_vec(),
            revision: rev,
        },
    );
    rev
}

fn apply_point(st: &mut KvState, operation: &PointOperation) -> OperationResult {
    match operation {
        PointOperation::Get { key } => OperationResult::Value(st.values.get(key).cloned()),
        PointOperation::Put { key, value } => OperationResult::Mutation {
            applied: true,
            revision: Some(insert_value(st, key, value)),
            observed: None,
        },
        PointOperation::PutIfAbsent { key, value } => match st.values.get(key).cloned() {
            Some(existing) => OperationResult::Mutation {
                applied: false,
                revision: None,
                observed: Some(existing),
            },
            None => OperationResult::Mutation {
                applied: true,
                revision: Some(insert_value(st, key, value)),
                observed: None,
            },
        },
        PointOperation::CompareExchange {
            key,
            condition,
            value,
        } => {
            let current = st.values.get(key).cloned();
            if condition_matches(condition, current.as_ref()) {
                OperationResult::Mutation {
                    applied: true,
                    revision: Some(insert_value(st, key, value)),
                    observed: None,
                }
            } else {
                OperationResult::Mutation {
                    applied: false,
                    revision: None,
                    observed: current,
                }
            }
        }
        PointOperation::Delete { key } => {
            let existed = st.values.remove(key).is_some();
            st.revision += 1;
            OperationResult::Mutation {
                applied: existed,
                revision: existed.then_some(st.revision),
                observed: None,
            }
        }
        PointOperation::ConditionalDelete { key, condition } => {
            let current = st.values.get(key).cloned();
            if condition_matches(condition, current.as_ref()) {
                st.values.remove(key);
                st.revision += 1;
                OperationResult::Mutation {
                    applied: true,
                    revision: Some(st.revision),
                    observed: None,
                }
            } else {
                OperationResult::Mutation {
                    applied: false,
                    revision: None,
                    observed: current,
                }
            }
        }
    }
}

#[async_trait]
impl ChunkKvTransport for MemoryKvTransport {
    async fn point(&self, _: &str, request: &PointRequest) -> Result<ChunkKvResponse> {
        let mut st = self.0.lock().unwrap();
        let result = apply_point(&mut st, &request.operation);
        Ok(ChunkKvResponse {
            map_revision: 1,
            journal_position: None,
            result: Ok(result),
        })
    }

    async fn seek(&self, _: &str, _: &SeekRequest) -> Result<ChunkKvResponse> {
        unreachable!()
    }

    async fn scan(&self, _: &str, request: &ScanRequest) -> Result<ChunkKvResponse> {
        let st = self.0.lock().unwrap();
        let mut items = Vec::new();
        let mut has_more = false;
        for (k, v) in &st.values {
            if let Some(start) = &request.start {
                if k < start {
                    continue;
                }
            }
            if let Some(end) = &request.end {
                if k >= end {
                    break;
                }
            }
            if items.len() >= request.limit as usize {
                has_more = true;
                break;
            }
            items.push(v.clone());
        }
        let continuation = has_more.then(|| ScanContinuation {
            last_key: items.last().unwrap().key.clone(),
            direction: request.direction,
            partition_id: request.routing.partition_id,
            owner_epoch: request.routing.owner_epoch,
            map_revision: request.routing.map_revision,
        });
        Ok(ChunkKvResponse {
            map_revision: 1,
            journal_position: None,
            result: Ok(OperationResult::Scan { items, continuation }),
        })
    }
}

fn condition_matches(condition: &RpcCompareCondition, current: Option<&RpcValue>) -> bool {
    match condition {
        RpcCompareCondition::Value(expected) => current.is_some_and(|v| &v.value == expected),
        RpcCompareCondition::Revision(rev) => current.is_some_and(|v| v.revision == *rev),
    }
}

#[derive(Default)]
struct RecordingReclaimer {
    calls: Mutex<Vec<Location>>,
    scripted: Mutex<VecDeque<std::result::Result<ReclaimOutcome, ReclaimError>>>,
}

impl RecordingReclaimer {
    fn script(&self, results: impl IntoIterator<Item = std::result::Result<ReclaimOutcome, ReclaimError>>) {
        self.scripted.lock().unwrap().extend(results);
    }

    fn calls(&self) -> Vec<Location> {
        self.calls.lock().unwrap().clone()
    }
}

impl RangeReclaimer for RecordingReclaimer {
    fn reclaim<'a>(
        &'a self,
        location: &'a Location,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<ReclaimOutcome, ReclaimError>> + Send + 'a>> {
        self.calls.lock().unwrap().push(location.clone());
        let reply = self
            .scripted
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Ok(ReclaimOutcome::Accepted));
        Box::pin(async move { reply })
    }
}

async fn setup_store(bucket_id: BucketId) -> (Arc<ChunkKvMetadataStore>, TenantId) {
    let transport = Arc::new(MemoryKvTransport::default());
    let client = Arc::new(bucket_client::client(transport));
    client.refresh_catalog().await.unwrap();
    let store = Arc::new(ChunkKvMetadataStore::new(client));
    let tenant = TenantId::new(b"tenant".to_vec()).unwrap();
    let mapping = BucketNameRecord {
        tenant: tenant.clone(),
        name: b"bucket".to_vec(),
        bucket_id,
        tombstone: false,
    };
    store
        .put(
            MetadataKey::bucket_name(&tenant, &mapping.name).unwrap(),
            mapping.encode(),
        )
        .await
        .unwrap();
    (store, tenant)
}

fn shared_chunk_id(low: u64) -> ChunkId {
    ChunkId {
        high: (u64::from(ChunkType::S3Shared as u8) << 56) | 1,
        low,
    }
}

fn shared_location(chunk_id: ChunkId, offset: u64, length: u64) -> Location {
    Location {
        chunk_id: Some(chunk_id),
        offset,
        length,
        logical_offset: 0,
        logical_length: length,
        padding_length: 0,
    }
}

fn object_with_locations(bucket_id: BucketId, key: &[u8], locs: &[Location]) -> ObjectRecord {
    let logical_length: u64 = locs.iter().map(|l| l.logical_length).sum();
    ObjectRecord {
        bucket_id,
        key: key.to_vec(),
        logical_length,
        checksum: vec![1; 16],
        etag: "etag".into(),
        created_at_ms: 1_000,
        modified_at_ms: 1_000,
        content_type: "application/octet-stream".into(),
        attributes: Vec::new(),
        data_reference: bincode::serialize(locs).unwrap(),
        data_length: logical_length,
    }
}

async fn drain_sweep(sweep: &mut S3CleanupSweep, now_ms: u64) -> crowdb_access_s3::cleanup::CleanupSweepStep {
    let mut total = crowdb_access_s3::cleanup::CleanupSweepStep::default();
    for _ in 0..32 {
        let step = sweep.step(now_ms).await.unwrap();
        total.examined += step.examined;
        total.completed += step.completed;
        total.deferred += step.deferred;
        total.quarantined += step.quarantined;
        total.cancelled_live += step.cancelled_live;
        total.completed_bytes += step.completed_bytes;
        if !step.more {
            break;
        }
    }
    total
}

#[tokio::test]
async fn shared_delete_reclaims_only_exact_deleted_object_after_grace_and_keeps_neighbor_live() {
    // Use BucketId starting with 0x01 to also prove list_buckets skips valid CleanupRecord rows!
    let bucket_id = BucketId::new([1u8; 16]);
    let (store, tenant) = setup_store(bucket_id).await;
    let chunk_id = shared_chunk_id(7);
    let loc_live = shared_location(chunk_id, 0, 4096);
    let loc_dead = shared_location(chunk_id, 4096, 8192);

    publish_versioned(
        &store,
        &PublicationRequest {
            tenant: tenant.clone(),
            object: object_with_locations(bucket_id, b"live-neighbor", std::slice::from_ref(&loc_live)),
        },
    )
    .await
    .unwrap();
    let dead_rev = publish_versioned(
        &store,
        &PublicationRequest {
            tenant: tenant.clone(),
            object: object_with_locations(bucket_id, b"dead-small", std::slice::from_ref(&loc_dead)),
        },
    )
    .await
    .unwrap();

    let metrics = Arc::new(S3Metrics::default());
    delete_object_with_cleanup(&store, &tenant, bucket_id, b"dead-small", 30_000, Some(&metrics))
        .await
        .unwrap();
    // Object is logically absent immediately while neighbor remains visible.
    assert!(object::head(&store, &tenant, bucket_id, b"dead-small")
        .await
        .unwrap()
        .is_none());
    assert!(object::head(&store, &tenant, bucket_id, b"live-neighbor")
        .await
        .unwrap()
        .is_some());
    // list_buckets must cleanly skip CleanupRecord even under colliding 0x01 BucketId!
    let buckets = bucket::list_buckets(&store, &tenant, 10).await.unwrap();
    assert_eq!(buckets.len(), 1);
    assert_eq!(buckets[0].name, b"bucket");

    let reclaimer = Arc::new(RecordingReclaimer::default());
    let mut sweep = S3CleanupSweep::new(
        Arc::clone(&store),
        tenant.clone(),
        Arc::clone(&reclaimer) as Arc<dyn RangeReclaimer>,
        S3CleanupConfig::default(),
    )
    .with_metrics(Arc::clone(&metrics));

    // Before grace period elapses (now = 1_000 ms), zero physical reclamation happens.
    let early = drain_sweep(&mut sweep, 1_000).await;
    assert_eq!(early.examined, 1);
    assert_eq!(early.completed, 0);
    assert!(reclaimer.calls().is_empty());

    // After grace period elapses, ONLY loc_dead (exact offset/length) is reclaimed.
    let done = drain_sweep(&mut sweep, u64::MAX / 2).await;
    assert_eq!(done.completed, 1);
    assert_eq!(done.completed_bytes, 8192);
    assert_eq!(reclaimer.calls(), vec![loc_dead]);

    // Terminal Completed record is preserved and repeated sweeps are strictly idempotent.
    let cid = deterministic_cleanup_id(bucket_id, b"dead-small", dead_rev);
    let raw = store
        .get(MetadataKey::cleanup_record(&tenant, bucket_id, &cid))
        .await
        .unwrap()
        .unwrap();
    let rec = CleanupRecord::decode_unbound(&raw.value).unwrap();
    assert!(matches!(rec.state, CleanupState::Completed { .. }));
    let replay = drain_sweep(&mut sweep, u64::MAX / 2).await;
    assert_eq!(replay.examined, 0);
    assert_eq!(reclaimer.calls().len(), 1);

    let snap = metrics.snapshot();
    assert_eq!(snap.cleanup_durable_enqueued, 1);
    assert_eq!(snap.cleanup_durable_completed, 1);
    assert_eq!(snap.cleanup_quarantined, 0);
    assert_eq!(snap.cleanup_logical_garbage_bytes, 8192);
    assert_eq!(snap.cleanup_completed_bytes, 8192);
    // Durable KV backlog does not disturb S3Health's in-process cleanup_backlog.
    assert_eq!(snap.cleanup_enqueued, 0);
}

#[tokio::test]
async fn cleanup_cancels_live_crash_residue_and_quarantines_overlap_or_permanent_rejection() {
    let bucket_id = BucketId::new([9u8; 16]);
    let (store, tenant) = setup_store(bucket_id).await;
    let chunk_id = shared_chunk_id(11);
    let loc_a = shared_location(chunk_id, 0, 4096);
    let loc_b = shared_location(chunk_id, 4096, 4096);

    // 1. Crash residue: CleanupRecord persisted for a generation that is STILL LIVE!
    let live_rev = publish_versioned(
        &store,
        &PublicationRequest {
            tenant: tenant.clone(),
            object: object_with_locations(bucket_id, b"still-live", std::slice::from_ref(&loc_a)),
        },
    )
    .await
    .unwrap();
    let crash_rec = CleanupRecord::new_pending(
        bucket_id,
        b"still-live".to_vec(),
        live_rev,
        "etag".into(),
        vec![loc_a.clone()],
        1_000,
        0,
    );
    let crash_key = MetadataKey::cleanup_record(&tenant, bucket_id, &crash_rec.cleanup_id);
    store
        .put(crash_key.clone(), crash_rec.encode().unwrap())
        .await
        .unwrap();

    // 2. Overlap safety: newer generation somehow shares overlapping range -> QUARANTINE!
    let old_rev = publish_versioned(
        &store,
        &PublicationRequest {
            tenant: tenant.clone(),
            object: object_with_locations(bucket_id, b"reused", std::slice::from_ref(&loc_b)),
        },
    )
    .await
    .unwrap();
    let _new_rev = publish_versioned(
        &store,
        &PublicationRequest {
            tenant: tenant.clone(),
            object: object_with_locations(bucket_id, b"reused", std::slice::from_ref(&loc_b)),
        },
    )
    .await
    .unwrap();
    let overlap_rec = CleanupRecord::new_pending(
        bucket_id,
        b"reused".to_vec(),
        old_rev,
        "etag".into(),
        vec![loc_b.clone()],
        1_000,
        0,
    );
    let overlap_key = MetadataKey::cleanup_record(&tenant, bucket_id, &overlap_rec.cleanup_id);
    store
        .put(overlap_key.clone(), overlap_rec.encode().unwrap())
        .await
        .unwrap();

    // 3. Permanent rejection from ChunkDB (ownership/range mismatch) -> QUARANTINE!
    let loc_bad = shared_location(chunk_id, 16384, 4096);
    let bad_rev = publish_versioned(
        &store,
        &PublicationRequest {
            tenant: tenant.clone(),
            object: object_with_locations(bucket_id, b"bad-range", std::slice::from_ref(&loc_bad)),
        },
    )
    .await
    .unwrap();
    delete_object_with_cleanup(&store, &tenant, bucket_id, b"bad-range", 0, None)
        .await
        .unwrap();
    let bad_cid = deterministic_cleanup_id(bucket_id, b"bad-range", bad_rev);
    let bad_key = MetadataKey::cleanup_record(&tenant, bucket_id, &bad_cid);

    let reclaimer = Arc::new(RecordingReclaimer::default());
    reclaimer.script([Err(ReclaimError::Permanent("stale chunk ownership".into()))]);
    let metrics = Arc::new(S3Metrics::default());
    let mut sweep = S3CleanupSweep::new(
        Arc::clone(&store),
        tenant.clone(),
        Arc::clone(&reclaimer) as Arc<dyn RangeReclaimer>,
        S3CleanupConfig::default(),
    )
    .with_metrics(Arc::clone(&metrics));

    let res = drain_sweep(&mut sweep, u64::MAX / 2).await;
    assert_eq!(res.cancelled_live, 1);
    assert_eq!(res.quarantined, 2);
    // Live and overlapped ranges were NEVER sent to ChunkDB; only loc_bad was sent and rejected.
    assert_eq!(reclaimer.calls(), vec![loc_bad]);
    assert!(store.get(crash_key).await.unwrap().is_none());
    let overlap_after =
        CleanupRecord::decode_unbound(&store.get(overlap_key).await.unwrap().unwrap().value).unwrap();
    assert!(matches!(overlap_after.state, CleanupState::Quarantined { .. }));
    let bad_after = CleanupRecord::decode_unbound(&store.get(bad_key).await.unwrap().unwrap().value).unwrap();
    assert!(matches!(bad_after.state, CleanupState::Quarantined { .. }));
    assert_eq!(metrics.snapshot().cleanup_quarantined, 2);
}

#[tokio::test]
async fn multi_location_retry_resumes_from_next_location_across_restart() {
    let bucket_id = BucketId::new([5u8; 16]);
    let (store, tenant) = setup_store(bucket_id).await;
    let chunk_id = shared_chunk_id(33);
    let loc1 = shared_location(chunk_id, 0, 4096);
    let loc2 = shared_location(chunk_id, 4096, 4096);

    publish_versioned(
        &store,
        &PublicationRequest {
            tenant: tenant.clone(),
            object: object_with_locations(bucket_id, b"two-part", &[loc1.clone(), loc2.clone()]),
        },
    )
    .await
    .unwrap();
    delete_object_with_cleanup(&store, &tenant, bucket_id, b"two-part", 0, None)
        .await
        .unwrap();

    // First run accepts loc1, hits transient error on loc2, then process restarts!
    let reclaimer = Arc::new(RecordingReclaimer::default());
    reclaimer.script([
        Ok(ReclaimOutcome::Accepted),
        Err(ReclaimError::Transient("chunkdb timeout".into())),
        Ok(ReclaimOutcome::Accepted),
    ]);
    let mut sweep1 = S3CleanupSweep::new(
        Arc::clone(&store),
        tenant.clone(),
        Arc::clone(&reclaimer) as Arc<dyn RangeReclaimer>,
        S3CleanupConfig::default(),
    );
    let t1 = u64::MAX / 4;
    let first = drain_sweep(&mut sweep1, t1).await;
    assert_eq!(first.deferred, 1);
    assert_eq!(first.completed, 0);
    assert_eq!(first.completed_bytes, 4096);

    // Fresh sweep (simulating access-server restart) resumes directly at loc2 after backoff!
    let mut sweep2 = S3CleanupSweep::new(
        Arc::clone(&store),
        tenant.clone(),
        Arc::clone(&reclaimer) as Arc<dyn RangeReclaimer>,
        S3CleanupConfig::default(),
    );
    let second = drain_sweep(&mut sweep2, t1 + 100_000).await;
    assert_eq!(second.completed, 1);
    assert_eq!(second.completed_bytes, 4096);
    // loc1 was NEVER re-sent after restart; total calls = [loc1, loc2(fail), loc2(ok)].
    assert_eq!(reclaimer.calls(), vec![loc1, loc2.clone(), loc2]);
}

#[tokio::test]
async fn stale_record_refreshes_grace_multipart_is_skipped_and_overlap_fails_closed() {
    use crowdb_access_s3::integrity::multipart_checksum_marker;
    use crowdb_access_s3::metadata::{locations_overlap, normalize_quarantine_reason};

    let bucket_id = BucketId::new([7u8; 16]);
    let (store, tenant) = setup_store(bucket_id).await;
    let shared_id = shared_chunk_id(88);
    let dedicated_id = ChunkId {
        high: (u64::from(ChunkType::S3Dedicated as u8) << 56) | 1,
        low: 99,
    };

    // P0-3: locations_overlap covers S3Dedicated whole-chunk, padding_length / unit rounding,
    // 0-length, and None chunk_id.
    assert!(locations_overlap(
        &[shared_location(dedicated_id, 0, 4096)],
        &[shared_location(dedicated_id, 65536, 4096)],
    ));
    let mut padded_a = shared_location(shared_id, 0, 1000);
    padded_a.padding_length = 3096;
    assert!(locations_overlap(
        &[shared_location(shared_id, 1000, 500)],
        &[padded_a],
    ));
    assert!(locations_overlap(
        &[shared_location(shared_id, 0, 0)],
        &[shared_location(shared_id, 0, 4096)],
    ));
    assert!(locations_overlap(
        &[Location {
            chunk_id: None,
            ..Location::default()
        }],
        &[shared_location(shared_id, 0, 4096)],
    ));

    // P1-4: UTF-8 multi-byte & empty quarantine reason normalization always fits <= 512 bytes.
    assert!(!normalize_quarantine_reason("   ").is_empty());
    let utf8_long = "坏".repeat(300); // 900 UTF-8 bytes
    let norm = normalize_quarantine_reason(&utf8_long);
    assert!(!norm.is_empty() && norm.len() <= 512);

    // P0-1: Multipart object delete removes visibility without creating a CleanupRecord
    // (preserving Publishing replay authority until multipart retirement fencing lands).
    let mp_etag = "0123456789abcdef0123456789abcdef-2".to_owned();
    let mp_marker = multipart_checksum_marker(&mp_etag).unwrap();
    let mut mp_obj = object_with_locations(bucket_id, b"mp-obj", &[shared_location(shared_id, 0, 4096)]);
    mp_obj.etag = mp_etag;
    mp_obj.checksum = mp_marker.to_vec();
    let mp_rev = publish_versioned(
        &store,
        &PublicationRequest {
            tenant: tenant.clone(),
            object: mp_obj,
        },
    )
    .await
    .unwrap();
    delete_object_with_cleanup(&store, &tenant, bucket_id, b"mp-obj", 30_000, None)
        .await
        .unwrap();
    let mp_cid = deterministic_cleanup_id(bucket_id, b"mp-obj", mp_rev);
    assert!(store
        .get(MetadataKey::cleanup_record(&tenant, bucket_id, &mp_cid))
        .await
        .unwrap()
        .is_none());

    // P0-2: Stale CleanupRecord from an earlier crashed delete gets its eligible_at_ms
    // refreshed and KV revision bumped by the real delete, defeating a racing sweep cancel!
    let loc = shared_location(shared_id, 65536, 4096);
    let rev = publish_versioned(
        &store,
        &PublicationRequest {
            tenant: tenant.clone(),
            object: object_with_locations(bucket_id, b"stale-grace", std::slice::from_ref(&loc)),
        },
    )
    .await
    .unwrap();
    let stale = CleanupRecord::new_pending(
        bucket_id,
        b"stale-grace".to_vec(),
        rev,
        "etag".into(),
        vec![loc],
        1_000,
        1_000, // eligible_at_ms = 2_000 (long expired!)
    );
    let stale_key = MetadataKey::cleanup_record(&tenant, bucket_id, &stale.cleanup_id);
    let old_kv_rev = store
        .put(stale_key.clone(), stale.encode().unwrap())
        .await
        .unwrap();
    delete_object_with_cleanup(&store, &tenant, bucket_id, b"stale-grace", 60_000, None)
        .await
        .unwrap();
    let refreshed_raw = store.get(stale_key.clone()).await.unwrap().unwrap();
    assert!(
        refreshed_raw.revision > old_kv_rev,
        "KV revision must advance to fence racing sweep live-cancellation"
    );
    let refreshed = CleanupRecord::decode_unbound(&refreshed_raw.value).unwrap();
    assert!(refreshed.eligible_at_ms > 2_000 + 30_000);
    // Stale sweep conditional_delete at old_kv_rev must fail safely!
    let (cancelled, _) = store
        .conditional_delete_revision(stale_key, old_kv_rev)
        .await
        .unwrap();
    assert!(!cancelled);
}
