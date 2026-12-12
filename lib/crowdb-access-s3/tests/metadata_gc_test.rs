// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Unit and integration tests for S3 Chunk-KV metadata garbage collection:
//! retention rules, authority preservation, foreground load throttling, and
//! restart-safe idempotency.

#[path = "common/bucket_client.rs"]
mod bucket_client;

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use crowdb_access_multipart::SelectedPart;
use crowdb_access_s3::cleanup::{RangeReclaimer, ReclaimError};
use crowdb_access_s3::metadata::{
    BucketId, BucketNameRecord, ChunkKvMetadataStore, CleanupRecord, CleanupState, MetadataKey,
    MultipartPartRecord, MultipartPhase, MultipartSessionRecord, ObjectRecord, TenantId,
};
use crowdb_access_s3::metadata_gc::{MetadataGcStep, S3MetadataGcConfig, S3MetadataGcSweep};
use crowdb_access_s3::metrics::S3Metrics;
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

fn put_val(st: &mut KvState, key: &[u8], value: &[u8]) -> u64 {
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

fn cond_ok(condition: &RpcCompareCondition, current: Option<&RpcValue>) -> bool {
    match condition {
        RpcCompareCondition::Value(expected) => current.is_some_and(|v| &v.value == expected),
        RpcCompareCondition::Revision(rev) => current.is_some_and(|v| v.revision == *rev),
    }
}

#[async_trait]
impl ChunkKvTransport for MemoryKvTransport {
    async fn point(&self, _: &str, request: &PointRequest) -> Result<ChunkKvResponse> {
        let mut st = self.0.lock().unwrap();
        let result = match &request.operation {
            PointOperation::Get { key } => OperationResult::Value(st.values.get(key).cloned()),
            PointOperation::Put { key, value } => OperationResult::Mutation {
                applied: true,
                revision: Some(put_val(&mut st, key, value)),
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
                    revision: Some(put_val(&mut st, key, value)),
                    observed: None,
                },
            },
            PointOperation::CompareExchange {
                key,
                condition,
                value,
            } => {
                let current = st.values.get(key).cloned();
                if cond_ok(condition, current.as_ref()) {
                    OperationResult::Mutation {
                        applied: true,
                        revision: Some(put_val(&mut st, key, value)),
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
                if cond_ok(condition, current.as_ref()) {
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
        };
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

#[derive(Default)]
struct RecordingReclaimer(Mutex<Vec<Location>>);

impl RecordingReclaimer {
    fn calls(&self) -> Vec<Location> {
        self.0.lock().unwrap().clone()
    }
}

impl RangeReclaimer for RecordingReclaimer {
    fn reclaim<'a>(
        &'a self,
        location: &'a Location,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<ReclaimOutcome, ReclaimError>> + Send + 'a>> {
        self.0.lock().unwrap().push(location.clone());
        Box::pin(async { Ok(ReclaimOutcome::Accepted) })
    }
}

async fn make_store() -> (Arc<ChunkKvMetadataStore>, TenantId) {
    let transport = Arc::new(MemoryKvTransport::default());
    let client = Arc::new(bucket_client::client(transport));
    client.refresh_catalog().await.unwrap();
    (
        Arc::new(ChunkKvMetadataStore::new(client)),
        TenantId::new(b"tenant".to_vec()).unwrap(),
    )
}

fn shared_loc(low: u64, offset: u64) -> Location {
    Location {
        chunk_id: Some(ChunkId {
            high: (u64::from(ChunkType::S3Shared as u8) << 56) | 1,
            low,
        }),
        offset,
        length: 4096,
        logical_offset: 0,
        logical_length: 4096,
        padding_length: 0,
    }
}

fn make_session(
    bucket_id: BucketId,
    object_key: &[u8],
    upload_id: [u8; 16],
    phase: MultipartPhase,
    created_ms: u64,
    selection: Option<Vec<SelectedPart>>,
) -> MultipartSessionRecord {
    MultipartSessionRecord {
        bucket_id,
        object_key: object_key.to_vec(),
        upload_id,
        revision: 1,
        phase,
        created_ms,
        expires_ms: created_ms + 7 * 24 * 60 * 60 * 1_000,
        content_type: "application/octet-stream".into(),
        attributes: Vec::new(),
        max_parts: 10_000,
        max_part_bytes: 5 << 30,
        max_object_bytes: 5 << 40,
        max_staged_bytes: 10_000 * (5 << 30),
        part_count: 1,
        staged_bytes: 4096,
        selection,
    }
}

fn make_part(
    bucket_id: BucketId,
    upload_id: [u8; 16],
    number: u16,
    revision: u64,
    modified_ms: u64,
    loc: Location,
) -> MultipartPartRecord {
    MultipartPartRecord {
        bucket_id,
        upload_id,
        number,
        revision,
        modified_ms,
        length: 4096,
        raw_md5: [number.to_le_bytes()[0]; 16],
        locations: vec![loc],
    }
}

async fn drain_gc(sweep: &mut S3MetadataGcSweep, now_ms: u64) -> MetadataGcStep {
    let mut total = MetadataGcStep::default();
    for _ in 0..64 {
        let step = sweep.step(now_ms).await.unwrap();
        total.reclaimable += step.reclaimable;
        total.freed += step.freed;
        total.pinned += step.pinned;
        total.quarantined += step.quarantined;
        total.throttled |= step.throttled;
        if step.throttled || !step.more {
            break;
        }
    }
    total
}

async fn seed_three_cleanup_states(
    store: &ChunkKvMetadataStore,
    tenant: &TenantId,
    active_bucket: BucketId,
) -> (Vec<u8>, Vec<u8>, Vec<u8>) {
    let mut old_done = CleanupRecord::new_pending(
        active_bucket,
        b"done".to_vec(),
        1,
        "e".into(),
        vec![shared_loc(2, 0)],
        1_000,
        0,
    );
    old_done.next_location = 1;
    old_done.state = CleanupState::Completed {
        completed_at_ms: 2_000,
    };
    let done_key = MetadataKey::cleanup_record(tenant, active_bucket, &old_done.cleanup_id);
    store
        .put(done_key.clone(), old_done.encode().unwrap())
        .await
        .unwrap();

    let pending = CleanupRecord::new_pending(
        active_bucket,
        b"pending".to_vec(),
        2,
        "e".into(),
        vec![shared_loc(2, 4096)],
        1_000,
        0,
    );
    let pending_key = MetadataKey::cleanup_record(tenant, active_bucket, &pending.cleanup_id);
    store
        .put(pending_key.clone(), pending.encode().unwrap())
        .await
        .unwrap();

    let mut quar = CleanupRecord::new_pending(
        active_bucket,
        b"quar".to_vec(),
        3,
        "e".into(),
        vec![shared_loc(2, 8192)],
        1_000,
        0,
    );
    quar.state = CleanupState::Quarantined {
        quarantined_at_ms: 2_000,
        reason: "bad".into(),
    };
    let quar_key = MetadataKey::cleanup_record(tenant, active_bucket, &quar.cleanup_id);
    store.put(quar_key.clone(), quar.encode().unwrap()).await.unwrap();
    (done_key, pending_key, quar_key)
}

#[tokio::test]
async fn metadata_gc_prunes_only_proven_obsolete_cleanup_records_and_empty_bucket_tombstones() {
    let (store, tenant) = make_store().await;
    let active_bucket = BucketId::new([10; 16]);
    let empty_tombstone = BucketId::new([11; 16]);
    let nonempty_tombstone = BucketId::new([12; 16]);

    for (name, id, tomb) in [
        (b"active".as_slice(), active_bucket, false),
        (b"empty-dead".as_slice(), empty_tombstone, true),
        (b"busy-dead".as_slice(), nonempty_tombstone, true),
    ] {
        let rec = BucketNameRecord {
            tenant: tenant.clone(),
            name: name.to_vec(),
            bucket_id: id,
            tombstone: tomb,
        };
        store
            .put(MetadataKey::bucket_name(&tenant, name).unwrap(), rec.encode())
            .await
            .unwrap();
    }
    // Put a residual object under nonempty_tombstone so its tombstone stays pinned.
    let residual = ObjectRecord {
        bucket_id: nonempty_tombstone,
        key: b"leftover".to_vec(),
        logical_length: 4096,
        checksum: vec![1; 16],
        etag: "e".into(),
        created_at_ms: 1,
        modified_at_ms: 1,
        content_type: "application/octet-stream".into(),
        attributes: Vec::new(),
        data_reference: bincode::serialize(&vec![shared_loc(1, 0)]).unwrap(),
        data_length: 4096,
    };
    store
        .put(
            MetadataKey::object(&tenant, nonempty_tombstone, b"leftover").unwrap(),
            residual.encode().unwrap(),
        )
        .await
        .unwrap();

    let (done_key, pending_key, quar_key) = seed_three_cleanup_states(&store, &tenant, active_bucket).await;

    let metrics = Arc::new(S3Metrics::default());
    let reclaimer = Arc::new(RecordingReclaimer::default());
    let mut sweep = S3MetadataGcSweep::new(
        Arc::clone(&store),
        tenant.clone(),
        reclaimer,
        S3MetadataGcConfig {
            completed_cleanup_retention_ms: 10_000,
            ..S3MetadataGcConfig::default()
        },
    )
    .with_metrics(Arc::clone(&metrics));

    let res = drain_gc(&mut sweep, 20_000).await;
    assert_eq!(res.freed, 2); // empty-dead tombstone + old Completed cleanup record
    assert_eq!(res.quarantined, 1);
    assert!(store
        .get(MetadataKey::bucket_name(&tenant, b"empty-dead").unwrap())
        .await
        .unwrap()
        .is_none());
    assert!(store
        .get(MetadataKey::bucket_name(&tenant, b"active").unwrap())
        .await
        .unwrap()
        .is_some());
    assert!(store
        .get(MetadataKey::bucket_name(&tenant, b"busy-dead").unwrap())
        .await
        .unwrap()
        .is_some());
    assert!(store.get(done_key).await.unwrap().is_none());
    assert!(store.get(pending_key).await.unwrap().is_some());
    assert!(store.get(quar_key).await.unwrap().is_some());
    assert_eq!(metrics.snapshot().metadata_gc_freed, 2);
}

#[tokio::test]
async fn metadata_gc_reclaims_aborted_multipart_and_unselected_publishing_generations_only() {
    let (store, tenant) = make_store().await;
    let bucket_id = BucketId::new([20; 16]);

    // 1. Aborted upload with 1 part + 1 generation -> fully reclaimed & deleted after retention.
    let aborted_id = [1u8; 16];
    let aborted_loc = shared_loc(10, 0);
    let aborted_sess = make_session(
        bucket_id,
        b"aborted-obj",
        aborted_id,
        MultipartPhase::Aborted,
        1_000,
        None,
    );
    let aborted_part = make_part(bucket_id, aborted_id, 1, 1, 2_000, aborted_loc.clone());
    let aborted_sess_key = MetadataKey::multipart_session(&tenant, bucket_id, &aborted_id);
    let aborted_idx_key =
        MetadataKey::multipart_upload_index(&tenant, bucket_id, b"aborted-obj", &aborted_id).unwrap();
    store
        .put(aborted_idx_key.clone(), aborted_sess_key.clone())
        .await
        .unwrap();
    store
        .put(aborted_sess_key.clone(), aborted_sess.encode().unwrap())
        .await
        .unwrap();
    store
        .put(
            MetadataKey::multipart_part(&tenant, bucket_id, &aborted_id, 1).unwrap(),
            aborted_part.encode().unwrap(),
        )
        .await
        .unwrap();
    store
        .put(
            MetadataKey::multipart_part_generation(&tenant, bucket_id, &aborted_id, 1, 1).unwrap(),
            aborted_part.encode().unwrap(),
        )
        .await
        .unwrap();

    // 2. Publishing upload: selected gen (1, 1) MUST remain pinned; replaced unselected gen (1, 2)
    // is reclaimed & removed!
    let pub_id = [2u8; 16];
    let sel_loc = shared_loc(11, 0);
    let unsel_loc = shared_loc(12, 0);
    let sel_part = make_part(bucket_id, pub_id, 1, 1, 2_000, sel_loc);
    let unsel_part = make_part(bucket_id, pub_id, 1, 2, 2_000, unsel_loc.clone());
    let selection = vec![SelectedPart {
        number: 1,
        revision: 1,
        digest: sel_part.selection_digest().unwrap(),
    }];
    let pub_sess = make_session(
        bucket_id,
        b"pub-obj",
        pub_id,
        MultipartPhase::Publishing,
        1_000,
        Some(selection),
    );
    let pub_sess_key = MetadataKey::multipart_session(&tenant, bucket_id, &pub_id);
    let pub_idx_key = MetadataKey::multipart_upload_index(&tenant, bucket_id, b"pub-obj", &pub_id).unwrap();
    store.put(pub_idx_key, pub_sess_key.clone()).await.unwrap();
    store
        .put(pub_sess_key.clone(), pub_sess.encode().unwrap())
        .await
        .unwrap();
    let sel_key = MetadataKey::multipart_part_generation(&tenant, bucket_id, &pub_id, 1, 1).unwrap();
    let unsel_key = MetadataKey::multipart_part_generation(&tenant, bucket_id, &pub_id, 1, 2).unwrap();
    store
        .put(sel_key.clone(), sel_part.encode().unwrap())
        .await
        .unwrap();
    store
        .put(unsel_key.clone(), unsel_part.encode().unwrap())
        .await
        .unwrap();

    let reclaimer = Arc::new(RecordingReclaimer::default());
    let mut sweep = S3MetadataGcSweep::new(
        Arc::clone(&store),
        tenant.clone(),
        Arc::clone(&reclaimer) as Arc<dyn RangeReclaimer>,
        S3MetadataGcConfig {
            aborted_multipart_retention_ms: 10_000,
            ..S3MetadataGcConfig::default()
        },
    );

    // Within expires_ms + retention window: aborted upload stays pinned (post-abort grace).
    let early = drain_gc(&mut sweep, aborted_sess.expires_ms + 5_000).await;
    assert_eq!(early.freed, 1); // only unselected Publishing generation (past its own modified_ms + retention)
    assert!(store.get(aborted_sess_key.clone()).await.unwrap().is_some());

    // After expires_ms + retention window: aborted upload is fully reclaimed & removed!
    let done = drain_gc(&mut sweep, aborted_sess.expires_ms + 20_000).await;
    assert!(done.freed >= 4);
    assert!(store.get(aborted_sess_key).await.unwrap().is_none());
    assert!(store.get(aborted_idx_key).await.unwrap().is_none());
    assert!(store.get(unsel_key).await.unwrap().is_none());
    // Publishing session and its frozen selected part remain intact!
    assert!(store.get(pub_sess_key).await.unwrap().is_some());
    assert!(store.get(sel_key).await.unwrap().is_some());
    let calls = reclaimer.calls();
    assert!(calls.contains(&aborted_loc));
    assert!(calls.contains(&unsel_loc));
    // Dedup check: aborted_loc appeared in both part pointer and generation, called ONCE!
    assert_eq!(calls.iter().filter(|l| *l == &aborted_loc).count(), 1);
}

async fn seed_70_part_publishing(
    store: &ChunkKvMetadataStore,
    tenant: &TenantId,
    bucket_id: BucketId,
) -> (Vec<u8>, Location) {
    let pub_id = crowdb_access_s3::metadata::new_upload_id(1_000);
    let mut selection = Vec::new();
    for num in 1u16..=70 {
        let part = make_part(
            bucket_id,
            pub_id,
            num,
            1,
            1_500,
            shared_loc(50, u64::from(num) * 4096),
        );
        selection.push(SelectedPart {
            number: num,
            revision: 1,
            digest: part.selection_digest().unwrap(),
        });
        store
            .put(
                MetadataKey::multipart_part_generation(tenant, bucket_id, &pub_id, num, 1).unwrap(),
                part.encode().unwrap(),
            )
            .await
            .unwrap();
    }
    let unsel_loc = shared_loc(51, 0);
    let unsel = make_part(bucket_id, pub_id, 70, 2, 1_500, unsel_loc.clone());
    let unsel_key = MetadataKey::multipart_part_generation(tenant, bucket_id, &pub_id, 70, 2).unwrap();
    store
        .put(unsel_key.clone(), unsel.encode().unwrap())
        .await
        .unwrap();
    let mut sess = make_session(
        bucket_id,
        b"big-pub",
        pub_id,
        MultipartPhase::Publishing,
        1_000,
        Some(selection),
    );
    sess.part_count = 70;
    sess.staged_bytes = 70 * 4096;
    let sess_key = MetadataKey::multipart_session(tenant, bucket_id, &pub_id);
    let idx = MetadataKey::multipart_upload_index(tenant, bucket_id, b"big-pub", &pub_id).unwrap();
    store.put(idx, sess_key.clone()).await.unwrap();
    store.put(sess_key, sess.encode().unwrap()).await.unwrap();
    (unsel_key, unsel_loc)
}

#[tokio::test]
async fn metadata_gc_protects_fresh_begin_index_multipage_aborted_and_reaches_part_70() {
    use crowdb_access_s3::metadata::new_upload_id;
    let (store, tenant) = make_store().await;
    let bucket_id = BucketId::new([0x01; 16]); // 0x01 prefix to also exercise tombstone jump!

    // 1. Fresh dangling listing index from concurrent `begin` MUST NOT be pruned!
    let fresh_upload = new_upload_id(10_000);
    let fresh_idx =
        MetadataKey::multipart_upload_index(&tenant, bucket_id, b"new-up", &fresh_upload).unwrap();
    let fresh_sess_key = MetadataKey::multipart_session(&tenant, bucket_id, &fresh_upload);
    store.put(fresh_idx.clone(), fresh_sess_key).await.unwrap();

    // 2. Multi-page (>64 parts) Aborted upload where Part 70 was modified recently -> pinned!
    let mp_abort = new_upload_id(1_000);
    let mut mp_sess = make_session(
        bucket_id,
        b"big-abort",
        mp_abort,
        MultipartPhase::Aborted,
        1_000,
        None,
    );
    mp_sess.expires_ms = 2_000;
    let mp_sess_key = MetadataKey::multipart_session(&tenant, bucket_id, &mp_abort);
    let mp_idx = MetadataKey::multipart_upload_index(&tenant, bucket_id, b"big-abort", &mp_abort).unwrap();
    store.put(mp_idx, mp_sess_key.clone()).await.unwrap();
    store
        .put(mp_sess_key.clone(), mp_sess.encode().unwrap())
        .await
        .unwrap();
    for num in 1u16..=70 {
        let modified = if num == 70 { 19_000 } else { 1_500 };
        let part = make_part(
            bucket_id,
            mp_abort,
            num,
            1,
            modified,
            shared_loc(40, u64::from(num) * 4096),
        );
        store
            .put(
                MetadataKey::multipart_part_generation(&tenant, bucket_id, &mp_abort, num, 1).unwrap(),
                part.encode().unwrap(),
            )
            .await
            .unwrap();
    }

    // 3. Publishing upload with 70 selected parts + expired unselected gen on Part 70!
    let (unsel_70_key, unsel_70_loc) = seed_70_part_publishing(&store, &tenant, bucket_id).await;

    let reclaimer = Arc::new(RecordingReclaimer::default());
    let cfg = S3MetadataGcConfig {
        aborted_multipart_retention_ms: 10_000,
        ..S3MetadataGcConfig::default()
    };
    let mut sweep = S3MetadataGcSweep::new(
        Arc::clone(&store),
        tenant.clone(),
        Arc::clone(&reclaimer) as Arc<dyn RangeReclaimer>,
        cfg,
    );
    let _ = drain_gc(&mut sweep, 19_500).await;
    assert!(store.get(fresh_idx).await.unwrap().is_some());
    assert!(store.get(mp_sess_key).await.unwrap().is_some());
    assert!(store.get(unsel_70_key).await.unwrap().is_none());
    assert_eq!(reclaimer.calls(), vec![unsel_70_loc]);
}

#[tokio::test]
async fn metadata_gc_throttles_under_foreground_load() {
    let (store, tenant) = make_store().await;
    let metrics = Arc::new(S3Metrics::default());
    let _g1 = metrics.begin_request();
    let _g2 = metrics.begin_request();
    let mut sweep = S3MetadataGcSweep::new(
        store,
        tenant,
        Arc::new(RecordingReclaimer::default()),
        S3MetadataGcConfig {
            max_foreground_in_flight: 1,
            ..S3MetadataGcConfig::default()
        },
    )
    .with_metrics(Arc::clone(&metrics));
    let step = sweep.step(u64::MAX / 2).await.unwrap();
    assert!(step.throttled);
    assert_eq!(step.freed, 0);
}
