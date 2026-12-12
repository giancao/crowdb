#[path = "common/multipart_stream.rs"]
mod stream;
use std::sync::{atomic::Ordering, Arc};

use crowdb_access_iceberg::{
    catalog::{CasOutcome, CatalogAuthority, CatalogLifecycle, CatalogStore, RootState},
    file::{ContentFormat, FileContent, FileIdentity, FileKind, FileRepository, FileTreeWriter},
    gc::{GcLimits, GcPhase, GcRepository, GcStalledReason, GcTask, GcWorker},
    key::{CatalogId, CatalogScope, FileId, IcebergKey, OperationId},
    operation::mutation_identity,
    record::StorageRecord,
};
use crowdb_protocol::{chunkdb::rpc::Location, common::ChunkId};

#[path = "gc_worker/active_multipart.rs"]
mod active_multipart;
#[path = "common/gc_adoption.rs"]
mod adoption;
#[path = "common/file_blocks.rs"]
mod blocks;
#[path = "common/gc_blocks.rs"]
mod gc_blocks;
#[path = "common/multipart.rs"]
#[allow(dead_code)]
mod multipart_fixtures;
mod common {
    pub mod store;
    pub use store::TestStore;
    #[allow(dead_code)]
    pub mod file;
    pub mod gc_store;
}

async fn fixture(
    retire: bool,
) -> (
    common::file::TestFile,
    Arc<gc_blocks::TestReclaimBlocks>,
    GcTask,
    GcLimits,
    FileId,
) {
    let fixture = common::file::TestFile::new(common::TestStore::default()).await;
    let blocks = Arc::new(gc_blocks::TestReclaimBlocks::default());
    let owner = FileIdentity {
        table: fixture.table,
        file: FileId::random(),
    };
    let mut writer = FileTreeWriter::new(blocks.clone(), owner, 128).unwrap();
    writer.push(&vec![17; 4096]).await.unwrap();
    let tree = writer.finish().await.unwrap();
    let file = crowdb_access_iceberg::file::FileRecord {
        file: owner.file,
        location: fixture.table.file("data/object.parquet").unwrap(),
        kind: FileKind::Data,
        format: ContentFormat::Parquet,
        length: tree.length,
        digest: tree.digest,
        content: FileContent::Chunks { root: tree.root },
        hint: None,
    };
    FileRepository::new(fixture.store.clone())
        .publish(fixture.context, &file)
        .await
        .unwrap();
    let mut retired = CatalogAuthority::new_native(fixture.context.catalog, "retired".into()).unwrap();
    if retire {
        retired.lifecycle = CatalogLifecycle::Retired;
    }
    let key = IcebergKey::Catalog {
        catalog: fixture.context.catalog,
        scope: CatalogScope::Authority,
        suffix: Vec::new(),
    }
    .encode()
    .unwrap();
    let bytes = StorageRecord::Authority(retired).encode().unwrap();
    fixture
        .store
        .compare_exchange(&key, None, &bytes, mutation_identity(&key, None, &bytes))
        .await
        .unwrap();
    if retire {
        fixture
            .root(
                fixture.context.replacement(CatalogId::random()).unwrap(),
                RootState::Ready,
            )
            .await;
    }
    let limits = GcLimits {
        minimum_retention_ms: 10,
        ..GcLimits::default()
    };
    let task = GcTask::plan(fixture.context, OperationId::random(), None, 1000, limits).unwrap();
    GcRepository::new(fixture.store.clone())
        .create(&task)
        .await
        .unwrap();
    (fixture, blocks, task, limits, file.file)
}

async fn published_file_exists(fixture: &common::file::TestFile, file: FileId) -> bool {
    let key =
        crowdb_access_iceberg::file::canonical_file_key(&fixture.table.file("data/object.parquet").unwrap());
    fixture.store.get(&key.encode().unwrap()).await.unwrap().is_some_and(|value| {
        matches!(StorageRecord::decode(&key, &value.bytes), Ok(StorageRecord::File(record)) if record.file == file)
    })
}

#[tokio::test]
async fn explicit_delete_hands_off_durable_cleanup_before_reupload_and_reclaims_only_old_blocks() {
    let (fixture, blocks, _, limits, old_id) = fixture(false).await;
    let files = FileRepository::new(fixture.store.clone());
    let location = fixture.table.file("data/object.parquet").unwrap();
    let old = files.load(fixture.context, &location).await.unwrap().unwrap();
    assert_eq!(old.file, old_id);
    let deleted = files.mark_deleted(fixture.context, &old, 2_000).await.unwrap();
    assert!(files.load(fixture.context, &location).await.unwrap().is_none());
    let replacement = fixture.record("data/object.parquet", b"new bytes");
    let gc = GcRepository::new(fixture.store.clone());
    assert_eq!(
        files.publish(fixture.context, &replacement).await.unwrap(),
        replacement
    );
    let candidate = gc
        .claim_deleted_file(fixture.context, &deleted, 2_000, limits)
        .await
        .unwrap();
    assert_eq!(candidate.file, old);
    assert!(fixture
        .store
        .get(&candidate.key().encode().unwrap())
        .await
        .unwrap()
        .is_some());
    assert!(fixture
        .store
        .get(&candidate.claim_key().encode().unwrap())
        .await
        .unwrap()
        .is_some());
    let mut task = gc.admit_multipart(fixture.context, 2_000, limits).await.unwrap();
    let worker = GcWorker::new(gc, blocks.clone(), limits).unwrap();
    for _ in 0..300 {
        task = worker
            .step(&task, (2_000 + 2 * GcTask::PURGE_DELAY_MS).max(task.retry_at_ms))
            .await
            .unwrap();
        if task.phase == GcPhase::Complete {
            break;
        }
    }
    assert_eq!(task.phase, GcPhase::Complete, "{task:?}");
    assert!(blocks.blocks.values.load().is_empty());
    assert_eq!(
        files.load(fixture.context, &location).await.unwrap(),
        Some(replacement)
    );
}

#[tokio::test]
async fn retired_file_reclamation_survives_worker_restart_at_every_step() {
    let (fixture, blocks, mut task, limits, file) = fixture(true).await;
    for _ in 0..300 {
        let repository = GcRepository::new(fixture.store.clone());
        let worker = GcWorker::new(repository.clone(), blocks.clone(), limits).unwrap();
        task = worker.step(&task, 2000_u64.max(task.retry_at_ms)).await.unwrap();
        task = repository
            .task(task.context.catalog, task.identity)
            .await
            .unwrap()
            .unwrap();
        if task.phase == GcPhase::Complete {
            break;
        }
    }
    assert_eq!(task.phase, GcPhase::Complete, "{task:?}");
    assert_eq!(task.deleted, 1);
    assert_eq!(task.reclaimed_bytes, 4096);
    assert!(blocks.blocks.values.load().is_empty());
    assert!(!published_file_exists(&fixture, file).await);
}

#[tokio::test]
async fn native_retirement_discovers_and_reclaims_single_filename_records_after_restart() {
    use crowdb_access_iceberg::file::canonical_file_key;
    use crowdb_access_iceberg::key::{StorageKey, TableStorageKey, TableStorageScope};
    let (fixture, blocks, mut task, limits, _) = fixture(true).await;
    let file = canonical_file_key(&fixture.table.file("data/object.parquet").unwrap())
        .encode()
        .unwrap();
    let projection = TableStorageKey {
        table: fixture.table.storage_path(),
        scope: TableStorageScope::Projection,
        suffix: "1/derived/1/0".into(),
    }
    .encode()
    .unwrap();
    fixture
        .store
        .compare_exchange(
            &projection,
            None,
            b"derived",
            mutation_identity(&projection, None, b"derived"),
        )
        .await
        .unwrap();
    for _ in 0..350 {
        let repository = GcRepository::new(fixture.store.clone());
        let worker = GcWorker::new(repository.clone(), blocks.clone(), limits).unwrap();
        task = worker.step(&task, 2000_u64.max(task.retry_at_ms)).await.unwrap();
        task = repository
            .task(task.context.catalog, task.identity)
            .await
            .unwrap()
            .unwrap();
        if task.phase == GcPhase::Complete {
            break;
        }
    }
    assert_eq!(task.phase, GcPhase::Complete, "{task:?}");
    assert_eq!(task.deleted, 1);
    assert_eq!(task.reclaimed_bytes, 4096);
    assert!(blocks.blocks.values.load().is_empty());
    assert!(fixture.store.get(&file).await.unwrap().is_none());
    assert!(fixture.store.get(&projection).await.unwrap().is_none());
    assert!(!fixture
        .store
        .values
        .load()
        .keys()
        .any(|key| matches!(StorageKey::decode(key), Ok(StorageKey::NativeTable(_)))));
}

#[tokio::test]
async fn retired_streamed_file_reclaims_location_after_worker_restart() {
    let (fixture, blocks, mut task, limits, _) = fixture(true).await;
    let chunk = ChunkId { high: 1, low: 999 };
    let location = Location {
        chunk_id: Some(chunk),
        offset: 0,
        length: 128,
        logical_offset: 0,
        logical_length: 64,
        padding_length: 0,
    };
    blocks.blocks.values.rcu(|values| {
        let mut next = (**values).clone();
        next.insert(chunk.low, Arc::new(vec![7; 64]));
        next
    });
    let file = crowdb_access_iceberg::file::FileRecord {
        file: FileId::random(),
        location: fixture.table.file("data/streamed.parquet").unwrap(),
        kind: FileKind::Data,
        format: ContentFormat::Parquet,
        length: 64,
        digest: [0; 32],
        content: FileContent::from_locations(&[location], 64, "00000000000000000000000000000000".into())
            .unwrap(),
        hint: None,
    };
    let key = crowdb_access_iceberg::file::canonical_file_key(&file.location)
        .encode()
        .unwrap();
    let bytes = StorageRecord::File(Box::new(file.clone())).encode().unwrap();
    fixture
        .store
        .compare_exchange(&key, None, &bytes, mutation_identity(&key, None, &bytes))
        .await
        .unwrap();
    for _ in 0..300 {
        let repository = GcRepository::new(fixture.store.clone());
        let worker = GcWorker::new(repository.clone(), blocks.clone(), limits).unwrap();
        task = worker.step(&task, 2000_u64.max(task.retry_at_ms)).await.unwrap();
        task = repository
            .task(task.context.catalog, task.identity)
            .await
            .unwrap()
            .unwrap();
        if task.phase == GcPhase::Complete {
            break;
        }
    }
    assert_eq!(task.phase, GcPhase::Complete, "{task:?}");
    assert_eq!(task.deleted, 2);
    assert_eq!(task.reclaimed_bytes, 4096 + 64);
    assert_eq!(blocks.location_deletes.load(Ordering::Relaxed), 1);
    assert!(blocks.blocks.values.load().is_empty());
    assert!(fixture
        .store
        .get(
            &crowdb_access_iceberg::file::canonical_file_key(&file.location)
                .encode()
                .unwrap()
        )
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn inactive_discovery_preserves_file_when_gc_workspace_is_unavailable() {
    let (fixture, blocks, task, limits, file) = fixture(true).await;
    let repository = GcRepository::new(fixture.store.clone());
    let worker = GcWorker::new(repository.clone(), blocks.clone(), limits).unwrap();
    fixture.store.gc_workspace_denied.store(true, Ordering::SeqCst);
    let mut task = worker.run(&task, 1_000_000).await.unwrap();
    for _ in 0..5 {
        if task.stalled == GcStalledReason::Resource {
            break;
        }
        task = worker.run(&task, 1_000_000).await.unwrap();
    }
    assert_eq!(task.phase, GcPhase::Discover);
    assert_eq!(task.stalled, GcStalledReason::Resource);
    assert_eq!(task.deleted, 0);
    assert!(published_file_exists(&fixture, file).await);
    fixture.store.gc_workspace_denied.store(false, Ordering::SeqCst);
    for _ in 0..300 {
        task = worker
            .run(&task, 1_000_000_u64.max(task.retry_at_ms))
            .await
            .unwrap();
        if task.phase == GcPhase::Complete {
            break;
        }
    }
    assert_eq!(task.phase, GcPhase::Complete);
    assert_eq!(task.deleted, 1);
    assert!(blocks.blocks.values.load().is_empty());
}

#[tokio::test]
async fn expired_aborted_multipart_part_reclaims_locations_before_session_record() {
    use crowdb_access_iceberg::file::{MultipartPart, MultipartPhase};
    let (fixture, blocks, mut task, limits, _) = fixture(true).await;
    let mut session = multipart_fixtures::session();
    session.context = fixture.context;
    session.owner.table = fixture.table;
    session.location = fixture.table.file("multipart/aborted.parquet").unwrap();
    session.phase = MultipartPhase::Aborted;
    session.limits.max_part_bytes = 8192;
    session.limits.max_file_bytes = 8192;
    session.limits.max_staged_bytes = 8192;

    let owner = FileIdentity {
        table: fixture.table,
        file: FileId::random(),
    };
    let descriptor = stream::stored(blocks.as_ref(), owner, &vec![9; 4096]).await;
    let part = MultipartPart {
        upload: session.upload,
        number: 1,
        revision: 1,
        modified_ms: 100,
        owner,
        stream: descriptor,
    };
    for (key, record) in [
        (
            session.key(),
            StorageRecord::MultipartSession(Box::new(session.clone())),
        ),
        (part.key(), StorageRecord::MultipartPart(Box::new(part.clone()))),
    ] {
        let key = key.encode().unwrap();
        let bytes = record.encode().unwrap();
        fixture
            .store
            .compare_exchange(&key, None, &bytes, mutation_identity(&key, None, &bytes))
            .await
            .unwrap();
    }
    let repository = GcRepository::new(fixture.store.clone());
    let worker = GcWorker::new(repository.clone(), blocks.clone(), limits).unwrap();
    for _ in 0..500 {
        task = worker
            .run(&task, 1_000_000_u64.max(task.retry_at_ms))
            .await
            .unwrap();
        if task.phase == GcPhase::Complete {
            break;
        }
    }
    assert_eq!(task.phase, GcPhase::Complete, "{task:?}");
    assert_eq!(task.deleted, 2);
    assert_eq!(task.reclaimed_bytes, 8192);
    assert!(fixture
        .store
        .get(&part.key().encode().unwrap())
        .await
        .unwrap()
        .is_none());
    assert!(fixture
        .store
        .get(&session.key().encode().unwrap())
        .await
        .unwrap()
        .is_none());
    assert!(blocks.blocks.values.load().is_empty());
}

#[tokio::test]
async fn retired_cleanup_removes_orphan_projection() {
    let (fixture, blocks, mut task, limits, _) = fixture(true).await;
    let projection = insert_orphan_projection(&fixture).await;
    let worker = GcWorker::new(GcRepository::new(fixture.store.clone()), blocks, limits).unwrap();
    for _ in 0..500 {
        task = worker
            .run(&task, 1_000_000_u64.max(task.retry_at_ms))
            .await
            .unwrap();
        if task.phase == GcPhase::Complete {
            break;
        }
    }
    assert_eq!(task.phase, GcPhase::Complete, "{task:?}");
    assert!(fixture.store.get(&projection).await.unwrap().is_none());
}

#[tokio::test]
async fn retired_cleanup_preserves_active_root_management_replay_and_removes_expired_audit() {
    let (fixture, blocks, mut task, limits, _) = fixture(true).await;
    let (retained_key, expired_key, audit_key) = prepare_management_records(&fixture).await;
    let worker = GcWorker::new(GcRepository::new(fixture.store.clone()), blocks, limits).unwrap();
    for _ in 0..500 {
        task = worker
            .run(&task, 1_000_000_u64.max(task.retry_at_ms))
            .await
            .unwrap();
        if task.phase == GcPhase::Complete {
            break;
        }
    }
    assert_eq!(task.phase, GcPhase::Complete, "{task:?}");
    assert!(fixture
        .store
        .get(&retained_key.encode().unwrap())
        .await
        .unwrap()
        .is_some());
    assert!(fixture
        .store
        .get(&expired_key.encode().unwrap())
        .await
        .unwrap()
        .is_none());
    assert!(fixture
        .store
        .get(&audit_key.encode().unwrap())
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn final_system_scan_catches_management_record_arriving_after_initial_protection() {
    let (fixture, blocks, mut task, limits, file) = fixture(true).await;
    let worker = GcWorker::new(GcRepository::new(fixture.store.clone()), blocks.clone(), limits).unwrap();
    for _ in 0..100 {
        task = worker.step(&task, 1_000_000).await.unwrap();
        if task.phase == GcPhase::Rescan {
            break;
        }
    }
    assert_eq!(task.phase, GcPhase::Rescan);
    let (_, protected_key, _) = prepare_management_records(&fixture).await;
    let stored = fixture
        .store
        .get(&protected_key.encode().unwrap())
        .await
        .unwrap()
        .unwrap();
    let StorageRecord::Management(mut operation) =
        StorageRecord::decode(&protected_key, &stored.bytes).unwrap()
    else {
        panic!("management operation expected")
    };
    operation.retained_until_ms = 2_000_000;
    let key = protected_key.encode().unwrap();
    let bytes = StorageRecord::Management(operation).encode().unwrap();
    assert!(matches!(
        fixture
            .store
            .compare_exchange(
                &key,
                Some(&stored.bytes),
                &bytes,
                mutation_identity(&key, Some(&stored.bytes), &bytes),
            )
            .await
            .unwrap(),
        CasOutcome::Applied(_)
    ));
    for _ in 0..100 {
        task = worker.step(&task, 1_000_000).await.unwrap();
        if task.phase == GcPhase::Waiting {
            break;
        }
    }
    assert_eq!(task.phase, GcPhase::Waiting, "{task:?}");
    assert_eq!(blocks.deletes.load(Ordering::Relaxed), 0);
    assert!(published_file_exists(&fixture, file).await);
}

async fn insert_orphan_projection(fixture: &common::file::TestFile) -> Vec<u8> {
    let projection = crowdb_access_iceberg::key::TableStorageKey {
        table: fixture.table.storage_path(),
        scope: crowdb_access_iceberg::key::TableStorageScope::Projection,
        suffix: format!("1/{}/2/0/0", "01".repeat(32)),
    }
    .encode()
    .unwrap();
    fixture
        .store
        .compare_exchange(
            &projection,
            None,
            b"orphan",
            mutation_identity(&projection, None, b"orphan"),
        )
        .await
        .unwrap();
    projection
}

async fn prepare_management_records(
    fixture: &common::file::TestFile,
) -> (IcebergKey, IcebergKey, IcebergKey) {
    use crowdb_access_iceberg::{
        catalog::ClearBounds,
        key::SystemScope,
        operation::{
            ledger_key, ManagementAction, ManagementOperation, ManagementPhase, ManagementRequest,
            RequestIdentity,
        },
    };
    let root_key = IcebergKey::System {
        scope: SystemScope::ActiveRoot,
        suffix: Vec::new(),
    };
    let value = fixture
        .store
        .get(&root_key.encode().unwrap())
        .await
        .unwrap()
        .unwrap();
    let StorageRecord::Active(root) = StorageRecord::decode(&root_key, &value.bytes).unwrap() else {
        panic!("active root")
    };
    let make_operation = |identity: OperationId| {
        let candidate = CatalogId::random();
        let authority = CatalogAuthority::new_native(candidate, "replacement".into()).unwrap();
        ManagementOperation {
            request: ManagementRequest {
                identity: RequestIdentity {
                    operation: identity,
                    issued_ms: 100,
                },
                principal: "manager".into(),
                action: ManagementAction::Clear,
                expected_epoch: fixture.context.activation_epoch,
                display_name: "replacement".into(),
                confirmation: Some(fixture.context.catalog),
                capabilities: None,
            },
            phase: ManagementPhase::Conflict,
            candidate,
            original_root: Vec::new(),
            original_authority: Vec::new(),
            result_authority: StorageRecord::Authority(authority).encode().unwrap(),
            bounds: ClearBounds::default(),
            retained_until_ms: 2000,
            publication_proof: Vec::new(),
            grace_completed_ms: 0,
        }
    };
    let expired_id = (0..100_000)
        .map(|_| OperationId::random())
        .find(|identity| {
            *identity != root.operation
                && ledger_key(SystemScope::ManagementOperation, *identity).unwrap()
                    != ledger_key(SystemScope::ManagementOperation, root.operation).unwrap()
                && ledger_key(SystemScope::Audit, *identity).unwrap()
                    != ledger_key(SystemScope::Audit, root.operation).unwrap()
        })
        .unwrap();
    let retained_key = ledger_key(SystemScope::ManagementOperation, root.operation).unwrap();
    let expired_key = ledger_key(SystemScope::ManagementOperation, expired_id).unwrap();
    let audit_key = ledger_key(SystemScope::Audit, expired_id).unwrap();
    for (key, operation) in [
        (retained_key.clone(), make_operation(root.operation)),
        (expired_key.clone(), make_operation(expired_id)),
        (audit_key.clone(), make_operation(expired_id)),
    ] {
        insert_record(fixture, key, StorageRecord::Management(Box::new(operation))).await;
    }
    (retained_key, expired_key, audit_key)
}

async fn insert_record(
    fixture: &common::file::TestFile,
    key: impl crowdb_access_iceberg::record::StorageRecordKey,
    record: StorageRecord,
) {
    let key = key.storage_bytes().unwrap();
    let bytes = record.encode().unwrap();
    fixture
        .store
        .compare_exchange(&key, None, &bytes, mutation_identity(&key, None, &bytes))
        .await
        .unwrap();
}

#[tokio::test]
async fn files_arriving_after_initial_discovery_are_rescanned_before_sweep() {
    let (fixture, blocks, mut task, limits, _) = fixture(true).await;
    let repository = GcRepository::new(fixture.store.clone());
    let worker = GcWorker::new(repository.clone(), blocks.clone(), limits).unwrap();
    for _ in 0..10 {
        task = worker.step(&task, 2000).await.unwrap();
        if task.phase == GcPhase::Roots {
            break;
        }
    }
    assert_eq!(task.phase, GcPhase::Roots);
    let file = fixture.record("metadata/late.json", b"{}");
    let key = crowdb_access_iceberg::file::canonical_file_key(&file.location)
        .encode()
        .unwrap();
    let bytes = StorageRecord::File(Box::new(file)).encode().unwrap();
    fixture
        .store
        .compare_exchange(&key, None, &bytes, mutation_identity(&key, None, &bytes))
        .await
        .unwrap();
    let mut now = 3000;
    for _ in 0..300 {
        now = now.max(task.retry_at_ms);
        task = GcWorker::new(repository.clone(), blocks.clone(), limits)
            .unwrap()
            .run(&task, now)
            .await
            .unwrap();
        if task.phase == GcPhase::Complete {
            break;
        }
    }
    assert_eq!(task.phase, GcPhase::Complete);
    assert_eq!(task.deleted, 2);
    assert_eq!(task.reclaimed_bytes, 4098);
    assert!(fixture.store.get(&key).await.unwrap().is_none());
}

#[tokio::test]
async fn missing_file_claim_stops_sweep_before_any_physical_deletion() {
    use crowdb_access_iceberg::gc::{GcScan, GcStore};
    let (fixture, blocks, mut task, limits, _) = fixture(true).await;
    let worker = GcWorker::new(GcRepository::new(fixture.store.clone()), blocks.clone(), limits).unwrap();
    for _ in 0..30 {
        task = worker.step(&task, 2000).await.unwrap();
        if task.phase == GcPhase::Sweep {
            break;
        }
    }
    assert_eq!(task.phase, GcPhase::Sweep);
    let page = fixture
        .store
        .scan_gc(GcScan {
            native: false,
            catalog: task.context.catalog,
            scope: Some(CatalogScope::GcClaim),
            prefix: Vec::new(),
            after: Vec::new(),
            items: 1,
            bytes: 128 * 1024,
        })
        .await
        .unwrap();
    assert_eq!(page.items.len(), 1);
    let claim = &page.items[0];
    fixture
        .store
        .delete_gc_record(
            &claim.key,
            &claim.value,
            mutation_identity(&claim.key, Some(&claim.value), &[]),
        )
        .await
        .unwrap();
    assert!(worker.step(&task, 3000).await.is_err());
    assert_eq!(blocks.deletes.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn lost_delete_reply_retries_the_durable_intent_without_rereading_deleted_bytes() {
    let (fixture, blocks, mut task, limits, _) = fixture(true).await;
    blocks.reply_loss.store(true, Ordering::Relaxed);
    let worker = GcWorker::new(GcRepository::new(fixture.store.clone()), blocks.clone(), limits).unwrap();
    let mut now = 2000;
    let mut failed = false;
    for _ in 0..300 {
        task = worker.run(&task, now.max(task.retry_at_ms)).await.unwrap();
        if task.stalled == GcStalledReason::Storage {
            failed = true;
            assert_eq!(task.deleted, 0);
            now = task.retry_at_ms;
        }
        if task.phase == GcPhase::Complete {
            break;
        }
    }
    assert!(failed);
    assert_eq!(task.phase, GcPhase::Complete);
    assert_eq!(task.deleted, 1);
    assert!(blocks.blocks.values.load().is_empty());
    assert_eq!(worker.status().active, 0);
}

#[tokio::test]
async fn repeated_corruption_quarantines_without_deleting_any_block() {
    let (fixture, blocks, mut task, limits, _) = fixture(true).await;
    blocks.blocks.corrupt_reads.store(true, Ordering::Relaxed);
    let worker = GcWorker::new(GcRepository::new(fixture.store.clone()), blocks.clone(), limits).unwrap();
    let mut now = 2000;
    for _ in 0..50 {
        task = worker.run(&task, now.max(task.retry_at_ms)).await.unwrap();
        now = now.max(task.retry_at_ms);
        if task.phase == GcPhase::Quarantined {
            break;
        }
    }
    assert_eq!(task.phase, GcPhase::Quarantined);
    assert_eq!(task.quarantined_from, Some(GcPhase::Sweep));
    assert_eq!(task.stalled, GcStalledReason::Corruption);
    assert_eq!(task.attempts, u32::from(limits.corruption_attempts));
    assert_eq!(blocks.deletes.load(Ordering::Relaxed), 0);
    assert_eq!(worker.run(&task, now).await.unwrap(), task);
    let repository = GcRepository::new(fixture.store.clone());
    let retried = repository.retry(&task).await.unwrap();
    assert_eq!(retried.phase, GcPhase::Sweep);
    assert_eq!(retried.quarantined_from, None);
    assert_eq!(retried.attempts, 0);
    assert_eq!(retried.retry_at_ms, 0);
    blocks.blocks.corrupt_reads.store(false, Ordering::Relaxed);
    let next = GcWorker::new(repository, blocks, limits)
        .unwrap()
        .run(&retried, now)
        .await
        .unwrap();
    assert_ne!(next.phase, GcPhase::Quarantined);
}

#[tokio::test]
async fn background_timeout_keeps_the_deletion_intent_and_releases_admission() {
    let (fixture, blocks, mut task, mut limits, _) = fixture(true).await;
    limits.step_ms = 10;
    blocks.delay_ms.store(1000, Ordering::Relaxed);
    let worker = GcWorker::new(GcRepository::new(fixture.store.clone()), blocks.clone(), limits).unwrap();
    for _ in 0..100 {
        task = worker.run(&task, 2000_u64.max(task.retry_at_ms)).await.unwrap();
        if task.stalled == GcStalledReason::Storage {
            break;
        }
    }
    assert_eq!(task.stalled, GcStalledReason::Storage);
    assert_eq!(task.attempts, 1);
    assert_eq!(blocks.deletes.load(Ordering::Relaxed), 0);
    assert_eq!(worker.status().active, 0);
    blocks.delay_ms.store(0, Ordering::Relaxed);
    let now = task.retry_at_ms;
    for _ in 0..300 {
        task = worker.run(&task, now.max(task.retry_at_ms)).await.unwrap();
        if task.phase == GcPhase::Complete {
            break;
        }
    }
    assert_eq!(task.phase, GcPhase::Complete);
    assert_eq!(task.deleted, 1);
}

#[tokio::test]
async fn unsupported_shared_ranges_keep_durable_work_and_never_claim_reclaimed_bytes() {
    let (fixture, blocks, mut task, limits, file) = fixture(true).await;
    blocks.deferred.store(true, Ordering::Relaxed);
    let repository = GcRepository::new(fixture.store.clone());
    let worker = GcWorker::new(repository, blocks.clone(), limits).unwrap();
    for _ in 0..100 {
        task = worker.step(&task, 2000_u64.max(task.retry_at_ms)).await.unwrap();
        if task.phase == GcPhase::Waiting {
            break;
        }
    }
    assert_eq!(task.phase, GcPhase::Waiting);
    assert_eq!(task.stalled, GcStalledReason::UnsupportedRange);
    assert_eq!(task.reclaimed_bytes, 0);
    assert_eq!(blocks.deletes.load(Ordering::Relaxed), 0);
    assert!(published_file_exists(&fixture, file).await);
    blocks.deferred.store(false, Ordering::Relaxed);
    for _ in 0..300 {
        task = worker.step(&task, 100_000).await.unwrap();
        if task.phase == GcPhase::Complete {
            break;
        }
    }
    assert_eq!(task.phase, GcPhase::Complete, "{task:?}");
    assert_eq!(task.reclaimed_bytes, 4096);
}

#[tokio::test]
async fn deferred_rounds_do_not_count_completed_files_more_than_once() {
    let (fixture, blocks, mut task, limits, _) = fixture(true).await;
    let inline = fixture.record("metadata/orphan.json", b"{}");
    let key = crowdb_access_iceberg::file::canonical_file_key(&inline.location)
        .encode()
        .unwrap();
    let bytes = StorageRecord::File(Box::new(inline)).encode().unwrap();
    fixture
        .store
        .compare_exchange(&key, None, &bytes, mutation_identity(&key, None, &bytes))
        .await
        .unwrap();
    blocks.deferred.store(true, Ordering::Relaxed);
    let worker = GcWorker::new(GcRepository::new(fixture.store.clone()), blocks.clone(), limits).unwrap();
    for _ in 0..100 {
        task = worker.run(&task, 2000_u64.max(task.retry_at_ms)).await.unwrap();
        if task.phase == GcPhase::Waiting {
            break;
        }
    }
    assert_eq!(task.phase, GcPhase::Waiting);
    assert_eq!(task.deleted, 1);
    assert_eq!(task.reclaimed_bytes, 2);
    blocks.deferred.store(false, Ordering::Relaxed);
    for _ in 0..300 {
        task = worker.run(&task, 100_000).await.unwrap();
        if task.phase == GcPhase::Complete {
            break;
        }
    }
    assert_eq!(task.phase, GcPhase::Complete, "{task:?}");
    assert_eq!(task.deleted, 2);
    assert_eq!(task.reclaimed_bytes, 4098);
}

#[tokio::test]
async fn late_candidate_discovery_starts_a_fresh_retention_window() {
    let (fixture, blocks, mut task, limits, _) = fixture(true).await;
    let worker = GcWorker::new(GcRepository::new(fixture.store.clone()), blocks.clone(), limits).unwrap();
    let discovered_ms = 1_000_000;
    for _ in 0..20 {
        task = worker.run(&task, discovered_ms).await.unwrap();
        if task.stalled == GcStalledReason::Retention {
            break;
        }
    }
    assert_eq!(task.retry_at_ms, discovered_ms + limits.minimum_retention_ms);
    assert_eq!(task.stalled, GcStalledReason::Retention);
    assert_eq!(blocks.deletes.load(Ordering::Relaxed), 0);
    assert_eq!(worker.run(&task, task.retry_at_ms - 1).await.unwrap(), task);
    let eligible_ms = task.retry_at_ms;
    for _ in 0..300 {
        task = worker.run(&task, eligible_ms).await.unwrap();
        if task.phase == GcPhase::Complete {
            break;
        }
    }
    assert_eq!(task.phase, GcPhase::Complete, "{task:?}");
    assert_eq!(task.deleted, 1);
}
